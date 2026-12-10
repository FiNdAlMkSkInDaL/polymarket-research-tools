"""Record receipt-timestamped public order books, game status and reference data."""

import argparse
import asyncio
import contextlib
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import time
import uuid
from datetime import datetime, timezone

import aiohttp
import zstandard

from paper_catalog import CATALOG_ERRORS, LEAGUES, discover_capture_league, fetch_event
from paper_reference import capture_reference


CLOB = "https://clob.polymarket.com"
MARKET_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
SPORTS_WS = "wss://sports-api.polymarket.com/ws"
GIB = 1024**3
SHARDS = 4
RETIRED_TAIL_SECONDS = 180
CATALOG_CLOSE_CHECKS = 8


def utc(epoch_seconds):
    return datetime.fromtimestamp(epoch_seconds, timezone.utc)


def atomic_json(path, data):
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(data, handle, separators=(",", ":"))
        handle.flush()
        os.fsync(handle.fileno())
    temporary.replace(path)


def load_run(path, protocol, duration):
    digest = hashlib.sha256(protocol.read_bytes()).hexdigest()
    if path.exists():
        run = json.loads(path.read_bytes())
        if run["protocol_sha256"] != digest or run["duration_seconds"] != duration:
            raise ValueError("Existing run has a different protocol or duration")
        return run
    start = time.time()
    run = {
        "capture_schema": 1,
        "run_id": uuid.uuid4().hex,
        "start_epoch": start,
        "stop_epoch": start + duration,
        "start_utc": utc(start).isoformat(),
        "stop_utc": utc(start + duration).isoformat(),
        "duration_seconds": duration,
        "protocol_sha256": digest,
    }
    atomic_json(path, run)
    return run


class DiskLimit(Exception):
    pass


class Recorder:
    def __init__(self, root, limit, reserve):
        self.root = root
        self.limit = limit
        self.reserve = reserve
        self.bytes_written = sum(
            p.stat().st_size for p in root.rglob("*.jsonl.*") if p.suffix in (".gz", ".zst")
        )
        self.compressor = zstandard.ZstdCompressor(level=9, write_checksum=True)
        self.instance = uuid.uuid4().hex[:12]
        self.seq = 0
        self.buffer = bytearray()
        self.bucket = None
        self.last_check = float("-inf")

    def emit(self, kind, *, receipt=None, **fields):
        utc_ns, monotonic_ns = receipt or (time.time_ns(), time.monotonic_ns())
        # Keep the named observation's actual receive time even if writing follows parsing.
        bucket = utc(time.time()).strftime("%Y-%m-%d/%H")
        if bucket != self.bucket:
            self.flush()
            self.bucket = bucket
        self.seq += 1
        self.buffer.extend(json.dumps({
            "kind": kind,
            "instance": self.instance,
            "seq": self.seq,
            "utc_ns": utc_ns,
            "monotonic_ns": monotonic_ns,
            **fields,
        }, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        self.buffer.extend(b"\n")
        if len(self.buffer) >= 1024 * 1024:
            self.flush()

    def chunk_path(self):
        return self.root / f"{self.bucket}-{self.instance}.jsonl.zst"

    def flush(self):
        if not self.buffer:
            return
        now = time.monotonic()
        if now - self.last_check >= 2:
            if shutil.disk_usage(self.root).free < self.reserve:
                raise DiskLimit("Shared filesystem free-space reserve reached")
            self.last_check = now
        member = self.compressor.compress(self.buffer)
        if self.bytes_written + len(member) > self.limit:
            # Closed hours may have been losslessly compacted by the separate
            # maintenance service since this process started.
            self.bytes_written = sum(
                p.stat().st_size for p in self.root.rglob("*.jsonl.*") if p.suffix in (".gz", ".zst")
            )
            if self.bytes_written + len(member) > self.limit:
                raise DiskLimit("This capture reached its configured disk cap")
        target = self.chunk_path()
        target.parent.mkdir(parents=True, exist_ok=True)
        # Each appended member is independently decompressible after a crash.
        with target.open("ab") as handle:
            handle.write(member)
        self.bytes_written += len(member)
        self.buffer.clear()

    async def persist(self):
        ticks = 0
        while True:
            await asyncio.sleep(2)
            self.flush()
            ticks += 1
            if self.bucket is not None and ticks % 8 == 0:
                with self.chunk_path().open("ab") as handle:
                    os.fsync(handle.fileno())


class Inventory:
    def __init__(self, file):
        self.file = file
        self.markets = {}
        self.sports = {}
        self.catalog = {}
        if file.exists():
            for market in json.loads(file.read_bytes()):
                # Live state from a previous connection is archived, not treated as current.
                market.pop("sports", None)
                self.markets[market["condition_id"]] = market

    def put_sports(self, row):
        if not isinstance(row, dict):
            return
        keys = [
            ("slug", str(row.get("slug") or "").removeprefix("polyv2-")),
            ("game", str(row.get("gameId") or "")),
        ]
        for field, key in keys:
            if key:
                self.sports[field, key] = row
        for market in self.markets.values():
            observed = self.sports_for(market)
            if observed is not None:
                market["sports"] = observed

    def clear_sports(self):
        self.sports.clear()
        for market in self.markets.values():
            market.pop("sports", None)

    def sports_for(self, market):
        return self.sports.get(("game", str(market["event"].get("gameId") or ""))) or (
            self.sports.get(("slug", market["game_key"]))
        )

    def listed_for(self, league):
        return {condition: market for condition, market in self.markets.items()
                if market["league"] == league.upper() and market.get("listed", True)}

    def update_catalog(self, league, markets, retired, retained, error):
        now = time.time()
        for condition in retired:
            self.markets[condition].update(listed=False, retired_epoch=now)
        for condition, market in markets.items():
            market["listed"] = True
            observed = self.sports_for(market)
            if observed is not None:
                market["sports"] = observed
            self.markets[condition] = market
        if markets or retired:
            atomic_json(self.file, list(self.markets.values()))
        latest_valid = self.catalog.get(league, {}).get("last_valid_epoch") if error else now
        self.catalog[league] = {
            "last_valid_epoch": latest_valid,
            "latest_attempt_utc": utc(now).isoformat(),
            "latest_error": error,
            "observed_conditions": len(markets),
            "retained_conditions": len(retained),
        }

    def catalog_status(self, now):
        status = {}
        for league in LEAGUES:
            details = self.catalog.get(league, {})
            last_valid = details.get("last_valid_epoch")
            status[league] = {
                "confirmed": bool(details) and details["latest_error"] is None,
                "last_valid_refresh_utc": utc(last_valid).isoformat() if last_valid is not None else None,
                "last_valid_refresh_age_seconds": round(now - last_valid, 2) if last_valid is not None else None,
                "listed_conditions": len(self.listed_for(league)),
                **{key: details.get(key) for key in ("latest_attempt_utc", "latest_error",
                                                      "observed_conditions", "retained_conditions")},
            }
        return status

    def assets(self):
        cutoff = time.time() - RETIRED_TAIL_SECONDS
        return {
            token
            for market in self.markets.values()
            if market.get("listed", True) or market.get("retired_epoch", 0) > cutoff
            for token in market["tokens"]
        }


async def verify_closed(session, condition, previous):
    try:
        event = await fetch_event(session, previous["event_slug"])
    except CATALOG_ERRORS:
        return False
    if not isinstance(event, dict) or event.get("slug") != previous["event_slug"]:
        return False
    markets = event.get("markets")
    return event.get("closed") is True or isinstance(markets, list) and any(
        isinstance(market, dict) and str(market.get("conditionId")).lower() == condition
        and market.get("closed") is True for market in markets
    )


async def refresh_catalog(session, league, inventory, emit):
    markets, closed, observations, error = await discover_capture_league(session, league)
    previous = inventory.listed_for(league)
    for condition, market in list(markets.items()):
        existing = inventory.markets.get(condition)
        if existing and any(market[key] != existing[key] for key in ("tokens", "event_slug", "league")):
            error = error or "Conflicting identity for an existing Gamma condition"
            del markets[condition]
    absent = previous.keys() - markets.keys()
    retired = set()
    if not error:
        # A missing row in the open catalogue is not evidence that the market closed.
        retired = absent & closed
        check = sorted(absent - retired, key=lambda condition: previous[condition]["event_slug"])[
            :CATALOG_CLOSE_CHECKS
        ]
        proofs = await asyncio.gather(*(verify_closed(session, condition, previous[condition]) for condition in check))
        retired.update(condition for condition, verified in zip(check, proofs) if verified)
        if not markets and (not previous or absent - retired):
            error = "Empty Gamma catalog without confirmed closures"
        elif absent - retired:
            error = "Gamma catalog omitted existing listings without confirmed closures"
    retained = absent - retired
    inventory.update_catalog(league, markets, retired, retained, error)
    if error:
        emit("catalog_error", league=league.upper(), error=error, retained_conditions=sorted(retained))
    emit("catalog", league=league.upper(), markets=list(markets.values()), observations=observations,
         retired_conditions=sorted(retired), retained_conditions=sorted(retained))


async def catalog_loop(session, league, inventory, emit):
    while True:
        await refresh_catalog(session, league, inventory, emit)
        await asyncio.sleep(35)


def shard_for(asset):
    return int(asset) % SHARDS


async def market_once(session, inventory, emit, index, health):
    connection = uuid.uuid4().hex[:12]
    started = time.monotonic()
    sent_ping = None
    last_pong = started
    next_sync = started
    recovered = set()
    current = set()
    frame = 0
    context = {"shard": index, "connection": connection}
    try:
        async with session.ws_connect(
            MARKET_WS, max_msg_size=32 * 1024**2, timeout=aiohttp.ClientWSTimeout(ws_close=5)
        ) as websocket:
            health[index] = {"connection": connection, "tokens": recovered, "subscribed": current}
            emit("market_connected", **context)
            receive = asyncio.create_task(websocket.receive())
            try:
                while True:
                    now = time.monotonic()
                    if now >= next_sync:
                        next_sync = now + 0.75
                        desired = {asset for asset in inventory.assets() if shard_for(asset) == index}
                        added, removed = desired - current, current - desired
                        if added:
                            message = {"assets_ids": sorted(added), "custom_feature_enabled": True}
                            message.update({"operation": "subscribe"} if current else {"type": "market"})
                            await websocket.send_json(message)
                            emit("market_subscription", **context, request=message)
                            current.update(added)
                        if removed:
                            message = {"assets_ids": sorted(removed), "operation": "unsubscribe"}
                            await websocket.send_json(message)
                            emit("market_subscription", **context, request=message)
                            current.difference_update(removed)
                            recovered.difference_update(removed)
                    if sent_ping is None or now - sent_ping >= 10:
                        await websocket.send_str("PING")
                        sent_ping = now
                    if now - last_pong > 30:
                        raise TimeoutError("No market PONG received within 30 seconds")
                    done, _ = await asyncio.wait([receive], timeout=0.75)
                    if not done:
                        continue
                    message = receive.result()
                    receipt = (time.time_ns(), time.monotonic_ns())
                    if message.type != aiohttp.WSMsgType.TEXT:
                        raise ConnectionError(f"Market WS ended with {message.type.name}")
                    if message.data == "PONG":
                        last_pong = time.monotonic()
                        emit("market_pong", receipt=receipt, **context)
                    else:
                        frame += 1
                        emit("market_ws", receipt=receipt, **context, frame=frame, payload=message.data)
                        try:
                            rows = json.loads(message.data)
                        except json.JSONDecodeError:
                            emit("market_non_json", **context, frame=frame)
                        else:
                            for row in rows if isinstance(rows, list) else [rows]:
                                if isinstance(row, dict) and row.get("event_type") == "book":
                                    asset = str(row.get("asset_id"))
                                    if asset in current and isinstance(row.get("bids"), list) and isinstance(row.get("asks"), list):
                                        recovered.add(asset)
                    receive = asyncio.create_task(websocket.receive())
            finally:
                receive.cancel()
                await asyncio.gather(receive, return_exceptions=True)
    finally:
        health.pop(index, None)
        emit("market_disconnected", **context, frame_count=frame)


async def sports_once(session, inventory, emit, health):
    connection = uuid.uuid4().hex[:12]
    try:
        async with session.ws_connect(
            SPORTS_WS, timeout=aiohttp.ClientWSTimeout(ws_receive=17, ws_close=5)
        ) as websocket:
            health["sports"] = connection
            emit("sports_connected", connection=connection)
            async for message in websocket:
                receipt = (time.time_ns(), time.monotonic_ns())
                if message.type != aiohttp.WSMsgType.TEXT:
                    raise ConnectionError(f"Sports WS ended with {message.type.name}")
                if message.data == "ping":
                    await websocket.send_str("pong")
                    emit("sports_ping", receipt=receipt, connection=connection)
                    continue
                emit("sports_ws", receipt=receipt, connection=connection, payload=message.data)
                try:
                    rows = json.loads(message.data)
                except json.JSONDecodeError:
                    continue
                for row in rows if isinstance(rows, list) else [rows]:
                    inventory.put_sports(row)
    finally:
        inventory.clear_sports()
        health.pop("sports", None)
        emit("sports_disconnected", connection=connection)


async def reconnect(run_once, emit, label):
    wait = 1
    while True:
        began = time.monotonic()
        try:
            await run_once()
        except (aiohttp.ClientError, ConnectionError, asyncio.TimeoutError) as exc:
            emit("socket_error", socket=label, error=repr(exc))
        if time.monotonic() - began > 15:
            wait = 1
        await asyncio.sleep(wait)
        wait = min(wait * 2, 30)


async def rest_books_loop(session, inventory, emit, health):
    previously_requested = set()
    last_full = 0
    while True:
        desired = inventory.assets()
        now = time.monotonic()
        full = now - last_full >= 150
        pending = sorted(desired if full else desired - previously_requested)
        for offset in range(0, len(pending), 80):
            batch = pending[offset:offset + 80]
            requested_ns = time.time_ns()
            try:
                async with session.post(
                    CLOB + "/books", json=[{"token_id": token} for token in batch]
                ) as response:
                    raw = await response.read()
                    receipt = (time.time_ns(), time.monotonic_ns())
                    response.raise_for_status()
                    books = json.loads(raw)
                    if not isinstance(books, list):
                        raise ValueError("Expected a JSON array from /books")
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                emit("rest_books_error", requested_utc_ns=requested_ns, requested_tokens=batch, error=repr(exc))
                continue
            present = {
                str(book["asset_id"]) for book in books
                if isinstance(book, dict) and "asset_id" in book
                and isinstance(book.get("bids"), list) and isinstance(book.get("asks"), list)
            }
            health["rest"].update({token: receipt[0] for token in present})
            emit(
                "rest_books", receipt=receipt, requested_utc_ns=requested_ns,
                requested_tokens=batch, missing_tokens=sorted(set(batch) - present), payload=books,
            )
        previously_requested = desired
        if full:
            last_full = now
        await asyncio.sleep(5)


async def metadata_loop(session, inventory, emit):
    due = {}
    while True:
        now = time.monotonic()
        pending = [
            condition for condition, market in inventory.markets.items()
            if market.get("listed", True) and due.get(condition, 0) <= now
        ][:6]

        async def fetch(condition):
            try:
                async with session.get(f"{CLOB}/clob-markets/{condition}") as response:
                    raw = await response.read()
                    receipt = (time.time_ns(), time.monotonic_ns())
                    emit(
                        "clob_metadata", receipt=receipt, condition_id=condition,
                        http_status=response.status, payload=json.loads(raw),
                    )
                    due[condition] = time.monotonic() + (300 if response.ok else 45)
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                emit("clob_metadata_error", condition_id=condition, error=repr(exc))
                due[condition] = time.monotonic() + 30

        await asyncio.gather(*(fetch(condition) for condition in pending))
        await asyncio.sleep(1 if pending else 5)


async def observe_status(root, inventory, health, recorder, run):
    while True:
        now = time.time()
        desired = inventory.assets()
        captured = set().union(*(health.get(i, {}).get("tokens", set()) for i in range(SHARDS)))
        subscribed = set().union(*(health.get(i, {}).get("subscribed", set()) for i in range(SHARDS)))
        fresh_rest = {token for token, stamp in health["rest"].items() if time.time_ns() - stamp < 240 * 10**9}
        listed = [market for market in inventory.markets.values() if market.get("listed", True)]
        catalogs = inventory.catalog_status(now)
        catalog_ages = [row["last_valid_refresh_age_seconds"] for row in catalogs.values()]
        status = {
            "status_utc": utc(now).isoformat(),
            "instance": recorder.instance,
            "catalog_confirmed": all(row["confirmed"] for row in catalogs.values()),
            "catalog_age_seconds": max(catalog_ages) if None not in catalog_ages else None,
            "catalog_leagues": catalogs,
            "conditions": len(listed),
            "nba_conditions": sum(m["league"] == "NBA" for m in listed),
            "nfl_conditions": sum(m["league"] == "NFL" for m in listed),
            "games": len({m["game_key"] for m in listed}),
            "desired_assets": len(desired),
            "subscribed_assets": len(desired & subscribed),
            "market_snapshot_assets": len(desired & captured),
            "recent_rest_snapshot_assets": len(desired & fresh_rest),
            "missing_initial_books": sorted(desired - captured - fresh_rest),
            "market_sockets_up": sum(i in health for i in range(SHARDS)),
            "sports_socket_up": "sports" in health,
            "compression": "zstd",
            "compressed_bytes": recorder.bytes_written,
            "disk_cap_bytes": int(recorder.limit),
            "disk_reserve_bytes": int(recorder.reserve),
            "disk_free_bytes": shutil.disk_usage(root).free,
            "stops_at": run["stop_utc"],
        }
        fields = {key: value for key, value in status.items() if key != "instance"}
        recorder.emit("status", **fields)
        atomic_json(root / "status.json", status)
        await asyncio.sleep(10)


async def capture(root, recorder, run):
    inventory = Inventory(root / "inventory.json")
    health = {"rest": {}}
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for name in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(name, stop.set)

    async def wait_deadline():
        while time.time() < run["stop_epoch"]:
            await asyncio.sleep(min(1, max(0, run["stop_epoch"] - time.time())))

    emit = recorder.emit
    (root / "stopped.json").unlink(missing_ok=True)
    emit("run_start", run=run, compression="zstd")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=12, connect=5),
        connector=aiohttp.TCPConnector(limit=40, ttl_dns_cache=120),
        headers={"User-Agent": "polymarket-research-tools/1"},
    ) as session:
        coroutines = [
            *(catalog_loop(session, league, inventory, emit) for league in LEAGUES),
            reconnect(lambda: sports_once(session, inventory, emit, health), emit, "sports"),
            rest_books_loop(session, inventory, emit, health),
            metadata_loop(session, inventory, emit),
            capture_reference(session, inventory.markets, emit),
            observe_status(root, inventory, health, recorder, run),
            recorder.persist(),
        ]
        for index in range(SHARDS):
            coroutines.append(reconnect(
                lambda i=index: market_once(session, inventory, emit, i, health), emit, f"market-{index}"
            ))
        workers = [asyncio.create_task(coro) for coro in coroutines]
        deadline = asyncio.create_task(wait_deadline())
        stopped = asyncio.create_task(stop.wait())
        tasks = [*workers, deadline, stopped]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for worker in workers:
                if worker in done:
                    worker.result()
                    raise RuntimeError("A collector worker exited unexpectedly")
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    reason = "operator_signal" if stop.is_set() else "duration_elapsed"
    emit("run_stop", reason=reason)
    recorder.flush()
    atomic_json(root / "stopped.json", {"reason": reason, "utc": utc(time.time()).isoformat()})
    print(f"Capture stopped: {reason}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--protocol", type=Path, required=True)
    parser.add_argument("--duration-seconds", type=int, required=True)
    parser.add_argument("--cap-gib", type=float, required=True)
    parser.add_argument("--reserve-gib", type=float, required=True)
    args = parser.parse_args()
    if min(args.duration_seconds, args.cap_gib, args.reserve_gib) <= 0:
        parser.error("Duration, disk cap, and disk reserve must be positive")
    if args.output.exists() and not args.output.is_dir():
        parser.error("Output must be a directory")
    args.output.mkdir(parents=True, exist_ok=True)
    run = load_run(args.output / "run.json", args.protocol, args.duration_seconds)
    if time.time() >= run["stop_epoch"]:
        print(f"Capture deadline already elapsed: {run['stop_utc']}", flush=True)
        return 0
    recorder = Recorder(args.output, args.cap_gib * GIB, args.reserve_gib * GIB)
    print(f"Capture run {run['run_id']} through {run['stop_utc']}", flush=True)
    try:
        asyncio.run(capture(args.output, recorder, run))
    except DiskLimit as exc:
        atomic_json(args.output / "stopped.json", {
            "reason": str(exc), "utc": utc(time.time()).isoformat(),
        })
        print(str(exc), flush=True)
        return 75
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
