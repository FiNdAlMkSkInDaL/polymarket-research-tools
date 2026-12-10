"""Read public price history for live games and check settlement for completed markets."""

import asyncio
import json
import time

import aiohttp


DATA_API = "https://data-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
BATCH_SIZE = 20
POLL_SECONDS = 60
LOOKBACK_SECONDS = 3600
HTTP_TIMEOUT = aiohttp.ClientTimeout(total=5)


def _batches(items):
    for start in range(0, len(items), BATCH_SIZE):
        yield items[start : start + BATCH_SIZE]


def _known_finished(game):
    sports = game.get("sports") or {}
    event = game["event"]
    return any((sports.get("ended"), event.get("ended"), event.get("closed"), game["market"].get("closed")))


async def _capture_response(session, method, url, *, params=None, body=None):
    requested_ns = time.time_ns()
    async with session.request(method, url, params=params, json=body, timeout=HTTP_TIMEOUT) as response:
        raw_body = await response.read()
        received_utc_ns = time.time_ns()
        received_monotonic_ns = time.monotonic_ns()
        retry_after = response.headers.get("Retry-After")
        sample = {
            "request": {"method": method, "url": url, "params": params, "body": body},
            "requested_utc_ns": requested_ns,
            "received_utc_ns": received_utc_ns,
            "received_monotonic_ns": received_monotonic_ns,
            "http_status": response.status,
        }
        if response.status == 200:
            sample["payload"] = json.loads(raw_body)
            return sample, 0
        sample["error"] = raw_body[:500].decode("utf-8", errors="replace")
        try:
            wait_seconds = min(120, max(0, int(retry_after or 0)))
        except ValueError:
            wait_seconds = 0
        if response.status == 429:
            wait_seconds = max(wait_seconds, 5)
        return sample, wait_seconds


async def _request(session, emit, kind, source, method, url, *, params=None, body=None):
    try:
        sample, retry_after = await _capture_response(session, method, url, params=params, body=body)
    except (aiohttp.ClientError, TimeoutError, ValueError) as error:
        emit(
            "reference_error",
            source=source,
            request={"method": method, "url": url, "params": params, "body": body},
            received_utc_ns=time.time_ns(),
            received_monotonic_ns=time.monotonic_ns(),
            error=f"{type(error).__name__}: {error}",
        )
        return None, 0
    if sample["http_status"] != 200:
        emit("reference_error", source=source, **sample)
        return None, retry_after
    emit(kind, source=source, **sample)
    return sample, 0


async def _history_loop(session, state, emit):
    while True:
        start = time.monotonic()
        games = [
            game for game in state.values()
            if game.get("listed", True) and not _known_finished(game)
            and (game.get("sports") or {}).get("live", game["event"].get("live")) is True
        ]
        assets = list(dict.fromkeys(token for game in games for token in game["tokens"]))
        retry_after = 0
        for batch in _batches(assets):
            now = int(time.time())
            _, retry_after = await _request(
                session,
                emit,
                "price_history_poll",
                "clob_batch_prices_history",
                "POST",
                CLOB + "/batch-prices-history",
                body={"markets": batch, "start_ts": now - LOOKBACK_SECONDS, "end_ts": now, "fidelity": 1},
            )
            if retry_after:
                break
        await asyncio.sleep(max(0.1, retry_after, POLL_SECONDS - (time.monotonic() - start)))


def _settled_conditions(sample, requested):
    payload = sample["payload"] if sample else None
    rows = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        return set()
    found = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        payouts = row.get("payouts")
        if (
            row.get("condition_id") in requested
            and row.get("resolved_at")
            and isinstance(payouts, list)
            and len(payouts) == 2
            and all(type(value) is int and value >= 0 for value in payouts)
            and sum(payouts) > 0
        ):
            found.add(row["condition_id"])
    return found


async def _resolution_loop(session, state, emit):
    resolved = set()
    while True:
        conditions = [
            condition for condition, game in state.items()
            if condition not in resolved and (_known_finished(game) or game.get("listed") is False)
        ]
        retry_after = 0
        for batch in _batches(conditions):
            sample, retry_after = await _request(
                session,
                emit,
                "resolution_poll",
                "data_api_v2_resolutions",
                "GET",
                DATA_API + "/v2/resolutions",
                params={"condition": ",".join(batch)},
            )
            if retry_after:
                break
            resolved.update(_settled_conditions(sample, batch))
        await asyncio.sleep(max(POLL_SECONDS, retry_after))


async def capture_reference(session, state, emit):
    """Poll public reference feeds until cancelled, without modifying market state."""
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(_history_loop(session, state, emit))
        tasks.create_task(_resolution_loop(session, state, emit))
