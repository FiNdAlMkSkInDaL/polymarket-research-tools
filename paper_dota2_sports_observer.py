"""Record Polymarket's Dota sports status stream with local receipt times."""

import argparse
import asyncio
import json
import math
from pathlib import Path
import signal
import time
import uuid

import aiohttp

from paper_capture import DiskLimit, GIB, Recorder, atomic_json


SPORTS = "wss://sports-api.polymarket.com/ws"


def dota_rows(payload):
    values = payload if isinstance(payload, list) else [payload]
    return [row for row in values if isinstance(row, dict) and
            (str(row.get("leagueAbbreviation") or "").casefold() == "dota2" or
             str(row.get("slug") or "").removeprefix("polyv2-").startswith("dota2-"))]


async def run(root, trial, cap_gib=1, reserve_gib=1):
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    end = json.loads(trial.read_bytes())["stop_epoch"]
    if type(end) not in (int, float) or not math.isfinite(end) or end <= 0:
        raise ValueError("stop_epoch must be a positive Unix timestamp")
    run_file = root / "run.json"
    if run_file.exists():
        meta = json.loads(run_file.read_bytes())
        if meta["stop_epoch"] != end:
            raise ValueError("Observer deadline changed")
    else:
        meta = {"start_epoch": time.time(), "stop_epoch": end, "scope": "Public Dota 2 sports updates with local receipt times."}
        atomic_json(run_file, meta)
    tape = root / "sports"
    tape.mkdir(exist_ok=True)
    recorder = Recorder(tape, int(cap_gib * GIB), int(reserve_gib * GIB))
    status = {"connected": False, "connections": 0, "events": 0, "errors": 0}
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass

    async def heartbeat():
        while True:
            atomic_json(root / "status.json", status | {"updated_epoch": time.time(), "stop_epoch": end,
                                                        "capture_bytes": recorder.bytes_written,
                                                        "capture_cap_bytes": recorder.limit})
            await asyncio.sleep(10)

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
        tasks = [asyncio.create_task(recorder.persist()), asyncio.create_task(heartbeat())]
        try:
            backoff = 1
            while time.time() < end and not stop.is_set():
                began = time.monotonic()
                connection = uuid.uuid4().hex[:12]
                try:
                    async with session.ws_connect(SPORTS, timeout=aiohttp.ClientWSTimeout(ws_receive=17, ws_close=5)) as ws:
                        status.update(connected=True, connection=connection, last_connect_epoch=time.time())
                        status["connections"] += 1
                        recorder.emit("sports_connected", connection=connection)
                        while time.time() < end and not stop.is_set():
                            for task in tasks:
                                if task.done():
                                    task.result()
                                    raise RuntimeError("Observer background task ended")
                            message = await ws.receive()
                            receipt = time.time_ns(), time.monotonic_ns()
                            if message.type != aiohttp.WSMsgType.TEXT:
                                raise ConnectionError(f"Sports stream ended with {message.type.name}")
                            if message.data == "ping":
                                await ws.send_str("pong")
                                continue
                            try:
                                rows = dota_rows(json.loads(message.data))
                            except (ValueError, TypeError):
                                status["errors"] += 1
                                recorder.emit("sports_decode_error", receipt=receipt, connection=connection)
                                continue
                            if rows:
                                status["events"] += len(rows)
                                status["last_event_epoch"] = receipt[0] / 1e9
                                recorder.emit("dota_sports_ws", receipt=receipt, connection=connection, events=rows)
                except (aiohttp.ClientError, TimeoutError, ConnectionError) as error:
                    status["errors"] += 1
                    recorder.emit("sports_error", connection=connection, detail=repr(error))
                finally:
                    status.update(connected=False, last_disconnect_epoch=time.time())
                    recorder.emit("sports_disconnected", connection=connection)
                if time.monotonic() - began >= 15:
                    backoff = 1
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            recorder.flush()
            atomic_json(root / "status.json", status | {"updated_epoch": time.time(), "stop_epoch": end,
                                                        "capture_bytes": recorder.bytes_written,
                                                        "capture_cap_bytes": recorder.limit})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--trial", type=Path, required=True, help="JSON file containing stop_epoch in Unix seconds")
    parser.add_argument("--cap-gib", type=float, default=1, help="Maximum compressed capture size in GiB")
    parser.add_argument("--reserve-gib", type=float, default=1, help="Minimum free space in GiB")
    args = parser.parse_args()
    if not all(math.isfinite(value) and value > 0 for value in (args.cap_gib, args.reserve_gib)):
        parser.error("Storage limits must be positive and finite")
    try:
        asyncio.run(run(args.output, args.trial, args.cap_gib, args.reserve_gib))
    except DiskLimit as error:
        atomic_json(args.output / "stopped.json", {"reason": str(error), "epoch": time.time()})
        raise SystemExit(75) from error


if __name__ == "__main__":
    main()
