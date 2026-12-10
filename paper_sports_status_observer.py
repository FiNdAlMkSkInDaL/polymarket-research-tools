"""Record independent receipt-timed NBA and NFL ESPN game status observations."""

import argparse
import asyncio
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import signal
import time

import aiohttp

from paper_capture import DiskLimit, GIB, Recorder, atomic_json, load_run


SPORTS = {"NBA": "basketball/nba", "NFL": "football/nfl"}
BASE = "https://site.api.espn.com/apis/site/v2/sports"


def timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("ESPN fixture timestamp has no timezone")
    return parsed.timestamp()


def normalize(payload):
    result = []
    for event in payload["events"]:
        competition, = event["competitions"]
        status = competition["status"]
        details = status["type"]
        sides = {}
        for participant in competition["competitors"]:
            side = participant["homeAway"]
            if side in sides:
                raise ValueError("Duplicate ESPN competitor orientation")
            sides[side] = {"id": str(participant["team"]["id"]),
                           "abbreviation": participant["team"]["abbreviation"]}
        if set(sides) != {"home", "away"}:
            raise ValueError("Missing ESPN competitor orientation")
        result.append({"event_id": str(event["id"]), "start_epoch": timestamp(competition.get("date") or event["date"]),
                       "teams": sides, "status": details, "period": status.get("period"),
                       "clock": status.get("displayClock"), "completed": details.get("completed")})
    return result


class Observer:
    def __init__(self, config, root, cap_gib=1, reserve_gib=1):
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.root = root
        rules = json.loads(config.read_bytes())
        required = ("schedule_refresh_seconds", "active_scoreboard_interval_seconds",
                    "pre_game_seconds", "max_game_seconds", "duration_seconds")
        for key in required:
            if type(rules.get(key)) is not int or rules[key] < (0 if key == "pre_game_seconds" else 1):
                raise ValueError(f"Invalid number of seconds for {key}")
        self.calendar_interval = rules["schedule_refresh_seconds"]
        self.poll_interval = rules["active_scoreboard_interval_seconds"]
        self.pre_game_seconds = rules["pre_game_seconds"]
        self.max_game_seconds = rules["max_game_seconds"]
        self.run_info = load_run(root / "run.json", config, rules["duration_seconds"])
        tape = root / "status-feed"
        tape.mkdir(exist_ok=True)
        self.recorder = Recorder(tape, int(cap_gib * GIB), int(reserve_gib * GIB))
        self.events = {}
        self.last_success = {}
        self.next_request = {}
        self.counters = Counter()
        self.next_calendar = 0

    async def poll(self, session, league, day, purpose):
        key = (league, day)
        if time.monotonic() < self.next_request.get(key, 0):
            return
        url = f"{BASE}/{SPORTS[league]}/scoreboard"
        try:
            async with session.get(url, params={"dates": day, "limit": 100},
                                   timeout=aiohttp.ClientTimeout(total=10)) as response:
                raw = await response.read()
                receipt = time.time_ns(), time.monotonic_ns()
                if response.status in (403, 429, 503):
                    self.next_request[key] = time.monotonic() + 60
                response.raise_for_status()
                payload = json.loads(raw)
                events = normalize(payload)
            self.events[key] = events
            self.last_success[key] = receipt[0] / 1e9
            self.counters["successful_requests"] += 1
            self.recorder.emit("scoreboard", receipt=receipt, league=league, day=day, purpose=purpose, events=events)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, KeyError, TypeError) as exc:
            self.counters["errors"] += 1
            self.recorder.emit("scoreboard_error", league=league, day=day, purpose=purpose, detail=repr(exc))

    async def run(self):
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, stop.set)
            except NotImplementedError:
                pass
        persist = asyncio.create_task(self.recorder.persist())
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12)) as session:
            try:
                while not stop.is_set() and time.time() < self.run_info["stop_epoch"]:
                    if persist.done():
                        persist.result()
                        raise RuntimeError("Status recorder stopped")
                    now = time.time()
                    if now >= self.next_calendar:
                        today = datetime.now(timezone.utc).date()
                        for league in SPORTS:
                            for offset in (-1, 0, 1):
                                day = (today + timedelta(days=offset)).strftime("%Y%m%d")
                                await self.poll(session, league, day, "calendar")
                                await asyncio.sleep(.4)
                        self.next_calendar = time.time() + self.calendar_interval
                    now = time.time()
                    active = [key for key, events in self.events.items() if any(
                        event["start_epoch"] - self.pre_game_seconds <= now <= event["start_epoch"] + self.max_game_seconds
                        and event["completed"] is not True for event in events)]
                    for league, day in active:
                        await self.poll(session, league, day, "near_live")
                        await asyncio.sleep(.4)
                    atomic_json(self.root / "status.json", {
                        "updated_epoch": time.time(), "start_epoch": self.run_info["start_epoch"],
                        "stop_epoch": self.run_info["stop_epoch"], "active_scoreboards": [list(k) for k in active],
                        "last_success_epoch": {"/".join(k): v for k, v in self.last_success.items()},
                        "fixture_count": sum(len(v) for v in self.events.values()), "counters": dict(self.counters),
                        "capture_bytes": self.recorder.bytes_written, "capture_cap_bytes": self.recorder.limit,
                        "disk_reserve_bytes": self.recorder.reserve})
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=self.poll_interval)
                    except asyncio.TimeoutError:
                        pass
            finally:
                persist.cancel()
                await asyncio.gather(persist, return_exceptions=True)
                self.recorder.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cap-gib", type=float, default=1, help="Maximum compressed capture size in GiB")
    parser.add_argument("--reserve-gib", type=float, default=1, help="Minimum free space in GiB")
    args = parser.parse_args()
    if not all(math.isfinite(value) and value > 0 for value in (args.cap_gib, args.reserve_gib)):
        parser.error("Storage limits must be positive and finite")
    try:
        asyncio.run(Observer(args.config, args.output, args.cap_gib, args.reserve_gib).run())
    except DiskLimit as exc:
        atomic_json(args.output / "stopped.json", {"reason": str(exc), "epoch": time.time()})
        raise SystemExit(75) from exc


if __name__ == "__main__":
    main()
