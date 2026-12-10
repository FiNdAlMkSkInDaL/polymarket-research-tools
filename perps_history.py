"""Read minute bars, mark prices and funding from Polymarket's public perpetuals API."""

import argparse
from datetime import datetime, timezone
import json
import sys
from urllib.parse import urlencode
from urllib.request import urlopen


BASE_URL = "https://api.perpetuals.polymarket.com/v1/info"
MINUTE = 60_000
ENDPOINTS = ("klines", "mark-history", "funding")


def parse_time(value):
    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if timestamp.utcoffset() is None:
        raise ValueError("Supply a timestamp with a UTC offset")
    return int(timestamp.timestamp() * 1000)


def request(endpoint, **params):
    if endpoint not in ENDPOINTS:
        raise ValueError(f"Unknown history endpoint: {endpoint}")
    url = f"{BASE_URL}/{endpoint}?{urlencode(params)}"
    with urlopen(url, timeout=15) as response:
        return json.load(response)


def ordered_unique(rows, timestamp, start, end):
    indexed = {}
    for row in rows:
        ts = int(timestamp(row))
        if not start <= ts < end:
            continue
        if ts in indexed and indexed[ts] != row:
            label = datetime.fromtimestamp(ts / 1000, timezone.utc).isoformat()
            raise ValueError(f"Conflicting duplicate records for {label}")
        indexed[ts] = row
    return [indexed[ts] for ts in sorted(indexed)]


def page(fetch, endpoint, instrument, start, end):
    # Mark history uses an exclusive minute boundary; the other endpoints accept
    # an inclusive millisecond timestamp.
    query_end = end if endpoint == "mark-history" else end - 1
    params = {"instrument_id": instrument, "start_timestamp": start, "end_timestamp": query_end}
    if endpoint != "funding":
        params["interval"] = "1m"
    response = fetch(endpoint, **params)
    if not response["more"]:
        return response["data"]
    pivot = (start + end) // 2 // MINUTE * MINUTE
    if pivot <= start or pivot >= end:
        raise ValueError(f"Cannot paginate {endpoint} within a single minute")
    return page(fetch, endpoint, instrument, start, pivot) + page(fetch, endpoint, instrument, pivot, end)


def history(endpoint, instrument, start, end, *, fetch=request):
    """Read the half-open UTC millisecond interval [start, end)."""
    if endpoint not in ENDPOINTS:
        raise ValueError(f"Unknown history endpoint: {endpoint}")
    if start % MINUTE or end % MINUTE or start >= end:
        raise ValueError("Both boundaries must fall on whole minutes, with end after start")
    chunk = 900 * MINUTE
    rows = (
        row for offset in range(start, end, chunk)
        for row in page(fetch, endpoint, instrument, offset, min(end, offset + chunk))
    )
    if endpoint == "funding":
        return ordered_unique(rows, lambda row: row["timestamp"], start, end)
    result = ordered_unique(rows, lambda row: row[0], start, end)
    if any(int(row[0]) % MINUTE for row in result):
        raise ValueError(f"Misaligned minute timestamp in {endpoint}")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("endpoint", choices=ENDPOINTS)
    parser.add_argument("instrument", help="Public instrument ID")
    parser.add_argument("--start", required=True, type=parse_time, help="Inclusive ISO 8601 timestamp")
    parser.add_argument("--end", required=True, type=parse_time, help="Exclusive ISO 8601 timestamp")
    args = parser.parse_args()
    try:
        rows = history(args.endpoint, args.instrument, args.start, args.end)
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")
    json.dump(rows, sys.stdout)
    print()


if __name__ == "__main__":
    main()
