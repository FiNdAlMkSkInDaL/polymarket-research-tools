"""Inspect completed gzip or Zstandard NDJSON chunks from the paper capture."""

import argparse
import glob
import gzip
import json
import sys
import zlib
from collections import Counter
from pathlib import Path

import zstandard


ENVELOPE = {"kind", "utc_ns", "monotonic_ns", "seq", "instance"}


def _paths(arguments):
    paths = {}
    for argument in arguments:
        path = Path(argument)
        matches = [path] if path.is_file() else map(Path, sorted(glob.glob(argument)))
        files = [match.resolve() for match in matches if match.is_file()]
        if not files:
            raise ValueError(f"No capture file matches {argument}")
        for match in files:
            paths[match] = None
    return paths


def _messages(payload):
    if not isinstance(payload, str):
        raise ValueError("WebSocket payload must be the original text")
    if payload.lower() in {"ping", "pong"}:
        return []
    message = json.loads(payload)
    if isinstance(message, dict):
        return [message]
    if not isinstance(message, list) or not all(isinstance(item, dict) for item in message):
        raise ValueError("WebSocket JSON must contain event objects")
    return message


def _token_details(summary, token):
    if not isinstance(token, str) or not token:
        raise ValueError("Missing or invalid snapshot asset ID")
    return summary["tokens"].setdefault(token, {
        "catalogued": False,
        "market_ws_books": 0,
        "rest_books": 0,
        "first_market_ws_snapshot": None,
    })


def _inspect_record(record, summary, cursors):
    if not isinstance(record, dict) or not ENVELOPE.issubset(record):
        raise ValueError("Missing capture record envelope")
    kind = record["kind"]
    instance = record["instance"]
    if not isinstance(kind, str) or not kind or not isinstance(instance, str) or not instance:
        raise ValueError("kind and instance must be nonempty strings")
    for field in ("utc_ns", "monotonic_ns", "seq"):
        if type(record[field]) is not int or record[field] < 0:
            raise ValueError(f"{field} must be a nonnegative integer")

    seq = record["seq"]
    monotonic_ns = record["monotonic_ns"]
    if instance in cursors:
        old_seq, old_monotonic_ns = cursors[instance]
        if seq <= old_seq or monotonic_ns < old_monotonic_ns:
            raise ValueError(f"Record order went backward for instance {instance}")
        summary["sequence_numbers_absent"] += seq - old_seq - 1
    cursors[instance] = (seq, monotonic_ns)
    summary["records_by_kind"][kind] += 1

    if kind in {"market_ws", "sports_ws"}:
        messages = _messages(record.get("payload"))
        if kind == "market_ws":
            for message in messages:
                event_type = message.get("event_type", "unknown")
                summary["market_ws_events"][event_type] += 1
                if event_type == "book":
                    details = _token_details(summary, message.get("asset_id"))
                    details["market_ws_books"] += 1
                    if details["first_market_ws_snapshot"] is None:
                        details["first_market_ws_snapshot"] = {
                            field: record[field] for field in ("instance", "seq", "utc_ns")
                        }
    elif kind == "rest_books":
        books = record.get("payload")
        if not isinstance(books, list) or not all(isinstance(book, dict) for book in books):
            raise ValueError("rest_books payload must be a list of book objects")
        for book in books:
            _token_details(summary, book.get("asset_id"))["rest_books"] += 1
    elif kind == "catalog":
        markets = record.get("markets")
        if not isinstance(markets, list) or not all(isinstance(market, dict) for market in markets):
            raise ValueError("catalog markets must be a list of market objects")
        for market in markets:
            tokens = market.get("tokens")
            if not isinstance(tokens, list) or len(tokens) != 2:
                raise ValueError("Catalog market must have two token IDs")
            for token in tokens:
                _token_details(summary, token)["catalogued"] = True
    elif kind == "status":
        summary["latest_status"] = record


def inspect(paths):
    summary = {
        "records_by_kind": Counter(),
        "market_ws_events": Counter(),
        "sequence_numbers_absent": 0,
        "tokens": {},
        "latest_status": None,
        "errors": 0,
    }
    cursors = {}
    for path in paths:
        try:
            opener = zstandard.open if path.suffix == ".zst" else gzip.open
            with opener(path, "rt", encoding="utf-8") as stream:
                for line_number, line in enumerate(stream, 1):
                    try:
                        _inspect_record(json.loads(line), summary, cursors)
                    except (ValueError, TypeError) as error:
                        summary["errors"] += 1
                        if summary["errors"] <= 20:
                            print(f"{path}:{line_number}: {error}", file=sys.stderr)
        except (OSError, EOFError, UnicodeError, zlib.error, zstandard.ZstdError) as error:
            summary["errors"] += 1
            print(f"{path}: {error}", file=sys.stderr)
    summary["catalogued_tokens"] = sum(token["catalogued"] for token in summary["tokens"].values())
    summary["catalogued_tokens_with_ws_snapshot"] = sum(
        token["catalogued"] and token["market_ws_books"] > 0
        for token in summary["tokens"].values()
    )
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chunks", nargs="+", help="Completed gzip or Zstandard files in capture order")
    arguments = parser.parse_args()
    try:
        paths = _paths(arguments.chunks)
    except ValueError as error:
        parser.error(str(error))
    summary = inspect(paths)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return int(summary["errors"] > 0 or not summary["records_by_kind"])


if __name__ == "__main__":
    sys.exit(main())
