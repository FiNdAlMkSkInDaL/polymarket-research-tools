"""Inspect the PMData public catalog and its keyless example order book."""

import argparse
import io
import json
import os
import re
import tempfile
from collections import Counter
from datetime import date, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests


API = "https://api.pmdata.dev"
CATALOG = "https://public-data.pmdata.dev/v1/polymarket/markets.parquet"
TIMEOUT = (10, 60)
L2_COLUMNS = (
    "market_slug", "timestamp", "local_timestamp", "event_type",
    "ask_prices", "ask_sizes", "bid_prices", "bid_sizes", "best_ask", "best_bid",
    "pc_price", "pc_size", "pc_side", "new_tick_size", "winning_outcome",
)
CATALOG_COLUMNS = (
    "market_slug", "record_start", "record_end", "yes_outcome", "no_outcome", "series",
)


class PMDataError(RuntimeError):
    """A download or data integrity failure."""


def _slug(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", value):
        raise ValueError("Invalid market slug")
    return value


def _date(value):
    if type(value) is date:
        return value
    return date.fromisoformat(value)


def _request(session, method, url, expected=200, **options):
    try:
        response = session.request(
            method, url, timeout=TIMEOUT, allow_redirects=False, stream=True, **options
        )
    except requests.RequestException:
        raise PMDataError("PMData request failed") from None
    if response.status_code == expected:
        return response
    status = response.status_code
    response.close()
    hint = {
        404: "resource unavailable",
        429: "request rate limit reached",
    }.get(status, "unexpected response")
    raise PMDataError(f"PMData HTTP {status}: {hint}")


def _l2_file(source):
    parquet = pq.ParquetFile(source)
    if not set(L2_COLUMNS).issubset(parquet.schema_arrow.names) or not parquet.metadata.num_rows:
        parquet.close()
        raise PMDataError("PMData L2 Parquet has an unexpected schema or no rows")
    return parquet


def _cached_l2(path):
    if not path.is_file():
        return False
    try:
        with _l2_file(path):
            return True
    except (OSError, ValueError, PMDataError):
        return False


def _download(target, url):
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with requests.Session() as session, _request(
            session, "GET", url
        ) as response:
            with tempfile.NamedTemporaryFile(dir=target.parent, suffix=".partial", delete=False) as output:
                temporary = Path(output.name)
                size = 0
                for chunk in response.iter_content(chunk_size=1 << 20):
                    output.write(chunk)
                    size += len(chunk)
                declared_size = response.headers.get("Content-Length")
                if declared_size and not response.headers.get("Content-Encoding") and size != int(declared_size):
                    raise PMDataError("PMData response ended before its declared size")
        _l2_file(temporary).close()
        os.replace(temporary, target)
        return target
    except requests.RequestException:
        raise PMDataError("PMData download did not complete") from None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def download_sample(cache_dir):
    """Return PMData's keyless Polymarket L2 example."""
    target = Path(cache_dir) / "pmdata-l2-sample.parquet"
    return target if _cached_l2(target) else _download(target, API + "/examples/polymarket/l2")


def iter_l2_rows(path):
    """Yield documented PMData rows in file order, with both clocks in UTC."""
    with _l2_file(path) as parquet:
        for batch in parquet.iter_batches(columns=L2_COLUMNS):
            for row in batch.to_pylist():
                for name in ("timestamp", "local_timestamp"):
                    value = row[name]
                    row[name] = value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
                yield row


class _CatalogReader(io.RawIOBase):
    """Seekable read-only HTTP ranges for the public Parquet catalog."""

    def __init__(self, session):
        super().__init__()
        self._session = session
        self._position = 0
        with _request(session, "HEAD", CATALOG) as response:
            self._size = int(response.headers["Content-Length"])
            self._etag = response.headers.get("ETag")

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self._position

    def seek(self, offset, whence=io.SEEK_SET):
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self._position, io.SEEK_END: self._size}[whence]
        if base + offset < 0:
            raise ValueError("Cannot seek before the catalog")
        self._position = base + offset
        return self._position

    def read(self, size=-1):
        start = self._position
        end = self._size if size < 0 else min(start + size, self._size)
        if end <= start:
            return b""
        headers = {"Range": f"bytes={start}-{end - 1}", "Accept-Encoding": "identity"}
        if self._etag:
            headers["If-Match"] = self._etag
        with _request(self._session, "GET", CATALOG, expected=206, headers=headers) as response:
            if response.headers.get("Content-Range") != f"bytes {start}-{end - 1}/{self._size}":
                raise PMDataError("PMData catalog returned an unexpected byte range")
            data = response.content
        if len(data) != end - start:
            raise PMDataError("PMData catalog byte range was incomplete")
        self._position = end
        return data


def catalog_coverage(market_days):
    """Check requested slugs/days against catalog bounds; bounds alone do not prove a file exists."""
    checks = [(_slug(slug), _date(day)) for slug, day in market_days]
    if not checks:
        return []
    target_slugs = pa.array(sorted({slug for slug, _ in checks}), type=pa.string())
    records = {}
    with requests.Session() as session, _CatalogReader(session) as source, pq.ParquetFile(source) as catalog:
        for batch in catalog.iter_batches(columns=CATALOG_COLUMNS, use_threads=False):
            for record in batch.filter(pc.is_in(batch["market_slug"], value_set=target_slugs)).to_pylist():
                slug = record["market_slug"]
                if slug in records and records[slug] != record:
                    raise PMDataError(f"PMData catalog shows conflicting rows for {slug}")
                records[slug] = record
    result = []
    for slug, day in checks:
        row = records.get(slug)
        lower = row["record_start"].date() if row and row["record_start"] else None
        upper = row["record_end"].date() if row and row["record_end"] else None
        result.append({
            "market_slug": slug,
            "utc_day": day.isoformat(),
            "catalogued": row is not None,
            "in_recorded_date_range": bool(lower and upper and lower <= day <= upper),
            "record_start": lower.isoformat() if lower else None,
            "record_end": upper.isoformat() if upper else None,
            "yes_outcome": row["yes_outcome"] if row else None,
            "no_outcome": row["no_outcome"] if row else None,
            "series": row["series"] if row else None,
        })
    return result


def _l2_summary(path):
    counts = Counter()
    markets = set()
    for row in iter_l2_rows(path):
        counts[row["event_type"]] += 1
        markets.add(row["market_slug"])
    return {"path": str(path), "bytes": path.stat().st_size, "market_slugs": sorted(markets), "events": dict(counts)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    sample = commands.add_parser("sample", help="Download and inspect the keyless L2 example")
    sample.add_argument("--cache-dir", type=Path, required=True)
    catalog = commands.add_parser("catalog", help="Check public catalog date bounds for exact slugs")
    catalog.add_argument("--market-day", nargs=2, metavar=("SLUG", "DATE"), action="append", required=True)
    args = parser.parse_args()
    try:
        if args.command == "sample":
            result = _l2_summary(download_sample(args.cache_dir))
        else:
            result = catalog_coverage(args.market_day)
        print(json.dumps(result, indent=2))
    except (PMDataError, OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
