"""Reconstruct public Polymarket CLOB quotes from snapshots and price changes."""

import asyncio
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import json
import logging
import math
import time
from uuid import uuid4

import aiohttp


MARKET_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
SECOND_NS = 1_000_000_000
LOG = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class BookQuote:
    bid: Decimal
    ask: Decimal
    bid_size: Decimal
    ask_size: Decimal
    received_mono_ns: int
    received_utc_ns: int
    exchange_utc_ms: int
    connection: str


@dataclass(slots=True)
class _Book:
    bids: dict = field(default_factory=dict)
    asks: dict = field(default_factory=dict)
    exchange_utc_ms: int | None = None
    quote: BookQuote | None = None

    def top(self):
        return max(self.bids, default=None), min(self.asks, default=None)


class _BookDiscontinuity(ConnectionError):
    pass


def _decimal(value):
    if value is None:
        raise ValueError("Missing book value")
    try:
        result = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("Invalid book value") from exc
    if not result.is_finite():
        raise ValueError("Non-finite book value")
    return result


def _level(row):
    price, size = _decimal(row["price"]), _decimal(row["size"])
    if not 0 < price < 1 or size < 0:
        raise ValueError("Book level outside valid range")
    return price, size


def _levels(rows):
    if not isinstance(rows, list):
        raise ValueError("Invalid book snapshot")
    levels = {}
    for row in rows:
        price, size = _level(row)
        if size:
            levels[price] = size
    return levels


def _top_price(value, *, empty):
    if value in (None, ""):
        return None
    price = _decimal(value)
    if price == empty:
        return None
    if not 0 < price < 1:
        raise ValueError("Invalid best price")
    return price


def _seconds_to_ns(value, *, allow_zero=False):
    if not math.isfinite(value) or value < 0 or (value == 0 and not allow_zero):
        raise ValueError("Expected a finite duration in seconds")
    return round(value * SECOND_NS)


class MarketBooks:
    """Keep executable quotes only while a live snapshot and delta chain agree."""

    def __init__(self, *, max_quote_age_s, max_clock_skew_s):
        """Set the maximum quote age and tolerated lead of the exchange clock, in seconds."""
        self._max_quote_age_ns = _seconds_to_ns(max_quote_age_s, allow_zero=True)
        self._max_clock_skew_ns = _seconds_to_ns(max_clock_skew_s, allow_zero=True)
        self._connection = None
        self._socket = None
        self._target = set()
        self._books = {}
        self._last_pong = 0
        self._last_error = None
        self._connections = 0
        self._snapshots = 0
        self._deltas = 0

    def health(self):
        now = time.monotonic_ns()
        return {
            "connection": self._connection,
            "connections": self._connections,
            "subscribed": len(self._target),
            "snapshot_tokens": len(self._books),
            "fresh_quote_tokens": len(self.quotes(self._target, at_mono_ns=now)),
            "snapshots": self._snapshots,
            "deltas": self._deltas,
            "last_error": self._last_error,
        }

    def quotes(self, tokens, *, at_mono_ns, max_age_s=None):
        """Return current quotes for the given local monotonic timestamp."""
        if self._socket is None or self._socket.closed or at_mono_ns - self._last_pong > 30 * SECOND_NS:
            return {}
        max_age_ns = (self._max_quote_age_ns if max_age_s is None
                      else _seconds_to_ns(max_age_s, allow_zero=True))
        result = {}
        for token in tokens:
            book = self._books.get(token)
            if book is None or book.quote is None:
                continue
            age = at_mono_ns - book.quote.received_mono_ns
            server_age = book.quote.received_utc_ns - book.quote.exchange_utc_ms * 1_000_000
            if 0 <= age and -self._max_clock_skew_ns <= server_age and age + max(0, server_age) <= max_age_ns:
                result[token] = book.quote
        return result

    def _refresh(self, book, receipt_mono_ns, receipt_utc_ns, exchange_utc_ms):
        if book.exchange_utc_ms is not None and exchange_utc_ms < book.exchange_utc_ms:
            raise _BookDiscontinuity("Book exchange timestamp went backwards")
        book.exchange_utc_ms = exchange_utc_ms
        bid, ask = book.top()
        book.quote = None
        if bid is not None and ask is not None and bid < ask:
            book.quote = BookQuote(
                bid, ask, book.bids[bid], book.asks[ask],
                receipt_mono_ns, receipt_utc_ns, exchange_utc_ms, self._connection,
            )

    def _process(self, rows, receipt_mono_ns, receipt_utc_ns):
        for row in rows if isinstance(rows, list) else [rows]:
            if not isinstance(row, dict):
                continue
            event_type = row.get("event_type")
            token = row.get("asset_id")
            if event_type == "book" and token in self._target:
                book = _Book(_levels(row["bids"]), _levels(row["asks"]))
                previous = self._books.get(token)
                if previous is not None:
                    book.exchange_utc_ms = previous.exchange_utc_ms
                self._refresh(book, receipt_mono_ns, receipt_utc_ns, int(row["timestamp"]))
                self._books[token] = book
                self._snapshots += 1
            elif event_type == "price_change":
                self._apply_deltas(row, receipt_mono_ns, receipt_utc_ns)
            elif event_type == "best_bid_ask" and token in self._books:
                book = self._books[token]
                if int(row["timestamp"]) >= book.exchange_utc_ms:
                    self._check_top(book, row)
            elif event_type == "market_resolved":
                for asset in row.get("assets_ids", []):
                    self._books.pop(asset, None)

    @staticmethod
    def _check_top(book, row):
        if "best_bid" not in row or "best_ask" not in row:
            return
        advertised = (
            _top_price(row["best_bid"], empty=0),
            _top_price(row["best_ask"], empty=1),
        )
        if book.top() != advertised:
            raise _BookDiscontinuity("Reconstructed book disagrees with advertised best prices")

    def _apply_deltas(self, row, receipt_mono_ns, receipt_utc_ns):
        by_token = {}
        for change in row["price_changes"]:
            token = change["asset_id"]
            if token not in self._books:
                continue
            book = self._books[token]
            price, size = _level(change)
            side = change["side"]
            if side not in ("BUY", "SELL"):
                raise ValueError("Unknown book side")
            levels = book.bids if side == "BUY" else book.asks
            if size:
                levels[price] = size
            else:
                levels.pop(price, None)
            by_token[token] = change
            self._deltas += 1
        for token, change in by_token.items():
            book = self._books[token]
            self._check_top(book, change)
            self._refresh(book, receipt_mono_ns, receipt_utc_ns, int(row["timestamp"]))

    async def _listen(self, session, desired_tokens):
        async with session.ws_connect(
            MARKET_WS, max_msg_size=32 * 1024**2, timeout=aiohttp.ClientWSTimeout(ws_close=5)
        ) as ws:
            self._connection = uuid4().hex[:12]
            self._socket = ws
            self._connections += 1
            self._last_pong = time.monotonic_ns()
            try:
                await self._read(ws, desired_tokens)
            finally:
                self._socket = None
                self._books.clear()
                self._target.clear()
                self._connection = None

    async def _read(self, ws, desired_tokens):
        started = False
        next_ping = 0
        next_sync = 0
        while True:
            now = time.monotonic_ns()
            if now >= next_sync:
                desired = set(desired_tokens())
                added, removed = desired - self._target, self._target - desired
                if added:
                    request = {"assets_ids": sorted(added), "custom_feature_enabled": True}
                    request.update({"operation": "subscribe"} if started else {"type": "market"})
                    await ws.send_json(request)
                    self._target.update(added)
                    started = True
                if removed:
                    self._target.difference_update(removed)
                    for token in removed:
                        self._books.pop(token, None)
                    await ws.send_json({"assets_ids": sorted(removed), "operation": "unsubscribe"})
                next_sync = now + SECOND_NS
            if now >= next_ping:
                await ws.send_str("PING")
                next_ping = now + 10 * SECOND_NS
            if now - self._last_pong > 30 * SECOND_NS:
                raise TimeoutError("No public market heartbeat for 30 seconds")
            try:
                message = await ws.receive(timeout=0.5)
            except asyncio.TimeoutError:
                continue
            receipt_mono_ns, receipt_utc_ns = time.monotonic_ns(), time.time_ns()
            if message.type != aiohttp.WSMsgType.TEXT:
                raise ConnectionError(f"Public market stream ended with {message.type.name}")
            if message.data == "PONG":
                self._last_pong = receipt_mono_ns
                continue
            rows = json.loads(message.data)
            self._process(rows, receipt_mono_ns, receipt_utc_ns)

    async def run(self, session, desired_tokens):
        delay = 1
        while True:
            if not desired_tokens():
                await asyncio.sleep(1)
                continue
            began = time.monotonic()
            try:
                await self._listen(session, desired_tokens)
            except (aiohttp.ClientError, ConnectionError, TimeoutError, ValueError, KeyError, TypeError) as exc:
                self._last_error = f"{type(exc).__name__}: {exc}"
                LOG.warning("Reconnecting public market books after %s", self._last_error)
            if time.monotonic() - began >= 15:
                delay = 1
            await asyncio.sleep(delay)
            delay = min(30, delay * 2)
