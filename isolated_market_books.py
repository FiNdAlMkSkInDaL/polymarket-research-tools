"""Recover individual assets after gaps on the public Polymarket order book stream."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from decimal import InvalidOperation
import time

from market_books import BookQuote, MarketBooks, _BookDiscontinuity, _seconds_to_ns, _top_price


TOKEN_ERRORS = (_BookDiscontinuity, InvalidOperation, KeyError, ValueError, TypeError)


@dataclass(frozen=True, slots=True)
class TokenBookQuote(BookQuote):
    book_generation: int


def asset_id(row):
    if not isinstance(row, dict) or not isinstance(token := row.get("asset_id"), str) or not token:
        raise _BookDiscontinuity("Unattributable public market update")
    return token


def exchange_time(row, receipt_utc_ns, max_clock_skew_ns):
    stamp = row["timestamp"]
    if type(stamp) is not int and not (isinstance(stamp, str) and stamp.isascii() and stamp.isdecimal()):
        raise ValueError("Invalid exchange timestamp")
    ms = int(stamp)
    if ms <= 0 or ms * 1_000_000 - receipt_utc_ns > max_clock_skew_ns:
        raise ValueError("Exchange timestamp outside receipt clock")
    return ms


class IsolatedMarketBooks(MarketBooks):
    """Expose a new quote only after a fresh, valid native snapshot following a gap."""

    def __init__(self, *, max_quote_age_s, max_clock_skew_s, max_snapshot_age_s,
                 reseed_cooldown_s, max_reseeds_per_sync):
        """Configure freshness, time between resubscriptions, and the resubscription batch limit."""
        super().__init__(max_quote_age_s=max_quote_age_s, max_clock_skew_s=max_clock_skew_s)
        self._max_snapshot_age_ns = _seconds_to_ns(max_snapshot_age_s, allow_zero=True)
        self._reseed_cooldown_ns = _seconds_to_ns(reseed_cooldown_s)
        if type(max_reseeds_per_sync) is not int or max_reseeds_per_sync < 1:
            raise ValueError("max_reseeds_per_sync must be a positive integer")
        self._max_reseeds_per_sync = max_reseeds_per_sync
        self._generation = {}
        self._next_generation = 0
        self._seed_floor = {}
        self._reseed_last = {}
        self._reseed_out = set()
        self._resolved = set()
        self._poisoned = False
        self.invalidations = Counter()
        self.reseed_requests = 0
        self.unattributed_failures = 0

    def health(self):
        return super().health() | {"quote_chain_invalidations": sum(self.invalidations.values()),
                                   "quote_chain_invalidation_reasons": dict(self.invalidations),
                                   "quarantined_tokens": len(self._seed_floor),
                                   "snapshot_reseeds": self.reseed_requests,
                                   "unattributed_book_failures": self.unattributed_failures}

    def quotes(self, tokens, *, at_mono_ns, max_age_s=None):
        if self._poisoned:
            return {}
        quotes = super().quotes(tokens, at_mono_ns=at_mono_ns, max_age_s=max_age_s)
        return {token: TokenBookQuote(q.bid, q.ask, q.bid_size, q.ask_size, q.received_mono_ns,
                                      q.received_utc_ns, q.exchange_utc_ms, q.connection, self._generation[token])
                for token, q in quotes.items() if token in self._generation}

    def _drop(self, token, mono_ns, stamp, reason):
        book = self._books.pop(token, None)
        prior_exchange = book.exchange_utc_ms if book is not None else 0
        old_exchange, old_mono = self._seed_floor.get(token, (0, 0))
        self._seed_floor[token] = max(prior_exchange or 0, old_exchange, stamp or 0), max(mono_ns, old_mono)
        self._generation.pop(token, None)
        self.invalidations[reason] += 1

    def _is_watched(self, token):
        return token in self._target and token not in self._reseed_out and token not in self._resolved

    def _token_update(self, token, kind, row, mono_ns, utc_ns):
        if not self._is_watched(token):
            return
        stamp = None
        try:
            stamp = exchange_time(row, utc_ns, self._max_clock_skew_ns)
            if kind == "tick_size_change":
                raise _BookDiscontinuity("tick_size_changed")
            if kind != "book" and token not in self._books:
                # We cannot apply deltas without a seed, but a later seed must
                # cover the updates the receiver already saw and discarded.
                floor_exchange, floor_receipt = self._seed_floor.get(token, (0, 0))
                self._seed_floor[token] = max(floor_exchange, stamp), max(floor_receipt, mono_ns)
                return
            if token in self._seed_floor:
                floor_exchange, floor_receipt = self._seed_floor[token]
                if (stamp < floor_exchange or mono_ns <= floor_receipt
                        or utc_ns - stamp * 1_000_000 > self._max_snapshot_age_ns):
                    return
            if kind == "best_bid_ask":
                # A late BBO cannot replace verified depth or refresh its age.
                if stamp < self._books[token].exchange_utc_ms:
                    return
                if "best_bid" not in row or "best_ask" not in row:
                    raise ValueError("Incomplete best-price message")
            if kind == "price_change":
                changes = row["price_changes"]
                for change in changes[:-1]:
                    _top_price(change["best_bid"], empty=0)
                    _top_price(change["best_ask"], empty=1)
                if "best_bid" not in changes[-1] or "best_ask" not in changes[-1]:
                    raise ValueError("Missing advertised best price")
            super()._process(row, mono_ns, utc_ns)
            if self._books[token].quote is None:
                raise _BookDiscontinuity("crossed_or_one_sided_book")
        except TOKEN_ERRORS as exc:
            self._drop(token, mono_ns, stamp, str(exc) if isinstance(exc, _BookDiscontinuity) else "malformed_book_update")
            return
        if token not in self._generation:
            self._next_generation += 1
            self._generation[token] = self._next_generation
        self._seed_floor.pop(token, None)
        self._reseed_last.pop(token, None)

    def _process_frame(self, rows, mono_ns, utc_ns):
        for row in rows if isinstance(rows, list) else [rows]:
            if not isinstance(row, dict):
                raise _BookDiscontinuity("Unattributable public market frame")
            kind = row.get("event_type")
            if kind in ("book", "best_bid_ask", "tick_size_change"):
                self._token_update(asset_id(row), kind, row, mono_ns, utc_ns)
            elif kind == "price_change":
                changes = row.get("price_changes")
                if not isinstance(changes, list):
                    raise _BookDiscontinuity("Unattributable public market delta")
                grouped = defaultdict(list)
                for change in changes:
                    grouped[asset_id(change)].append(change)
                for token, entries in grouped.items():
                    self._token_update(token, kind, row | {"price_changes": entries}, mono_ns, utc_ns)
            elif kind == "market_resolved":
                tokens = row.get("assets_ids", row.get("asset_ids"))
                if not isinstance(tokens, list) or not tokens or any(not isinstance(t, str) or not t for t in tokens):
                    raise _BookDiscontinuity("Unattributable public market resolution")
                for token in self._target.intersection(tokens):
                    self._drop(token, mono_ns, None, "market_resolved")
                    self._seed_floor.pop(token, None)
                    self._resolved.add(token)
            elif kind not in ("last_trade_price", "new_market"):
                raise _BookDiscontinuity("Unknown public market event")

    def _process(self, rows, receipt_mono_ns, receipt_utc_ns):
        if self._poisoned:
            raise _BookDiscontinuity("Public market socket requires a fresh connection")
        try:
            self._process_frame(rows, receipt_mono_ns, receipt_utc_ns)
        except _BookDiscontinuity:
            self.unattributed_failures += 1
            self._poisoned = True
            self._books.clear()
            raise

    def _sync_tokens(self, desired_tokens, now):
        desired = set(desired_tokens)
        for token in (self._target | self._seed_floor.keys() | self._resolved) - desired:
            self._books.pop(token, None)
            self._generation.pop(token, None)
            self._seed_floor.pop(token, None)
            self._reseed_last.pop(token, None)
            self._resolved.discard(token)
        if self._reseed_out:
            # The previous call asked the same socket loop to unsubscribe them.
            # Return them on the next sync, if still desired, for a native snapshot.
            self._reseed_out.clear()
            return desired
        missing = sorted((self._target & self._seed_floor.keys()) - self._resolved)
        retry = [token for token in missing if now - self._reseed_last.get(token, -self._reseed_cooldown_ns)
                 >= self._reseed_cooldown_ns][:self._max_reseeds_per_sync]
        self._reseed_last.update(dict.fromkeys(retry, now))
        self._reseed_out.update(retry)
        self.reseed_requests += len(retry)
        return desired - self._reseed_out

    async def _listen(self, session, desired_tokens):
        self._poisoned = False
        try:
            await super()._listen(session, lambda: self._sync_tokens(desired_tokens(), time.monotonic_ns()))
        finally:
            self._generation.clear()
            self._seed_floor.clear()
            self._reseed_last.clear()
            self._reseed_out.clear()
            self._resolved.clear()
