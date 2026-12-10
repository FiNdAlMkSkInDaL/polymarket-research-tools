"""Verify per-asset order book recovery using synthetic WebSocket messages."""

import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import aiohttp

from market_books import SECOND_NS, _BookDiscontinuity
from isolated_market_books import IsolatedMarketBooks


MONO = 100 * SECOND_NS
UTC = 1_700_000_000 * SECOND_NS
MILLISECOND = 1_000_000
TOKENS = {"a", "b", "c"}
QUOTE_AGE_S = 8


def make_books():
    return IsolatedMarketBooks(
        max_quote_age_s=QUOTE_AGE_S,
        max_clock_skew_s=0,
        max_snapshot_age_s=QUOTE_AGE_S,
        reseed_cooldown_s=2,
        max_reseeds_per_sync=3,
    )


def snapshot(token, offset=0, *, ask=".60", size="100", bid=".55"):
    return {"event_type": "book", "asset_id": token, "timestamp": str((UTC + offset) // MILLISECOND),
            "bids": [{"price": bid, "size": "100"}], "asks": [{"price": ask, "size": size}]}


def bbo(token, offset, *, ask=".61"):
    return {"event_type": "best_bid_ask", "asset_id": token, "timestamp": str((UTC + offset) // MILLISECOND),
            "best_bid": ".55", "best_ask": ask}


def delta(offset, *changes):
    return {"event_type": "price_change", "timestamp": str((UTC + offset) // MILLISECOND),
            "price_changes": list(changes)}


def change(token, *, price=".60", size="99", side="SELL", ask=".60"):
    return {"asset_id": token, "price": price, "size": size, "side": side, "best_bid": ".55", "best_ask": ask}


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.books = make_books()
        self.books._connection = "one-socket"
        self.books._socket = SimpleNamespace(closed=False)
        self.books._target = TOKENS.copy()
        self.books._last_pong = MONO
        self.feed([snapshot(token) for token in sorted(TOKENS)], 0)

    def feed(self, packet, offset):
        self.books._process(packet, MONO + offset, UTC + offset)

    def quotes(self, offset):
        return self.books.quotes(TOKENS, at_mono_ns=MONO + offset)

    def test_malformed_token_in_multi_asset_packet_preserves_other_depth(self):
        initial = self.quotes(0)
        offset = MILLISECOND
        self.feed(delta(offset, change("a", side="BROKEN"), change("b")), offset)
        now = self.quotes(offset)
        self.assertEqual(set(now), {"b", "c"})
        self.assertEqual(now["b"].ask_size, 99)
        self.assertEqual(now["b"].book_generation, initial["b"].book_generation)
        self.assertEqual(now["b"].connection, initial["b"].connection)
        self.assertEqual(self.books.invalidations, {"malformed_book_update": 1})

    def test_delta_batch_bbo_mismatch_only_drops_bad_token(self):
        offset = MILLISECOND
        self.feed(delta(offset, change("a", ask=".65"), change("b", size="101")), offset)
        now = self.quotes(offset)
        self.assertNotIn("a", now)
        self.assertEqual(now["b"].ask_size, 101)
        self.assertEqual(set(now), {"b", "c"})

    def test_backward_snapshot_invalidates_only_one_asset_and_rejects_stale_seed(self):
        old = self.quotes(0)["a"]
        self.feed(snapshot("a", -MILLISECOND), MILLISECOND)
        self.feed(snapshot("a", -MILLISECOND), 2 * MILLISECOND)
        self.assertEqual(set(self.quotes(2 * MILLISECOND)), {"b", "c"})
        self.feed(snapshot("a", 3 * MILLISECOND), 3 * MILLISECOND)
        fresh = self.quotes(3 * MILLISECOND)["a"]
        self.assertNotEqual(fresh.book_generation, old.book_generation)
        self.assertEqual(fresh.connection, old.connection)

    def test_quarantined_deltas_advance_seed_floor_without_restoring_quote(self):
        self.feed(bbo("a", MILLISECOND), MILLISECOND)
        self.feed(delta(3 * MILLISECOND, change("a")), 3 * MILLISECOND)
        self.feed(snapshot("a", 2 * MILLISECOND), 4 * MILLISECOND)
        self.assertNotIn("a", self.quotes(4 * MILLISECOND))
        self.feed(snapshot("a", 5 * MILLISECOND), 5 * MILLISECOND)
        self.assertIn("a", self.quotes(5 * MILLISECOND))

    def test_crossed_or_one_sided_book_requires_a_new_generation(self):
        for fault in (snapshot("a", MILLISECOND, ask=".54"), snapshot("a", MILLISECOND, size="0")):
            with self.subTest(snapshot=fault):
                self.setUp()
                initial = self.quotes(0)
                self.feed(fault, MILLISECOND)
                self.assertNotIn("a", self.quotes(MILLISECOND))
                self.feed(snapshot("a", 2 * MILLISECOND), 2 * MILLISECOND)
                arrival = self.quotes(2 * MILLISECOND)
                self.assertEqual(arrival["a"].ask_size, 100)
                self.assertNotEqual(arrival["a"].book_generation, initial["a"].book_generation)
                self.assertEqual(arrival["b"].book_generation, initial["b"].book_generation)

    def test_initial_and_recovered_stale_quotes_are_not_returned(self):
        self.assertEqual(self.quotes(QUOTE_AGE_S * SECOND_NS + 1), {})
        now = (QUOTE_AGE_S + 1) * SECOND_NS
        self.feed(bbo("a", MILLISECOND), MILLISECOND)
        self.feed(snapshot("a", MILLISECOND), now)
        self.assertNotIn("a", self.quotes(now))
        self.feed(snapshot("a", now + MILLISECOND), now + MILLISECOND)
        self.assertEqual(set(self.quotes(now + MILLISECOND)), {"a"})

    def test_bad_timestamp_with_known_assets_leaves_unrelated_books_alive(self):
        at = MILLISECOND
        row = delta(at, change("a"), change("b")) | {"timestamp": None}
        self.feed(row, at)
        self.assertEqual(set(self.quotes(at)), {"c"})

    def test_unattributable_update_poisons_entire_connection(self):
        at = MILLISECOND
        unowned = {"price": ".6", "size": "110", "side": "SELL"}
        with self.assertRaises(_BookDiscontinuity):
            self.feed(delta(at, change("b"), unowned), at)
        self.assertEqual(self.quotes(at), {})
        self.assertEqual(self.books.unattributed_failures, 1)
        with self.assertRaises(_BookDiscontinuity):
            self.feed(snapshot("b", 2 * at), 2 * at)

    def test_resolved_token_cannot_reopen_from_late_full_book(self):
        at = MILLISECOND
        self.feed({"event_type": "market_resolved", "assets_ids": ["a"]}, at)
        self.feed(snapshot("a", 2 * at), 2 * at)
        self.assertEqual(set(self.quotes(2 * at)), {"b", "c"})
        self.assertEqual(self.books._sync_tokens(TOKENS, MONO + 2 * at), TOKENS)


class FakeSocket:
    closed = False

    def __init__(self, clock, packets):
        self.clock = clock
        self.packets = iter(packets)
        self.sent = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        self.closed = True

    async def send_json(self, payload):
        self.sent.append(payload)

    async def send_str(self, payload):
        pass

    async def receive(self, *, timeout):
        offset, body = next(self.packets)
        self.clock[0] = offset
        if callable(body):
            body = body()
        if body is None:
            return SimpleNamespace(type=aiohttp.WSMsgType.CLOSED)
        return SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=body if isinstance(body, str) else json.dumps(body))


class WebSocketRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_targeted_reseed_keeps_other_quotes_and_reconnect_relinks_all(self):
        books = make_books()
        clock = [0]
        observed = {}

        def inspect(label, result):
            def consume():
                observed[label] = books.quotes(TOKENS, at_mono_ns=MONO + clock[0])
                return result
            return consume

        first = FakeSocket(clock, [(0, [snapshot(token) for token in sorted(TOKENS)]),
                                   (MILLISECOND, inspect("initial", bbo("a", MILLISECOND))),
                                   (SECOND_NS + MILLISECOND, "PONG"),
                                   (2 * SECOND_NS + MILLISECOND, inspect("gap", "PONG")),
                                   (2 * SECOND_NS + 2 * MILLISECOND, snapshot("a", 2 * SECOND_NS + 2 * MILLISECOND)),
                                   (2 * SECOND_NS + 3 * MILLISECOND, inspect("same_socket", None))])
        second = FakeSocket(clock, [(3 * SECOND_NS, [snapshot(token, 3 * SECOND_NS) for token in sorted(TOKENS)]),
                                    (3 * SECOND_NS + MILLISECOND, inspect("new_socket", None))])
        with (patch("market_books.time.monotonic_ns", side_effect=lambda: MONO + clock[0]),
              patch("market_books.time.time_ns", side_effect=lambda: UTC + clock[0])):
            for socket in (first, second):
                with self.assertRaises(ConnectionError):
                    await books._listen(SimpleNamespace(ws_connect=lambda *args, **kwargs: socket), lambda: TOKENS)
        self.assertEqual([packet.get("operation") for packet in first.sent], [None, "unsubscribe", "subscribe"])
        self.assertEqual([packet["assets_ids"] for packet in first.sent[1:]], [["a"], ["a"]])
        self.assertEqual(books.reseed_requests, 1)
        self.assertEqual(set(observed["gap"]), {"b", "c"})
        initial, within, after = (observed[name] for name in ("initial", "same_socket", "new_socket"))
        self.assertEqual(initial["a"].connection, within["a"].connection)
        self.assertNotEqual(initial["a"].book_generation, within["a"].book_generation)
        self.assertEqual(initial["b"].book_generation, within["b"].book_generation)
        self.assertNotEqual(within["b"].connection, after["b"].connection)
        self.assertEqual(books.quotes(TOKENS, at_mono_ns=MONO + clock[0]), {})


if __name__ == "__main__":
    unittest.main()
