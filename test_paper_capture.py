import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from paper_capture import Inventory, refresh_catalog
from paper_catalog import discover, discover_capture_league


def gamma_event(league, number, **market_changes):
    slug = f"{league}-away{number}-home-2000-01-01"
    market = {
        "slug": slug, "sportsMarketType": "moneyline", "version": "v1", "closed": False,
        "conditionId": f"0x{number:064x}", "clobTokenIds": [str(number * 2), str(number * 2 + 1)],
        **market_changes,
    }
    return {"slug": slug, "closed": False, "markets": [market]}


def discovery(*events, error=None):
    markets = {}
    for event in events:
        raw = event["markets"][0]
        condition, slug = raw["conditionId"], event["slug"]
        markets[condition] = {
            "condition_id": condition, "event_slug": slug, "game_key": slug, "event": event,
            "league": slug.split("-", 1)[0].upper(), "tokens": raw["clobTokenIds"], "market": raw,
        }
    return markets, set(), [], error


class DiscoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_clean_capture_discovery_matches_standard_catalog(self):
        events = [gamma_event("nba", 1), gamma_event("nba", 2)]
        sports = [{"sport": "nba", "primaryTagId": 745}]
        responses = [sports, {"events": events}]
        with patch("paper_catalog._get", new=AsyncMock(side_effect=responses)):
            standard_rows, _ = await discover(None, leagues=("nba",))
        with patch("paper_catalog._get", new=AsyncMock(side_effect=responses)):
            capture_rows, _, _, error = await discover_capture_league(None, "nba")
        self.assertEqual(list(capture_rows.values()), standard_rows)
        self.assertIsNone(error)

    async def test_partial_capture_retains_clean_rows_before_failed_page(self):
        good = gamma_event("nba", 1)
        sports = [{"sport": "nba", "primaryTagId": 745}]
        responses = [sports, {"events": [good], "next_cursor": "next"}, asyncio.TimeoutError()]
        with patch("paper_catalog._get", new=AsyncMock(side_effect=responses)):
            markets, _, observations, error = await discover_capture_league(None, "nba")
        self.assertEqual(list(markets), [good["markets"][0]["conditionId"]])
        self.assertEqual(observations[-1]["page"], 1)
        self.assertIsNotNone(error)

    async def test_malformed_and_conflicting_rows_cannot_displace_good_rows(self):
        event = gamma_event("nba", 1)
        malformed = gamma_event("nba", 2, clobTokenIds=[])
        duplicate = gamma_event("nba", 1, clobTokenIds=["555", "556"])
        good = gamma_event("nba", 3)
        sports = [{"sport": "nba", "primaryTagId": 745}]
        responses = [sports, {"events": [event, malformed, duplicate, good]}]
        with patch("paper_catalog._get", new=AsyncMock(side_effect=responses)):
            markets, _, observations, error = await discover_capture_league(None, "nba")
        self.assertEqual(list(markets), [good["markets"][0]["conditionId"]])
        self.assertEqual(observations[-1]["malformed_market_metadata"], 1)
        self.assertIsNotNone(error)


class InventoryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "inventory.json"
        self.inventory = Inventory(self.path)
        self.records = []

    def emit(self, kind, **fields):
        self.records.append((kind, fields))

    async def refresh(self, league, result):
        with patch("paper_capture.discover_capture_league", new=AsyncMock(return_value=result)):
            await refresh_catalog(None, league, self.inventory, self.emit)

    async def test_failed_league_keeps_listings_while_other_league_adds_games(self):
        nba = gamma_event("nba", 1)
        nfl = gamma_event("nfl", 2)
        await self.refresh("nba", discovery(nba))
        await self.refresh("nfl", discovery(nfl))
        previous_nfl_status = self.inventory.catalog_status(0)["nfl"]
        extra = gamma_event("nba", 3)
        nfl_started = asyncio.Event()
        release_nfl = asyncio.Event()

        async def pull(session, league):
            if league == "nfl":
                nfl_started.set()
                await release_nfl.wait()
                return discovery(error="timeout")
            return discovery(nba, extra)

        with patch("paper_capture.discover_capture_league", new=pull):
            nfl_refresh = asyncio.create_task(refresh_catalog(None, "nfl", self.inventory, self.emit))
            await nfl_started.wait()
            await refresh_catalog(None, "nba", self.inventory, self.emit)
            release_nfl.set()
            await nfl_refresh
        status = self.inventory.catalog_status(0)
        self.assertTrue(status["nba"]["confirmed"])
        self.assertEqual(status["nba"]["listed_conditions"], 2)
        self.assertFalse(status["nfl"]["confirmed"])
        self.assertEqual(status["nfl"]["last_valid_refresh_utc"], previous_nfl_status["last_valid_refresh_utc"])
        self.assertEqual(status["nfl"]["retained_conditions"], 1)
        self.assertEqual(len(Inventory(self.path).assets()), 6)

    async def test_empty_partial_and_malformed_updates_do_not_retire_old_games(self):
        old = gamma_event("nba", 1)
        extra = gamma_event("nba", 2)
        await self.refresh("nba", discovery(old))
        with patch("paper_capture.fetch_event", new=AsyncMock(return_value=old)):
            await self.refresh("nba", discovery())
        self.assertEqual(len(self.inventory.listed_for("nba")), 1)
        self.assertFalse(self.inventory.catalog_status(0)["nba"]["confirmed"])
        await self.refresh("nba", discovery(extra, error="malformed page"))
        self.assertEqual(len(self.inventory.listed_for("nba")), 2)
        with patch("paper_capture.fetch_event", new=AsyncMock(return_value=old)):
            await self.refresh("nba", discovery(extra))
        self.assertEqual(len(self.inventory.listed_for("nba")), 2)
        status = self.inventory.catalog_status(0)["nba"]
        self.assertFalse(status["confirmed"])
        self.assertEqual(status["observed_conditions"], 1)
        self.assertEqual(status["retained_conditions"], 1)

    async def test_exact_closed_market_retires_with_subscription_tail(self):
        old, keep = gamma_event("nba", 1), gamma_event("nba", 2)
        await self.refresh("nba", discovery(old, keep))
        with patch("paper_capture.fetch_event", new=AsyncMock(return_value=gamma_event("nba", 1, closed=True))):
            await self.refresh("nba", discovery(keep))
        self.assertEqual(len(self.inventory.listed_for("nba")), 1)
        self.assertTrue(self.inventory.catalog_status(0)["nba"]["confirmed"])
        self.assertEqual(len(self.inventory.assets()), 4)
        with patch("paper_capture.time.time", return_value=10**12):
            self.assertEqual(len(self.inventory.assets()), 2)

    async def test_empty_league_can_retire_old_market_with_independent_closure(self):
        old = gamma_event("nfl", 1)
        await self.refresh("nfl", discovery(old))
        with patch("paper_capture.fetch_event", new=AsyncMock(return_value={**old, "closed": True})):
            await self.refresh("nfl", discovery())
        self.assertEqual(len(self.inventory.listed_for("nfl")), 0)
        self.assertTrue(self.inventory.catalog_status(0)["nfl"]["confirmed"])


if __name__ == "__main__":
    unittest.main()
