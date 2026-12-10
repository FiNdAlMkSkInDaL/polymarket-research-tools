"""Discover NBA and NFL markets through the public Gamma API."""

import asyncio
import json
import re
from datetime import datetime, timezone
from urllib.parse import quote

import aiohttp


GAMMA = "https://gamma-api.polymarket.com"
LEAGUES = ("nba", "nfl")
GAME_SLUG = re.compile(r"(nba|nfl)-[a-z0-9]+-[a-z0-9]+-\d{4}-\d{2}-\d{2}")
CONDITION_ID = re.compile(r"0x[0-9a-f]{64}", re.IGNORECASE)
CATALOG_ERRORS = (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, ValueError, KeyError)
EVENT_FIELDS = (
    "id",
    "slug",
    "gameId",
    "gameStatus",
    "startTime",
    "finishedTimestamp",
    "live",
    "ended",
    "closed",
    "seriesSlug",
)


def _utc_now():
    return datetime.now(timezone.utc).isoformat()


async def _get(session, path, params=None):
    async with session.get(GAMMA + path, params=params) as response:
        response.raise_for_status()
        return await response.json()


def _token_ids(market, version):
    asset_field = "positionIds" if version == "v2" else "clobTokenIds"
    assets = market.get(asset_field)
    if isinstance(assets, str):
        try:
            assets = json.loads(assets)
        except json.JSONDecodeError:
            return None
    if not isinstance(assets, list) or len(assets) != 2:
        return None
    tokens = [str(asset) for asset in assets]
    if not all(token.isascii() and token.isdecimal() and int(token) > 0 for token in tokens):
        return None
    return tokens if tokens[0] != tokens[1] else None


async def _iter_league_pages(session, league, tag, *, capture=False):
    params = [
        ("tag_id", str(tag)),
        ("closed", "false"),
        ("version", "v1"),
        ("version", "v2"),
        ("include_markets", "true"),
        ("market_projection", "full"),
        ("limit", "100"),
    ]
    previous_cursors = set()
    cursor = None
    page_number = 0
    while True:
        page_params = params + [("after_cursor", cursor)] if cursor else params
        requested_at = _utc_now()
        page = await _get(session, "/events/keyset", params=page_params)
        received_at = _utc_now()
        if capture and not isinstance(page, dict):
            raise ValueError(f"Malformed Gamma event page for {league}")
        events = page["events"]
        if capture and not isinstance(events, list):
            raise ValueError(f"Malformed Gamma event page for {league}")
        matches = []
        closed = set()
        malformed_markets = 0
        for event in events:
            if capture and (not isinstance(event, dict) or not isinstance(event.get("slug"), str)):
                malformed_markets += 1
                continue
            slug = event.get("slug") or ""
            game_key = slug.removeprefix("polyv2-")
            match = GAME_SLUG.fullmatch(game_key)
            if not match or match[1] != league or (not capture and event.get("closed") is True):
                continue
            listings = event.get("markets", [])
            if capture and not isinstance(listings, list):
                malformed_markets += 1
                continue
            canonical = False
            for market in listings:
                if capture and not isinstance(market, dict):
                    malformed_markets += 1
                    continue
                if market.get("slug") != slug:
                    continue
                canonical = True
                condition = market.get("conditionId")
                if capture:
                    if (market.get("sportsMarketType") != "moneyline"
                            or not isinstance(condition, str) or not CONDITION_ID.fullmatch(condition)
                            or type(market.get("closed")) is not bool):
                        malformed_markets += 1
                        continue
                    if event.get("closed") is True or market["closed"]:
                        closed.add(condition.lower())
                        continue
                elif market.get("sportsMarketType") != "moneyline" or market.get("closed") is not False:
                    continue
                version = market.get("version") or (
                    "v2" if slug.startswith("polyv2-") else "v1"
                )
                tokens = _token_ids(market, version)
                if (not isinstance(condition, str) or not condition or tokens is None
                        or (capture and version not in ("v1", "v2"))):
                    malformed_markets += 1
                    continue
                matches.append({
                    "condition_id": condition.lower(),
                    "tokens": tokens,
                    "event_slug": slug,
                    "game_key": game_key,
                    "league": league.upper(),
                    "event": {field: event.get(field) for field in EVENT_FIELDS},
                    "market": market,
                })
            if capture and not canonical:
                malformed_markets += 1
        cursor = page.get("next_cursor")
        page_number += 1
        yield matches, closed, {
            "source": "gamma_events_keyset",
            "league": league.upper(),
            "tag_id": tag,
            "page": page_number,
            "requested_at": requested_at,
            "received_at": received_at,
            "events_returned": len(events),
            "matching_markets": len(matches),
            "malformed_market_metadata": malformed_markets,
            "has_next_page": bool(cursor),
        }
        if capture and cursor is not None and (not isinstance(cursor, str) or not cursor):
            raise ValueError(f"Malformed Gamma cursor for {league}")
        if not cursor:
            return
        if cursor in previous_cursors:
            raise RuntimeError(f"Gamma returned a repeated cursor for {league}")
        previous_cursors.add(cursor)


async def _league_pages(session, league, tag):
    matches, observations = [], []
    async for markets, _, page in _iter_league_pages(session, league, tag):
        matches.extend(markets)
        observations.append(page)
    return matches, observations


async def discover_capture_league(session, league):
    """Retain verified rows from completed pages, even if a later page fails."""
    matches, closed, observations, conflicts = {}, set(), [], set()
    error = None
    try:
        started = _utc_now()
        sports = await _get(session, "/sports")
        if not isinstance(sports, list):
            raise ValueError("Malformed Gamma sports metadata")
        tag = next((row.get("primaryTagId") for row in sports if isinstance(row, dict)
                    and row.get("sport") == league), None)
        if not tag:
            raise ValueError(f"Gamma sports metadata is missing the {league} tag")
        observations.append({
            "source": "gamma_sports", "requested_at": started, "received_at": _utc_now(),
            "sports_returned": len(sports), "league_tags": {league: tag},
        })
        async for markets, closed_on_page, page in _iter_league_pages(session, league, tag, capture=True):
            observations.append(page)
            closed.update(closed_on_page)
            for market in markets:
                condition = market["condition_id"]
                previous = matches.get(condition)
                if previous and any(market[key] != previous[key] for key in ("tokens", "event_slug")):
                    conflicts.add(condition)
                matches[condition] = market
    except CATALOG_ERRORS as exc:
        error = repr(exc)
    conflicts.update(matches.keys() & closed)
    for condition in conflicts:
        matches.pop(condition, None)
        closed.discard(condition)
    if error is None and (conflicts or any(page.get("malformed_market_metadata") for page in observations)):
        error = "Malformed or conflicting Gamma market metadata"
    return matches, closed, observations, error


async def discover(session, leagues=LEAGUES):
    """Return all listed open main moneylines and a log of discovery pages."""
    requested_at = _utc_now()
    sports = await _get(session, "/sports")
    received_at = _utc_now()
    tags = {
        row["sport"]: row["primaryTagId"]
        for row in sports
        if row.get("sport") in leagues and row.get("primaryTagId") is not None
    }
    if any(league not in tags for league in leagues):
        raise RuntimeError("Gamma sports metadata is missing an NBA or NFL tag")
    observations = [{
        "source": "gamma_sports",
        "requested_at": requested_at,
        "received_at": received_at,
        "sports_returned": len(sports),
        "league_tags": tags,
    }]
    found = {}
    result = await asyncio.gather(*(
        _league_pages(session, league, tags[league]) for league in leagues
    ))
    duplicates = 0
    for markets, page_observations in result:
        observations.extend(page_observations)
        for market in markets:
            condition = market["condition_id"]
            if condition in found:
                if market["tokens"] != found[condition]["tokens"]:
                    raise RuntimeError(f"Conflicting Gamma assets for condition {condition}")
                duplicates += 1
            else:
                found[condition] = market
    observations.append({
        "source": "gamma_catalog",
        "received_at": _utc_now(),
        "unique_markets": len(found),
        "duplicate_markets": duplicates,
    })
    return list(found.values()), observations


async def fetch_event(session, slug):
    """Fetch the full Gamma event, including ended events."""
    return await _get(session, "/events/slug/" + quote(slug, safe=""))
