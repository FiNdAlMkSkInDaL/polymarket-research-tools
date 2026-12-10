"""Reconstruct the historical NBA and NFL moneyline universe from Gamma."""

import argparse
import asyncio
import json
import sys
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import aiohttp

from paper_catalog import EVENT_FIELDS, GAME_SLUG, LEAGUES, _get, _token_ids


DATA_API = "https://data-api.polymarket.com/v2"
ESPN_SCORES = "https://site.api.espn.com/apis/site/v2/sports"
ESPN_LEAGUES = {"NBA": "basketball/nba", "NFL": "football/nfl"}


def _utc(value):
    if not value:
        return None
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError(f"Gamma timestamp lacks a time zone: {value}")
    return result.astimezone(timezone.utc)


def _iso(value):
    return value.isoformat().replace("+00:00", "Z") if value is not None else None


async def _walk(session, league, filters, start, end):
    params = [
        ("closed", "any"),
        ("version", "v1"),
        ("version", "v2"),
        ("market_projection", "full"),
        ("limit", "100"),
        *filters,
    ]
    results = {}
    pages = events_returned = 0
    missing_start = []
    cursor = None
    seen_cursors = set()
    while True:
        page_params = params + [("after_cursor", cursor)] if cursor else params
        page = await _get(session, "/events/keyset", params=page_params)
        pages += 1
        events_returned += len(page["events"])
        for event in page["events"]:
            slug = event.get("slug") or ""
            game_key = slug.removeprefix("polyv2-")
            matched = GAME_SLUG.fullmatch(game_key)
            if not matched or matched[1] != league:
                continue
            for market in event.get("markets", []):
                if market.get("slug") != slug or market.get("sportsMarketType") != "moneyline":
                    continue
                start_time = _utc(event.get("startTime") or market.get("gameStartTime"))
                if start_time is None:
                    missing_start.append(slug)
                    continue
                if not start <= start_time < end:
                    continue
                version = market.get("version") or (
                    "v2" if slug.startswith("polyv2-") else "v1"
                )
                condition = market.get("conditionId")
                tokens = _token_ids(market, version)
                if not isinstance(condition, str) or not condition or tokens is None:
                    raise ValueError(f"Missing condition or token IDs for {slug}")
                condition = condition.lower()
                row = {
                    "condition_id": condition,
                    "tokens": tokens,
                    "event_slug": slug,
                    "game_key": game_key,
                    "league": league.upper(),
                    "version": version,
                    "event": {field: event.get(field) for field in EVENT_FIELDS},
                    "market": market,
                    "start_utc": _iso(start_time),
                    "finish_utc": _iso(_utc(event.get("finishedTimestamp"))),
                }
                if condition in results and results[condition]["tokens"] != tokens:
                    raise ValueError(f"Conflicting assets for condition {condition}")
                results[condition] = row
        cursor = page.get("next_cursor")
        if not cursor:
            return results, {
                "pages": pages,
                "events": events_returned,
                "scoped_conditions": len(results),
                "missing_start": missing_start,
            }
        if cursor in seen_cursors:
            raise RuntimeError(f"Gamma returned a repeated cursor for {league}")
        seen_cursors.add(cursor)


async def _fetch_data(session, path, selector, keys):
    async with session.get(DATA_API + path, params={selector: ",".join(keys)}) as response:
        response.raise_for_status()
        payload = await response.json()
    return payload["data"]


def _payouts(resolution):
    vector = resolution.get("payouts")
    if (
        resolution.get("status") == "resolved"
        and isinstance(vector, list) and len(vector) == 2
        and all(type(value) is int and value >= 0 for value in vector)
        and sum(vector) > 0
    ):
        return [value / sum(vector) for value in vector]
    return None


def _token_payouts(tokens):
    if not all(
        token is not None and token.get("resolved") is True
        and type(token.get("final_price")) in (int, float)
        for token in tokens
    ):
        return None
    prices = [token["final_price"] for token in tokens]
    if sum(prices) == 1 and all(0 <= price <= 1 for price in prices):
        return prices
    raise ValueError(f"Incoherent terminal token prices: {tokens}")


def _team_key(names):
    return tuple(sorted("".join(letter for letter in name.casefold() if letter.isalnum())
                        for name in names))


async def _espn_game_clocks(session, markets):
    limit = asyncio.Semaphore(8)

    async def read(league, endpoint, parameters):
        url = f"{ESPN_SCORES}/{ESPN_LEAGUES[league]}/{endpoint}"
        async with limit, session.get(url, params=parameters) as response:
            response.raise_for_status()
            return await response.json()

    played = [row for row in markets if row["finish_utc"] is not None]
    score_dates = sorted({
        (row["league"], _utc(row["start_utc"]).date() - timedelta(days=offset))
        for row in played for offset in (0, 1)
    })
    scoreboards = await asyncio.gather(*(
        read(league, "scoreboard", {"dates": day.strftime("%Y%m%d"), "limit": "100"})
        for league, day in score_dates
    ))
    schedule = {}
    for (league, _), scoreboard in zip(score_dates, scoreboards):
        for event in scoreboard["events"]:
            competitors = event["competitions"][0]["competitors"]
            team_key = _team_key(person["team"]["shortDisplayName"] for person in competitors)
            key = league, _utc(event["date"]), team_key
            if key in schedule and schedule[key] != event["id"]:
                raise ValueError(f"ESPN lists multiple fixtures for {key}")
            schedule[key] = event["id"]

    async def clock(row):
        league = row["league"]
        team_key = _team_key(json.loads(row["market"]["outcomes"]))
        event_id = schedule.get((league, _utc(row["start_utc"]), team_key))
        if event_id is None:
            return None
        response = await read(league, "summary", {"event": event_id})
        if league == "NFL":
            plays = [
                play for drive in response.get("drives", {}).get("previous", [])
                for play in drive.get("plays", [])
            ]
        else:
            plays = response.get("plays", [])
        clocked = sorted(
            (_utc(play["wallclock"]), (play.get("text") or "").strip().casefold())
            for play in plays if play.get("wallclock")
        )
        explicit_end = [stamp for stamp, text in clocked if text in ("end game", "end of game")]
        return {
            "source": "ESPN play-by-play",
            "event_id": event_id,
            "first_play_utc": _iso(clocked[0][0]) if clocked else None,
            "last_play_utc": _iso(clocked[-1][0]) if clocked else None,
            "explicit_end_utc": _iso(explicit_end[-1]) if explicit_end else None,
        }

    clocks = await asyncio.gather(*(clock(row) for row in played))
    return {row["condition_id"]: value for row, value in zip(played, clocks)}


async def build_universe(start, end, include_play_clock=False):
    timeout = aiohttp.ClientTimeout(total=25)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        league_info = {
            row["sport"]: (row["primaryTagId"], row["series"])
            for row in await _get(session, "/sports") if row.get("sport") in LEAGUES
        }
        start_filters = [("start_time_min", _iso(start)), ("start_time_max", _iso(end))]
        end_filters = [
            ("end_date_min", _iso(start - timedelta(days=1))),
            ("end_date_max", _iso(end + timedelta(days=1))),
        ]
        jobs = {}
        for league in LEAGUES:
            tag, series = league_info[league]
            jobs[league, "tag/start_time"] = [("tag_id", tag), *start_filters]
            jobs[league, "series/start_time"] = [("series_id", series), *start_filters]
            jobs[league, "tag/end_date"] = [("tag_id", tag), *end_filters]
        scans = await asyncio.gather(*(
            _walk(session, league, filters, start, end)
            for (league, _), filters in jobs.items()
        ))

        universe = {}
        audit = {}
        for (league, method), (rows, stats) in zip(jobs, scans):
            audit[f"{league}/{method}"] = stats
            for condition, row in rows.items():
                existing = universe.get(condition)
                if existing is None:
                    row["discovery_methods"] = [method]
                    universe[condition] = row
                    continue
                if existing["tokens"] != row["tokens"] or existing["start_utc"] != row["start_utc"]:
                    raise ValueError(f"Gamma discovery paths disagree for {condition}")
                existing["discovery_methods"].append(method)
        conditions = list(universe)
        resolutions = await asyncio.gather(*(
            _fetch_data(session, "/resolutions", "condition", conditions[offset:offset + 20])
            for offset in range(0, len(conditions), 20)
        ))
        assets = [token for row in universe.values() for token in row["tokens"]]
        token_batches = await asyncio.gather(*(
            _fetch_data(session, "/tokens", "token_id", assets[offset:offset + 50])
            for offset in range(0, len(assets), 50)
        ))
        game_clocks = (
            await _espn_game_clocks(session, universe.values()) if include_play_clock else {}
        )
    reported = {
        record["condition_id"].lower(): record for batch in resolutions for record in batch
    }
    asset_metadata = {token["token_id"]: token for batch in token_batches for token in batch}
    markets = sorted(universe.values(), key=lambda row: (_utc(row["start_utc"]), row["event_slug"]))
    for row in markets:
        resolution = reported.get(row["condition_id"])
        tokens = [asset_metadata.get(token) for token in row["tokens"]]
        for index, metadata in enumerate(tokens):
            if metadata and (
                metadata["condition_id"].lower() != row["condition_id"]
                or metadata["clob_index"] != index
            ):
                raise ValueError(f"Gamma and Data API disagree on token identity for {row['event_slug']}")
        chain_vector = _payouts(resolution or {})
        token_vector = _token_payouts(tokens)
        if chain_vector and token_vector and chain_vector != token_vector:
            raise ValueError(f"Official payout sources disagree for {row['event_slug']}")
        row["resolution"] = resolution
        row["token_metadata"] = tokens
        row["payouts"] = chain_vector or token_vector
        row["payout_source"] = (
            "resolutions" if chain_vector else "tokens" if token_vector else None
        )
        if include_play_clock:
            row["game_clock"] = game_clocks.get(row["condition_id"])

    summary = {
        "start_utc_inclusive": _iso(start),
        "end_utc_exclusive": _iso(end),
        "conditions": len(markets),
        "normalized_game_keys": len({row["game_key"] for row in markets}),
        "conditions_by_league": Counter(row["league"] for row in markets),
        "conditions_by_month": Counter(row["start_utc"][:7] for row in markets),
        "conditions_by_version": Counter(row["version"] for row in markets),
        "with_gamma_finish": sum(row["finish_utc"] is not None for row in markets),
        "utc_dates_with_gamma_finish": len({
            row["start_utc"][:10] for row in markets if row["finish_utc"] is not None
        }),
        "missing_gamma_finish": [row["event_slug"] for row in markets if row["finish_utc"] is None],
        "with_official_payout_vector": sum(row["payouts"] is not None for row in markets),
        "payout_sources": Counter(row["payout_source"] or "missing" for row in markets),
        "with_two_verified_tokens": sum(all(row["token_metadata"]) for row in markets),
        "split_payouts": [row["event_slug"] for row in markets if row["payouts"] == [0.5, 0.5]],
        "not_found_by_all_three_queries": [
            row["event_slug"] for row in markets if len(row["discovery_methods"]) != 3
        ],
        "gamma": audit,
    }
    if include_play_clock:
        clocks = [clock for clock in game_clocks.values() if clock is not None]
        summary["with_espn_schedule_match"] = len(clocks)
        summary["with_espn_first_play"] = sum(bool(clock["first_play_utc"]) for clock in clocks)
        summary["with_espn_explicit_end"] = sum(bool(clock["explicit_end_utc"]) for clock in clocks)
    return markets, summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="Inclusive UTC date in YYYY-MM-DD format")
    parser.add_argument("--end", type=date.fromisoformat, required=True, help="Exclusive UTC date in YYYY-MM-DD format")
    parser.add_argument("--output", type=Path, help="Manifest destination, defaults to stdout")
    parser.add_argument("--include-play-clock", action="store_true",
                        help="Add retrospective ESPN play-by-play clocks")
    args = parser.parse_args()
    if args.end <= args.start:
        parser.error("--end must be after --start")
    markets, summary = asyncio.run(build_universe(
        datetime.combine(args.start, time.min, timezone.utc),
        datetime.combine(args.end, time.min, timezone.utc),
        args.include_play_clock,
    ))
    manifest = json.dumps(markets, ensure_ascii=False) + "\n"
    if args.output is None:
        sys.stdout.write(manifest)
    else:
        args.output.write_text(manifest, encoding="utf-8")
    print(json.dumps(summary, indent=2), file=sys.stderr)


if __name__ == "__main__":
    main()
