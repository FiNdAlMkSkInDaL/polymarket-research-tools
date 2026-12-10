# Polymarket research tools

Python tools for collecting public market data, reconstructing order books and checking the quality of a recording. The command-line tools write to a local directory or to standard output.

## Setup

Use Python 3.11 or later. From the repository directory, run the following commands to install dependencies and run the offline tests.

```shell
python -m pip install -r requirements.txt
python -m unittest discover
```

## Record and inspect order books

Create a short text file named `capture-note.txt` describing the recording. The collector stores its SHA-256 digest so that a resumed capture can verify it is using the same protocol. A new output directory starts a new recording.

```shell
python paper_capture.py --protocol capture-note.txt --output captures --duration-seconds 60 --cap-gib 1 --reserve-gib 1
python inspect_paper_capture.py "captures/*/*.jsonl.zst"
```

The first command records NBA and NFL market listings, order books and sports updates for one minute. The inspector reads completed chunks in capture order and reports missing sequence numbers, malformed records and snapshot coverage. It also accepts gzip-compressed chunks.

## Other tools

| Entry point | Use |
| --- | --- |
| `paper_historical_universe.py` | Build a historical NBA/NFL market catalog between an inclusive UTC start date and an exclusive end date. Check token identities and settlement data, and optionally match game clocks. |
| `market_books.py` and `isolated_market_books.py` | Import the asynchronous order book clients to reconstruct snapshots and updates. The isolated client can recover one asset independently. Callers supply quote freshness settings. |
| `paper_sports_status_observer.py` | Record NBA/NFL scoreboards from ESPN. Pass a JSON config with integer fields `schedule_refresh_seconds`, `active_scoreboard_interval_seconds`, `pre_game_seconds`, `max_game_seconds` and `duration_seconds`. |
| `paper_dota2_sports_observer.py` | Record Dota 2 events from the Polymarket sports feed. Pass a JSON file containing a Unix timestamp in seconds as `stop_epoch` using the `--trial` option. |
| `perps_history.py` | Fetch bars, mark prices or funding for a supplied Polymarket perpetual instrument and time interval. |
| `pmdata_public.py` | Inspect PMData's public sample order book or check its catalog for a market slug and date. |

Run a command-line tool with `--help` for its arguments. New files are ignored by default so downloaded data and local settings stay out of Git.
