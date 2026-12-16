# Scorpion Scraper 2.0

Scorpion Scraper 2.0 is a Python-based web scraping tool designed to collect and process data related to players, matches, and tournaments for Table Hockey. The project scrapes data from relevant web sources and stores it in CSV and Parquet formats for further analysis.

## Features

- Scrapes player, match, and tournament data
- Stores data in CSV and Parquet formats
- Utilizes multithreading for efficient scraping
- Progress bars for long-running tasks

## Requirements

- Python 3.7+
- See `requirements.txt` for Python dependencies

## Installation

1. Clone this repository:
   ```bash
   git clone <repo-url>
   cd "Scorpion Scraper 2.0"
   ```
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

## Usage

Run the desired scraper script from the `scorpion_scraper` directory. For example:

```bash
python3 scorpion_scraper/scrape_matches.py
python scorpion_scraper/scrape_players.py
python scorpion_scraper/scrape_tournament_urls.py
```

Useful options:

```bash
python scorpion_scraper/scrape_tournament_urls.py --pages 10 --workers 8
python scorpion_scraper/scrape_matches.py --workers 12 --refresh-recent-days 30
python scorpion_scraper/scrape_matches.py --recheck-empty
python scorpion_scraper/scrape_matches.py --refresh-team-events   # re-scrape every team tournament
python scorpion_scraper/scrape_players.py --workers 5 --refresh-existing
python scorpion_scraper/scrape_player_ranking.py 655257          # one player's ranking history
python scorpion_scraper/scrape_player_ranking.py --output rankings.parquet  # every RankingID in players_data.csv
```

`scrape_player_ranking.scrape_player_ranking(url)` returns one player's ITHF
ranking history as `year`, `month`, `rank`, `points`;
`scrape_player_rankings(ids)` fetches many players in parallel and adds a
`RankingID` column.

Incremental match scraping re-scrapes tournaments from the last 14 days by
default, then replaces those old tournament rows. This catches late score
updates and tournaments that were scraped before all stages were complete.
Tournaments that were not finished when they were last scraped are also
re-scraped for 60 days (`--refresh-unfinished-days`). For any tournament that is
not marked `Finished`, the live tournament page is read instead of the cached
stage list, so stages added later (such as playoffs) and moved dates are picked
up, and the metadata and stage caches are updated.
Finished tournaments that have never produced player matches (mostly team
tournaments that only publish aggregate scores) are skipped after a week; pass
`--recheck-empty` to scrape them anyway.
For team tournaments every team match on every stage's "Schedule and
results" page is read, and its match page (`/eng/match/id/{id}/`) is fetched
for the protocol. Every team match is saved to `data/team_matches.parquet`,
including matches whose protocol is empty (the organiser only typed in the
team score) and matches not played yet. The games of the protocol, when there
are any, go to `scraped_matches.parquet` as before. Protocols whose games do
not add up to the team score (as wins, points or goals) are logged as
warnings. In incremental runs a team match already stored as Finished, with
an unchanged score on the stage page, is not fetched again.
Run `scrape_tournament_urls.py --full --refresh-existing` before a full match
scrape to refresh tournament metadata and stage caches used for faster scraping.

To execute the scrapers in the required order (tournaments → matches → players),
run the helper script:

```bash
python scorpion_scraper/nightly_scrape.py
```

This script can be scheduled to run automatically each night using `cron`:

```
0 2 * * * /usr/bin/python /path/to/Scorpion-Scraper-2.0/scorpion_scraper/nightly_scrape.py >> /path/to/nightly.log 2>&1
```

## Data Output

- `data/tournament_data.csv` keeps the compatibility tournament catalog with
  `ID`, `Name`, and `Type`.
- `data/tournament_metadata.csv` stores expanded tournament metadata as CSV.
- `data/tournament_stages.csv` stores tournament stage URLs and names so match
  scraping can skip tournament detail pages when the cache is populated.
- `data/scraped_matches.parquet` stores played matches. Existing columns are
  preserved; newer runs add nullable match IDs, walkover flags, tournament type,
  and team context columns.
  `StageName` (the stage's name on the tournament page, e.g. "Матч за золото")
  and `GroupName` (round robin group, e.g. "Группа 2"; empty for playoffs)
  tell bronze matches from finals and A from B playoffs.
- `data/team_matches.parquet` stores one row per team match of every team
  tournament: `TeamMatchID`, `TournamentID`, `TournamentName`, `StageID`,
  `StageName`, `StageSequence`, `StageType` (Round-Robin/Playoff),
  `GroupName`, `RoundNumber`, `PlayoffGameNumber`, `Team1`, `Team1ID`,
  `Team2`, `Team2ID`, `Score1`, `Score2` (team score from the match page
  header, null when not played), `Overtime`, `Walkover`, `Status`, `Date`,
  `GamesInProtocol` (0 for an empty protocol) and `CarriedTo` (later
  StageIDs, comma separated, that list the match again as a saved result).
- `data/tournament_final_standings.csv` stores the "Final standings" table of
  each tournament page: `TournamentID`, `Place`, `TeamID` (team events),
  `PlayerID` (individual events), `Name`, `Country`, `City` and `StageName`
  (the stage that decided the place).
- `data/players_data.csv` stores player profile data discovered from match rows.

## License

MIT License
