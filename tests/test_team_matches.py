"""Team match, final standings and partly filled protocol tests.

The fixtures in tests/fixtures are real SportScorpion pages (trimmed to the
page body), saved on 2026-12-16:
- tournament_8484 and stage_24588/24589/24590: a small, complete team event
  (round robin, bronze match, gold match).
- match_2142207: a team match with a full protocol (9 games).
- match_2037558_empty: a finished team match with an empty protocol.
- match_15222_partial: a protocol with 4 games whose player cells are both
  marked "ma_name2", and a team score (5 : 11) that is the goal sum reversed.
- stage_122 / stage_123: XIV Командный Чемпионат СПб, where stage 123 lists
  matches from stage 122 under "Saved results".
- tournament_8045: an individual event's final standings.
"""
import logging
import re
import unittest
from pathlib import Path

import pandas as pd
from bs4 import BeautifulSoup

from scorpion_scraper import scrape_matches, tournament_metadata

FIXTURES = Path(__file__).resolve().parent / "fixtures"


def fixture(name):
    return (FIXTURES / name).read_text(encoding="utf-8")


def page(name):
    return scrape_matches.parse_html(fixture(name))


def soup(name):
    return BeautifulSoup(fixture(name), "lxml")


class FakeSite:
    """Serves fixture pages by URL in place of the network."""

    def __init__(self, pages, default_match=None):
        self.pages = pages
        self.default_match = default_match
        self.requested = []

    def lookup(self, url):
        self.requested.append(url)
        for pattern, name in self.pages.items():
            if re.search(pattern, url):
                return fixture(name)
        if self.default_match and "/match/id/" in url:
            return fixture(self.default_match)
        raise AssertionError(f"unexpected request {url}")

    def __enter__(self):
        self.original_page = scrape_matches.fetch_page
        self.original_soup = scrape_matches.fetch_soup
        scrape_matches.fetch_page = lambda session, url: scrape_matches.parse_html(self.lookup(url))
        scrape_matches.fetch_soup = lambda session, url: BeautifulSoup(self.lookup(url), "lxml")
        return self

    def __exit__(self, *exc):
        scrape_matches.fetch_page = self.original_page
        scrape_matches.fetch_soup = self.original_soup


def scrape(tournament_ids, site, **kwargs):
    team_rows = []
    standings = {}
    with site:
        df = scrape_matches.get_tournament_matches(
            [f"{scrape_matches.BASE_URL}/eng/tournament/id/{tid}/" for tid in tournament_ids],
            existing_stage_ids=set(),
            max_workers=2,
            team_match_rows=team_rows,
            standings_out=standings,
            **kwargs,
        )
    return df, scrape_matches.build_team_matches_frame(team_rows), standings


class TeamStagePageTests(unittest.TestCase):
    def test_round_robin_stage_lists_every_team_match(self):
        contexts, carried = scrape_matches.collect_team_stage_matches(page("stage_24588.html"), "url")

        self.assertEqual(carried, [])
        self.assertEqual(len(contexts), 15)
        first = contexts[0]
        self.assertEqual(first["TeamMatchID"], "2142207")
        self.assertEqual((first["Team1ID"], first["Team2ID"]), ("856", "1291"))
        self.assertEqual((first["Score1"], first["Score2"]), (3, 3))
        self.assertEqual(first["Status"], "Finished")
        self.assertEqual(first["GroupName"], "Круг Команд")
        self.assertEqual(first["RoundNumber"], 1.0)
        self.assertEqual({c["RoundNumber"] for c in contexts}, {1.0, 2.0, 3.0, 4.0, 5.0})

    def test_bronze_and_gold_playoff_stages(self):
        bronze, _ = scrape_matches.collect_team_stage_matches(page("stage_24589.html"), "url")
        gold, _ = scrape_matches.collect_team_stage_matches(page("stage_24590.html"), "url")

        self.assertEqual(len(bronze), 1)
        self.assertEqual(len(gold), 1)
        self.assertEqual(gold[0]["TeamMatchID"], "2142491")
        self.assertEqual(gold[0]["Stage"], "Playoff")
        self.assertEqual((gold[0]["Team1ID"], gold[0]["Team2ID"]), ("1133", "856"))
        self.assertEqual((gold[0]["Score1"], gold[0]["Score2"]), (7, 4))
        self.assertIsNone(gold[0]["GroupName"])

    def test_byes_and_unplayed_matches(self):
        html = """
        <table class="grTable">
          <tr><th>Table</th><th colspan="6">2 Tour - <a href="/x/">Группа 1</a></th></tr>
          <tr id="match10"><td class="ma_name1"><a href="/eng/team/id/1/">A</a></td>
            <td class="ma_name_sep">-</td><td class="ma_name2"><a href="/eng/team/id/2/">B</a></td>
            <td class="ma_result_a" nowrap title="Not started"></td></tr>
          <tr id="match11"><td class="ma_name1"><a href="/eng/team/id/3/">C</a></td>
            <td class="ma_name_sep">-</td><td class="ma_name2">Rest</td>
            <td class="ma_result_a" nowrap></td></tr>
        </table>
        <div class="subheader">Final</div>
        """
        contexts, _ = scrape_matches.collect_team_stage_matches(scrape_matches.parse_html(html), "url")

        self.assertEqual(len(contexts), 1)
        self.assertEqual(contexts[0]["TeamMatchID"], "10")
        self.assertIsNone(contexts[0]["Score1"])
        self.assertEqual(contexts[0]["Status"], "Not started")
        self.assertEqual(contexts[0]["GroupName"], "Группа 1")
        # Only played matches are expanded into games.
        self.assertEqual(scrape_matches.collect_team_match_contexts(scrape_matches.parse_html(html), "url"), [])

    def test_playoff_series_skips_cells_after_the_series_is_decided(self):
        html = """
        <div class="subheader">Semi-final</div>
        <div class="gr_match"><table class="grTable"><tr class="series-container">
          <td class="ma_name1"><a href="/eng/team/id/1/">A</a></td><td class="ma_name_sep">-</td>
          <td class="ma_name2"><a href="/eng/team/id/2/">B</a></td>
          <td class="ma_result_xb" data-match-id="21" title="Finished">2<span>:</span>1</td>
          <td class="ma_result_xb" data-match-id="22" title="Finished">3<span>:</span>0</td>
          <td class="ma_result_x0" data-match-id="23"></td>
          <td class="ma_result_xb"><b>2<span>:</span>0</b></td>
        </tr><tr class="series-container">
          <td class="ma_name1"><a href="/eng/team/id/5/">E</a></td><td class="ma_name_sep">-</td>
          <td class="ma_name2"><a href="/eng/team/id/6/">F</a></td>
          <td class="ma_result_xb" data-match-id="41" title="Finished">1<span>:</span>0</td>
          <td class="ma_result_xb" data-match-id="42" title="Finished">0<span>:</span>1</td>
          <td class="ma_result_x0" data-match-id="43"></td>
          <td class="ma_result_xb"><b>1<span>:</span>1</b></td>
        </tr><tr class="series-container">
          <td class="ma_name1"><a href="/eng/team/id/3/">C</a></td><td class="ma_name_sep">-</td>
          <td class="ma_name2"><a href="/eng/team/id/4/">D</a></td>
          <td class="ma_result_x0" data-match-id="31"></td>
          <td class="ma_result_x0" data-match-id="32"></td>
          <td class="ma_result_x0" data-match-id="33"></td>
          <td class="ma_result_xb"></td>
        </tr></table></div>
        """
        contexts, _ = scrape_matches.collect_team_stage_matches(scrape_matches.parse_html(html), "url")

        self.assertEqual([(c["TeamMatchID"], c["Status"]) for c in contexts], [
            ("21", "Finished"), ("22", "Finished"),  # decided 2:0 in a best of 3
            ("41", "Finished"), ("42", "Finished"), ("43", "Not started"),  # 1:1, deciding game to come
            ("31", "Not started"),  # nothing played yet
        ])
        # In a finished tournament the unplayed games after a played one were never needed.
        finished, _ = scrape_matches.collect_team_stage_matches(scrape_matches.parse_html(html), "url", True)
        self.assertNotIn("43", [c["TeamMatchID"] for c in finished])


class TeamMatchDetailTests(unittest.TestCase):
    def test_empty_protocol_keeps_the_team_score(self):
        context = {"TeamMatchID": "2037558", "Stage": "Round-Robin", "GroupName": "Группа А"}
        detail = scrape_matches.parse_team_match_detail(page("match_2037558_empty.html"), context)

        self.assertEqual((detail["Score1"], detail["Score2"]), (8, 0))
        self.assertEqual(detail["Status"], "Finished")
        self.assertEqual(detail["GroupName"], "Группа А")
        self.assertEqual(detail["Games"], [])
        row = scrape_matches.build_team_match_context(context, detail)
        self.assertEqual(row["GamesInProtocol"], 0)
        self.assertEqual((row["Score1"], row["Score2"]), (8, 0))

    def test_full_protocol_adds_up(self):
        context = {"TeamMatchID": "2142207", "Stage": "Round-Robin"}
        detail = scrape_matches.parse_team_match_detail(page("match_2142207.html"), context)

        self.assertEqual(len(detail["Games"]), 9)
        self.assertEqual(detail["Games"][0]["TeamMatchID"], "2142207")
        self.assertEqual(detail["Games"][8]["TeamGameNumber"], 9)
        row = scrape_matches.build_team_match_context(context, detail)
        self.assertTrue(row["ProtocolAddsUp"])  # 3 : 3 in wins

    def test_partly_filled_protocol_is_scraped_and_logged(self):
        # Both player cells are "ma_name2"; the games used to be dropped.
        context = {"TeamMatchID": "15222", "Stage": "Round-Robin", "Team1ID": "5", "Team2ID": "9"}
        detail = scrape_matches.parse_team_match_detail(page("match_15222_partial.html"), context)

        self.assertEqual([g["MatchID"] for g in detail["Games"]], ["15223", "15224", "15225", "15226"])
        self.assertEqual((detail["Games"][0]["Player1ID"], detail["Games"][0]["Player2ID"]), ("216", "229"))
        self.assertEqual((detail["Score1"], detail["Score2"]), (5, 11))
        with self.assertLogs(level=logging.WARNING) as logs:
            row = scrape_matches.build_team_match_context(dict(context, Score1=5, Score2=11), detail)
        self.assertEqual(row["GamesInProtocol"], 4)
        self.assertEqual((row["Score1"], row["Score2"]), (5, 11))
        self.assertFalse(row["ProtocolAddsUp"])
        self.assertIn("15222", logs.output[0])

    def test_header_score_wins_over_stage_page(self):
        context = {"TeamMatchID": "1", "Score1": None, "Score2": None, "Status": "Not started"}
        detail = {"Score1": 8, "Score2": 1, "Status": "Finished", "Games": []}
        row = scrape_matches.build_team_match_context(context, detail)
        self.assertEqual((row["Score1"], row["Score2"], row["Status"]), (8, 1, "Finished"))


class TeamTournamentScrapeTests(unittest.TestCase):
    def test_event_with_empty_protocols(self):
        # 2142207 has its 9 games; every other match page is an empty protocol.
        site = FakeSite({
            r"/tournament/id/8484/": "tournament_8484.html",
            r"/stage/24588/matches/": "stage_24588.html",
            r"/stage/24589/matches/": "stage_24589.html",
            r"/stage/24590/matches/": "stage_24590.html",
            r"/match/id/2142207/": "match_2142207.html",
        }, default_match="match_2037558_empty.html")
        df, teams, standings = scrape(["8484"], site)

        self.assertEqual(len(teams), 17)
        self.assertEqual(teams["TeamMatchID"].is_unique, True)
        self.assertEqual(teams.groupby("StageName").size().to_dict(),
                         {"Большой Круг": 15, "Матч за бронзу": 1, "Матч за золото": 1})
        self.assertEqual(set(teams["StageType"]), {"Round-Robin", "Playoff"})
        self.assertEqual(int((teams["GamesInProtocol"] == 0).sum()), 16)
        gold = teams[teams["StageName"] == "Матч за золото"].iloc[0]
        # The match page header (here the empty fixture, 8 : 0) wins over the stage page score.
        self.assertEqual((gold["Team1ID"], gold["Team2ID"], gold["Score1"], gold["Score2"]), (1133, 856, 8, 0))
        self.assertEqual(gold["Date"], "2026-12-06")
        # Only the match with a protocol produces games.
        self.assertEqual(len(df), 9)
        self.assertEqual(set(df["TeamMatchID"]), {2142207})
        self.assertEqual(set(df["StageName"]), {"Большой Круг"})
        self.assertEqual(set(df["GroupName"]), {"Круг Команд"})
        self.assertEqual([row["TeamID"] for row in standings["8484"]][:2], ["1133", "856"])

    def test_carried_over_match_is_kept_once_with_carried_to(self):
        tournament = """
        <h1 id="header">XIV</h1>
        <table class="iTable"><tr><th>Tournament type</th><td>Team</td></tr>
          <tr><th>Status</th><td>Finished</td></tr>
          <tr><th>Date of the tournament</th><td>25.09.2010</td></tr></table>
        <table class="stages-table">
          <tr><td class="stage-gr">1</td><td>Групповой</td><td>Finished</td>
            <td><a href="/eng/tournament/stage/122/matches/">Schedule and results</a></td></tr>
          <tr><td class="stage-gr">2</td><td>Лиги</td><td>Finished</td>
            <td><a href="/eng/tournament/stage/123/matches/">Schedule and results</a></td></tr>
        </table>
        """
        site = FakeSite({
            r"/stage/122/matches/": "stage_122.html",
            r"/stage/123/matches/": "stage_123.html",
        }, default_match="match_2037558_empty.html")
        original = scrape_matches.fetch_soup
        with site:
            scrape_matches.fetch_soup = lambda session, url: BeautifulSoup(tournament, "lxml")
            try:
                team_rows = []
                scrape_matches.get_tournament_matches(
                    [f"{scrape_matches.BASE_URL}/eng/tournament/id/48/"], set(), max_workers=2,
                    team_match_rows=team_rows,
                )
            finally:
                scrape_matches.fetch_soup = original
        teams = scrape_matches.build_team_matches_frame(team_rows)

        self.assertTrue(teams["TeamMatchID"].is_unique)
        carried = teams[teams["TeamMatchID"] == 14644].iloc[0]
        # Played in the group stage, listed again as a saved result in stage 123.
        self.assertEqual((carried["StageID"], carried["StageName"], carried["CarriedTo"]), (122, "Групповой", "123"))
        self.assertEqual(carried["GroupName"], "Группа 1")
        own = teams[teams["StageID"] == 123]
        self.assertTrue(own["CarriedTo"].isna().all())
        self.assertEqual(set(own["GroupName"]), {"Высшая Лига", "Первая Лига"})
        self.assertGreater(int(teams["CarriedTo"].notna().sum()), 0)

    def test_finished_known_match_is_not_fetched_again(self):
        site = FakeSite({
            r"/tournament/id/8484/": "tournament_8484.html",
            r"/stage/24588/matches/": "stage_24588.html",
            r"/stage/24589/matches/": "stage_24589.html",
            r"/stage/24590/matches/": "stage_24590.html",
        }, default_match="match_2037558_empty.html")
        known_row = {"TeamMatchID": 2142207, "Status": "Finished", "Score1": 3, "Score2": 3,
                     "GamesInProtocol": 9, "StageName": "Большой Круг"}
        known_game = {"MatchID": 1, "TeamMatchID": 2142207, "TournamentID": 8484, "StageName": None}
        df, teams, _ = scrape(["8484"], site, known_team_matches={2142207: (known_row, [known_game])})

        self.assertFalse(any("/match/id/2142207/" in url for url in site.requested))
        self.assertEqual(int(teams.loc[teams["TeamMatchID"] == 2142207, "GamesInProtocol"].iloc[0]), 9)
        self.assertEqual(list(df["MatchID"]), [1])
        # Stored games get the current tournament and stage context.
        self.assertEqual(df["Date"].iloc[0], "2026-12-06")
        self.assertEqual(df["StageName"].iloc[0], "Большой Круг")
        self.assertEqual(df["Team1ID"].iloc[0], 856)

    def test_match_with_unread_protocol_is_fetched_again(self):
        known = {"Status": "Finished", "Score1": 3, "Score2": 3, "GamesInProtocol": None}
        context = {"Status": "Finished", "Score1": 3, "Score2": 3}
        self.assertFalse(scrape_matches.can_reuse_team_match(context, known))
        self.assertTrue(scrape_matches.can_reuse_team_match(context, dict(known, GamesInProtocol=0)))

    def test_stored_games_are_kept_when_a_match_page_fails(self):
        site = FakeSite({
            r"/tournament/id/8484/": "tournament_8484.html",
            r"/stage/24588/matches/": "stage_24588.html",
            r"/stage/24589/matches/": "stage_24589.html",
            r"/stage/24590/matches/": "stage_24590.html",
        }, default_match="match_2037558_empty.html")
        original_lookup = site.lookup

        def lookup(url):
            if "/match/id/2142207/" in url:
                raise RuntimeError("500 Server Error")
            return original_lookup(url)

        site.lookup = lookup
        stored = {2142207: [{"MatchID": 7, "TeamMatchID": 2142207}]}
        with self.assertLogs(level=logging.WARNING):
            df, teams, _ = scrape(["8484"], site, stored_team_games=stored)

        self.assertEqual(list(df["MatchID"]), [7])
        row = teams[teams["TeamMatchID"] == 2142207].iloc[0]
        self.assertEqual((row["Score1"], row["Score2"]), (3, 3))
        # Unknown protocol: null, so the next run fetches the page again.
        self.assertTrue(row["GamesInProtocol"] is None or row["GamesInProtocol"] is pd.NA)


class FinalStandingsTests(unittest.TestCase):
    def test_team_event_standings(self):
        rows = tournament_metadata.parse_final_standings(soup("tournament_8484.html"), "8484")

        self.assertEqual(len(rows), 6)
        self.assertEqual(rows[0], {
            "TournamentID": "8484", "Place": "1", "TeamID": "1133", "PlayerID": "",
            "Name": "Овертайм", "Country": "Russia", "City": "Kondopoga", "StageName": "Матч за золото",
        })
        self.assertEqual([r["StageName"] for r in rows[2:5]], ["Матч за бронзу", "Матч за бронзу", "Большой Круг"])

    def test_individual_event_standings_ignore_seed_arrows(self):
        rows = tournament_metadata.parse_final_standings(soup("tournament_8045.html"), "8045")

        self.assertEqual([r["Place"] for r in rows], ["1", "2", "3"])
        self.assertEqual([r["PlayerID"] for r in rows], ["11249", "12050", "164"])
        self.assertEqual(rows[0]["TeamID"], "")
        self.assertEqual(rows[0]["City"], "Saint Petersburg")
        self.assertEqual(rows[0]["StageName"], "Высшая Лига")

    def test_stage_names_from_tournament_page(self):
        stages = tournament_metadata.parse_tournament_stages(soup("tournament_8484.html"), "8484", "")
        self.assertEqual([s["StageName"] for s in stages], ["Большой Круг", "Матч за бронзу", "Матч за золото"])

    def test_upsert_replaces_only_refreshed_tournaments(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "standings.csv"
            tournament_metadata.upsert_final_standings_csv(path, [
                {"TournamentID": "1", "Place": "1", "Name": "Old"},
                {"TournamentID": "2", "Place": "1", "Name": "Keep"},
            ])
            tournament_metadata.upsert_final_standings_csv(path, [
                {"TournamentID": "1", "Place": "1", "Name": "New"},
                {"TournamentID": "1", "Place": "2", "Name": "New 2"},
            ])
            rows = tournament_metadata.read_final_standings_csv(path)
        self.assertEqual([(r["TournamentID"], r["Name"]) for r in rows], [("2", "Keep"), ("1", "New"), ("1", "New 2")])


if __name__ == "__main__":
    unittest.main()
