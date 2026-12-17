import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from urllib3.util.retry import RequestHistory

from scorpion_scraper import scrape_matches, scrape_tournament_urls, utils


def retry_after(statuses):
    retry = utils.get_retry_session().get_adapter("https://").max_retries
    history = tuple(RequestHistory("GET", "/", None, status, None) for status in statuses)
    return retry.new(history=history)


class RetryTests(unittest.TestCase):
    def test_repeated_500_gives_up_early(self):
        self.assertTrue(retry_after([]).is_retry("GET", 500))
        self.assertTrue(retry_after([500]).is_retry("GET", 500))
        self.assertFalse(retry_after([500, 500]).is_retry("GET", 500))

    def test_overload_errors_keep_full_budget(self):
        for status in (429, 502, 503, 504):
            self.assertTrue(retry_after([status] * 4).is_retry("GET", status))
        self.assertTrue(retry_after([500, 500]).is_retry("GET", 503))


class StoredGameTests(unittest.TestCase):
    def test_reused_games_keep_float_numbers_from_parquet(self):
        # Game rows read back from parquet hold TeamGameNumber as a float.
        self.assertEqual(scrape_matches.safe_int(2.0), 2)
        self.assertIsNone(scrape_matches.safe_int(float("nan")))
        self.assertIsNone(scrape_matches.safe_int(2.5))
        self.assertEqual(scrape_matches.safe_int("17"), 17)
        row = scrape_matches.build_output_row(
            {'MatchID': 5, 'TeamGameNumber': 3.0, 'TeamMatchID': 9}, '1', '1', '7', 'T', '2026-01-01', 'Team'
        )
        self.assertEqual(row['TeamGameNumber'], 3)


class TournamentUrlPipelineTests(unittest.TestCase):
    def run_main(self, pages, existing_ids, argv):
        fetched_pages = []
        parsed = []

        def overview(page_num):
            fetched_pages.append(page_num)
            return pages.get(page_num, [])

        def details(t):
            parsed.append(t['ID'])
            return (
                {'ID': t['ID'], 'Name': t['Name'], 'Type': 'Individual'},
                {'TournamentID': t['ID'], 'Name': t['Name']},
                [],
                [],
            )

        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            output = tmp / "tournament_data.csv"
            if existing_ids:
                scrape_tournament_urls.write_tournaments_to_csv(
                    output, [{'ID': i, 'Name': f'T{i}', 'Type': 'Individual'} for i in existing_ids]
                )
            with mock.patch.multiple(
                scrape_tournament_urls,
                DATA_DIR=tmp,
                OUTPUT_FILE=output,
                METADATA_FILE=tmp / "meta.csv",
                STAGE_FILE=tmp / "stages.csv",
                FINAL_STANDINGS_FILE=tmp / "standings.csv",
                fetch_overview_page=overview,
                get_tournament_details=details,
            ), mock.patch.object(sys, "argv", ["scrape_tournament_urls.py"] + argv):
                scrape_tournament_urls.main()
            rows = scrape_tournament_urls.read_existing_tournaments(output)
        return fetched_pages, sorted(parsed), [row['ID'] for row in rows]

    @staticmethod
    def listing(*ids):
        return [{'ID': i, 'Name': f'T{i}', 'DetailURL': f'u/{i}'} for i in ids]

    def test_full_refresh_stops_at_first_empty_page_and_parses_each_once(self):
        pages = {1: self.listing('5', '4'), 2: self.listing('4', '3'), 3: self.listing('2', '1')}
        fetched, parsed, rows = self.run_main(
            pages, ['1', '2', '3'], ["--full", "--refresh-existing", "--workers", "2"]
        )
        self.assertEqual(parsed, ['1', '2', '3', '4', '5'])
        self.assertIn(4, fetched)
        self.assertEqual(rows[:3], ['1', '2', '3'])
        self.assertEqual(sorted(rows), ['1', '2', '3', '4', '5'])

    def test_incremental_only_parses_new_tournaments(self):
        pages = {1: self.listing('3', '2'), 2: self.listing('1'), 3: self.listing('0')}
        fetched, parsed, rows = self.run_main(pages, ['1', '2'], ["--pages", "2", "--workers", "4"])
        self.assertEqual(parsed, ['3'])
        self.assertNotIn(3, fetched)
        self.assertEqual(rows, ['1', '2', '3'])

    def test_stops_after_missing_page(self):
        pages = {1: self.listing('2'), 2: None, 3: self.listing('1')}
        _, parsed, _ = self.run_main(pages, [], ["--full", "--workers", "3"])
        self.assertEqual(parsed, ['2'])


if __name__ == "__main__":
    unittest.main()
