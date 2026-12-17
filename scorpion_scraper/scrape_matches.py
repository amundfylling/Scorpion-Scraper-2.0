import pandas as pd
from lxml import etree
from lxml import html as lxml_html
import re
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from tqdm import tqdm
from typing import Any, Callable, Dict, Iterator, List, Optional, Set, Tuple
from pathlib import Path
import logging
import argparse
import queue

try:
    from . import utils
    from . import tournament_metadata
except ImportError:
    import utils
    import tournament_metadata

# Resolve paths relative to the project root so scripts work from any CWD
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
BASE_URL = "https://th.sportscorpion.com"
METADATA_FILE = DATA_DIR / "tournament_metadata.csv"
STAGE_FILE = DATA_DIR / "tournament_stages.csv"
MATCHES_FILE = DATA_DIR / "scraped_matches.parquet"
TEAM_MATCHES_FILE = DATA_DIR / "team_matches.parquet"
FINAL_STANDINGS_FILE = DATA_DIR / "tournament_final_standings.csv"

MATCH_COLUMNS = [
    'StageID',
    'MatchID',
    'Player1',
    'Player1ID',
    'Player2',
    'Player2ID',
    'GoalsPlayer1',
    'GoalsPlayer2',
    'Overtime',
    'Walkover',
    'Stage',
    'RoundNumber',
    'PlayoffGameNumber',
    'Date',
    'TournamentName',
    'TournamentID',
    'StageSequence',
    'TournamentType',
    'TeamMatchID',
    'Team1',
    'Team1ID',
    'Team2',
    'Team2ID',
    'TeamGameNumber',
    'StageName',
    'GroupName',
]

TEAM_MATCH_COLUMNS = [
    'TeamMatchID',
    'TournamentID',
    'TournamentName',
    'StageID',
    'StageName',
    'StageSequence',
    'StageType',
    'GroupName',
    'RoundNumber',
    'PlayoffGameNumber',
    'Team1',
    'Team1ID',
    'Team2',
    'Team2ID',
    'Score1',
    'Score2',
    'Overtime',
    'Walkover',
    'Status',
    'Date',
    'GamesInProtocol',
    'CarriedTo',
]

NOT_STARTED_STATUS = "Not started"

# Mapping of playoff stage names to fraction values
PLAYOFF_STAGE_MAP = {
    "1/64 final": 1/64,
    "1/32 final": 1/32,
    "1/16 final": 1/16,
    "1/8 final": 1/8,
    "Quarterfinal": 1/4,
    "Semi-final": 1/2,
    "Final": 1,
    "Match for the third place": 0.9
}

# Tournament status that means results will no longer change. Anything else
# ("Finished *", "Is being conducted *", "Registration ...") can still change.
FINAL_STATUS = "Finished"

USER_ID_RE = re.compile(r'/user/id/(\d+)/')
TEAM_ID_RE = re.compile(r'/team/id/(\d+)/')
DIGITS_RE = re.compile(r'(\d+)')
TOUR_RE = re.compile(r'(\d+)\s*Tour')
ISO_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")

# ---------------------------------------------------------------------------
# HTML helpers
#
# Match pages are parsed with lxml directly instead of BeautifulSoup: building
# and querying a BeautifulSoup tree was the main CPU cost of a scrape. The
# helpers below mirror the BeautifulSoup/soupsieve semantics the parsers used
# before (class token matching, attribute prefix matching, get_text()), so the
# parsed rows are identical.
# ---------------------------------------------------------------------------

def parse_html(text) -> etree._Element:
    """Parse an HTML document (str or bytes) into an lxml tree."""
    try:
        return lxml_html.document_fromstring(text)
    except ValueError:
        # lxml refuses str input that carries an XML encoding declaration.
        if isinstance(text, str):
            return lxml_html.document_fromstring(text.encode('utf-8'))
        raise

def fetch_page(session, url: str) -> etree._Element:
    # Fetch the page content and return a parsed lxml tree
    response = utils.get_with_status(session, url)
    return parse_html(response.text)

def fetch_soup(session, url: str) -> etree._Element:
    # Tournament info pages, parsed by tournament_metadata (lxml as well).
    return fetch_page(session, url)

def _iter_strings(el) -> Iterator[str]:
    # Text nodes in document order, skipping comments (like BeautifulSoup).
    if el.text and isinstance(el.tag, str):
        yield el.text
    for child in el:
        if isinstance(child.tag, str):
            yield from _iter_strings(child)
        if child.tail:
            yield child.tail

def element_text(el) -> str:
    """Equivalent of BeautifulSoup's ``tag.text``."""
    return ''.join(_iter_strings(el))

def element_text_stripped(el) -> str:
    """Equivalent of BeautifulSoup's ``tag.get_text(strip=True)``."""
    return ''.join(s.strip() for s in _iter_strings(el) if s.strip())

def _has_class(el, name: str) -> bool:
    return name in (el.get('class') or '').split()

def _attr_startswith(el, attr: str, prefix: str) -> bool:
    return (el.get(attr) or '').startswith(prefix)

def _descendants(el, tag: str, predicate: Callable[[Any], bool] = None) -> Iterator[Any]:
    for node in el.iter(tag):
        if node is el:
            continue
        if predicate is None or predicate(node):
            yield node

def _first(iterator: Iterator[Any]):
    return next(iterator, None)

def _has_ancestor(el, predicate: Callable[[Any], bool]) -> bool:
    parent = el.getparent()
    while parent is not None:
        if predicate(parent):
            return True
        parent = parent.getparent()
    return False

def _is_name_cell(el) -> bool:
    return el.tag == 'td' and _attr_startswith(el, 'class', 'ma_name')

def _is_result_cell(el) -> bool:
    return _attr_startswith(el, 'class', 'ma_result_')

def _links_in_class_cell(el, cell_class: str) -> Iterator[Any]:
    # CSS: td.<cell_class> a
    return _descendants(
        el, 'a',
        lambda a: _has_ancestor(a, lambda p: p.tag == 'td' and _has_class(p, cell_class)),
    )

def _links_in_name_cells(el) -> List[Any]:
    # CSS: td[class^="ma_name"] a
    return list(_descendants(el, 'a', lambda a: _has_ancestor(a, _is_name_cell)))

def _match_rows(el) -> Iterator[Any]:
    # CSS: tr[id^="match"]
    return _descendants(el, 'tr', lambda tr: _attr_startswith(tr, 'id', 'match'))

def _first_result_cell(el):
    # CSS: td[class^="ma_result_"]
    return _first(_descendants(el, 'td', _is_result_cell))

def _remove_saved_matches(root) -> None:
    # Remove the 'saved-matches' section to avoid duplicates
    saved_matches_div = _first(_descendants(root, 'div', lambda div: _has_class(div, 'saved-matches')))
    if saved_matches_div is not None:
        saved_matches_div.drop_tree()

def _round_number(table) -> Optional[float]:
    header = _first(_descendants(table, 'th', lambda th: 'Tour' in element_text(th)))
    if header is None:
        return None
    round_match = TOUR_RE.search(element_text_stripped(header))
    return float(round_match.group(1)) if round_match else None

def _preceding_subheader_text(el) -> Optional[str]:
    # Closest div.subheader before the element's .gr_match block (or itself).
    node = el
    while node is not None:
        for sibling in node.itersiblings(preceding=True):
            if sibling.tag == 'div' and _has_class(sibling, 'subheader'):
                text = element_text_stripped(sibling)
                return text or None
        parent = node.getparent()
        if parent is None or parent.get('id') == 'main' or parent.tag == 'body':
            return None
        node = parent
    return None

def _group_name(table) -> Optional[str]:
    """
    Group of a round-robin tour table: the link in its "N Tour - <group>"
    header, else the subheader above the table ("Группа 2", "Высшая лига").
    """
    header = _first(_descendants(table, 'th', lambda th: 'Tour' in element_text(th)))
    if header is not None:
        link = _first(_descendants(header, 'a'))
        if link is not None:
            name = element_text(link).strip()
            if name:
                return name
    return _preceding_subheader_text(table)

def _iter_playoff_series(root) -> Iterator[Tuple[Optional[float], Any]]:
    """
    Yield (playoff_fraction, series_row) for every series in a playoff stage.

    Matches are organised by subheaders (Quarterfinal, Semi-final, ...). For
    each subheader, the .gr_match blocks after it belong to it until a block
    whose closest previous subheader sibling is a different subheader.
    """
    order = {}
    subheaders = []
    blocks = []
    for index, el in enumerate(root.iter(tag=etree.Element)):
        order[el] = index
        if el.tag == 'div':
            if _has_class(el, 'subheader'):
                subheaders.append(el)
            if _has_class(el, 'gr_match'):
                blocks.append(el)

    for subheader in subheaders:
        stage_name = element_text_stripped(subheader)
        playoff_fraction = get_playoff_stage_fraction(stage_name)
        subheader_order = order[subheader]
        for block in blocks:
            if order[block] <= subheader_order:
                continue
            # If block belongs to another subheader, stop processing further blocks
            next_sub = _first(
                sib for sib in block.itersiblings(preceding=True)
                if sib.tag == 'div' and _has_class(sib, 'subheader')
            )
            if next_sub is not None and next_sub is not subheader:
                break
            for serie in _descendants(block, 'tr', lambda tr: _has_class(tr, 'series-container')):
                yield playoff_fraction, serie

def _is_playoff_page(root) -> bool:
    return _first(_descendants(root, 'tr', lambda tr: _has_class(tr, 'series-container'))) is not None

def _series_game_cells(serie) -> List[Any]:
    # Game cells have a data-match-id; the final series-total cell does not.
    # Filtering this way avoids dropping real games when markup varies.
    return [
        td for td in _descendants(serie, 'td', _is_result_cell)
        if td.get('data-match-id')
    ]

def clean_score_text(score_text: str) -> str:
    """
    Clean the raw score text by removing OT, W.O, etc.
    """
    return (score_text
            .replace('(OT)', '')
            .replace('(W.O)', '')
            .replace('\xa0', '')
            .replace('*', '')
            .replace('\n', ''))

def get_playoff_stage_fraction(stage_name: str) -> float:
    # Convert the playoff stage name into a numeric fraction, e.g. 'Quarterfinal' -> 0.25
    stage_name = stage_name.strip().lower()
    for key, val in PLAYOFF_STAGE_MAP.items():
        if key.lower() in stage_name:
            return val
    # If not found in map, default to None (unknown stage)
    return None

def extract_name_and_id(a_tag) -> Tuple[str, str]:
    """
    Given an <a> tag for a player, return (player_name, player_id).
    If there's no <a> tag or it's missing an ID, returns (None, None).
    """
    if a_tag is None:
        return None, None

    player_name = element_text(a_tag).strip()
    href = a_tag.get('href', '')
    match_id = USER_ID_RE.search(href)
    player_id = match_id.group(1) if match_id else None

    return player_name, player_id

def extract_team_name_and_id(a_tag) -> Tuple[str, str]:
    if a_tag is None:
        return None, None

    team_name = element_text(a_tag).strip()
    href = a_tag.get('href', '')
    match_id = TEAM_ID_RE.search(href)
    team_id = match_id.group(1) if match_id else None

    return team_name, team_id

def extract_match_id(raw_id: Optional[str]) -> Optional[str]:
    if not raw_id:
        return None
    match = DIGITS_RE.search(raw_id)
    return match.group(1) if match else None

def safe_int(value) -> Optional[int]:
    if value is None:
        return None
    # Stored rows read back from parquet hold nullable integer columns as
    # floats (TeamGameNumber 1.0); str(1.0) is not all digits.
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    value = str(value)
    return int(value) if value.isdigit() else None

def parse_score_cell(score) -> Optional[Tuple[int, int, str, str]]:
    if score is None:
        return None
    score_text = element_text(score)
    if ':' not in score_text:
        return None
    score_cleaned = clean_score_text(score_text)
    try:
        goals_player_1, goals_player_2 = map(int, score_cleaned.split(':'))
    except ValueError:
        return None
    overtime = 'Yes' if '(OT)' in score_text else 'No'
    walkover = 'Yes' if '(W.O)' in score_text else 'No'
    return goals_player_1, goals_player_2, overtime, walkover

def normalize_output_date(value) -> Optional[str]:
    if value is None or pd.isna(value):
        return None
    value = str(value).strip()
    if not value:
        return None
    if ISO_DATE_RE.fullmatch(value):
        return value
    parsed = pd.to_datetime(value, errors='coerce', dayfirst=True)
    if pd.isna(parsed):
        return None
    return parsed.strftime('%Y-%m-%d')

def get_match_info(session, url: str) -> List[Dict[str, Any]]:
    """
    Fetch match information from a given stage page.
    """
    return parse_individual_stage_matches(fetch_page(session, url), url)

def parse_individual_stage_matches(root, url: str) -> List[Dict[str, Any]]:
    """
    Parse played individual matches from a stage schedule page.
    """
    _remove_saved_matches(root)
    match_info = []

    if _is_playoff_page(root):
        for playoff_fraction, serie in _iter_playoff_series(root):
            # We want the first link for player1, second link for player2
            players = _links_in_name_cells(serie)
            if len(players) < 2:
                continue
            player1_name, player1_id = extract_name_and_id(players[0])
            player2_name, player2_id = extract_name_and_id(players[1])

            for game_number, score in enumerate(_series_game_cells(serie), start=1):
                parsed_score = parse_score_cell(score)
                if not parsed_score:
                    continue
                goals_player_1, goals_player_2, overtime, walkover = parsed_score
                match_info.append({
                    'SourceURL': url,
                    'MatchID': extract_match_id(score.get('data-match-id')),
                    'Player1': player1_name,
                    'Player1ID': player1_id,
                    'Player2': player2_name,
                    'Player2ID': player2_id,
                    'GoalsPlayer1': goals_player_1,
                    'GoalsPlayer2': goals_player_2,
                    'Overtime': overtime,
                    'Walkover': walkover,
                    'Stage': 'Playoff',
                    'RoundNumber': playoff_fraction,
                    'PlayoffGameNumber': game_number,
                    'GroupName': None,
                })
        return match_info

    # Scrape round-robin matches
    for table in _descendants(root, 'table', lambda t: _has_class(t, 'grTable')):
        round_number = _round_number(table)
        group_name = _group_name(table)

        for row in _match_rows(table):
            score = _first_result_cell(row)
            parsed_score = parse_score_cell(score)
            if not parsed_score:
                continue

            player1_name, player1_id = extract_name_and_id(_first(_links_in_class_cell(row, 'ma_name1')))
            if not player1_name:
                # If no <a>, fallback to the raw text
                player1_cell = _first(_descendants(row, 'td', lambda td: _has_class(td, 'ma_name1')))
                if player1_cell is not None:
                    player1_name = element_text(player1_cell).strip()

            player2_name, player2_id = extract_name_and_id(_first(_links_in_class_cell(row, 'ma_name2')))
            if not player2_name:
                player2_cell = _first(_descendants(row, 'td', lambda td: _has_class(td, 'ma_name2')))
                if player2_cell is not None:
                    player2_name = element_text(player2_cell).strip()

            goals_player_1, goals_player_2, overtime, walkover = parsed_score
            match_info.append({
                'SourceURL': url,
                'MatchID': extract_match_id(row.get('id')),
                'Player1': player1_name,
                'Player1ID': player1_id,
                'Player2': player2_name,
                'Player2ID': player2_id,
                'GoalsPlayer1': goals_player_1,
                'GoalsPlayer2': goals_player_2,
                'Overtime': overtime,
                'Walkover': walkover,
                'Stage': 'Round-Robin',
                'RoundNumber': round_number,
                'PlayoffGameNumber': None,
                'GroupName': group_name,
            })

    return match_info

def parse_team_child_matches(root, context: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Parse player-vs-player rows embedded in a team aggregate match detail page.
    """
    child_matches = []
    team_game_number = 0

    for row in _match_rows(root):
        # Take the two player cells by position, not by class: some protocols
        # mark both cells "ma_name2" (match 15222), which used to drop every
        # game of the protocol.
        players = _links_in_name_cells(row)
        if len(players) < 2:
            continue
        player1_name, player1_id = extract_name_and_id(players[0])
        player2_name, player2_id = extract_name_and_id(players[1])
        if not player1_id or not player2_id:
            continue

        parsed_score = parse_score_cell(_first_result_cell(row))
        if not parsed_score:
            continue

        team_game_number += 1
        goals_player_1, goals_player_2, overtime, walkover = parsed_score
        child_matches.append({
            'SourceURL': context.get('SourceURL'),
            'MatchID': extract_match_id(row.get('id')),
            'Player1': player1_name,
            'Player1ID': player1_id,
            'Player2': player2_name,
            'Player2ID': player2_id,
            'GoalsPlayer1': goals_player_1,
            'GoalsPlayer2': goals_player_2,
            'Overtime': overtime,
            'Walkover': walkover,
            'Stage': context.get('Stage'),
            'RoundNumber': context.get('RoundNumber'),
            'PlayoffGameNumber': context.get('PlayoffGameNumber'),
            'TeamMatchID': context.get('TeamMatchID'),
            'Team1': context.get('Team1'),
            'Team1ID': context.get('Team1ID'),
            'Team2': context.get('Team2'),
            'Team2ID': context.get('Team2ID'),
            'TeamGameNumber': team_game_number,
            'GroupName': context.get('GroupName'),
        })

    return child_matches

def _saved_match_ids(root) -> List[str]:
    """
    IDs of the matches in a stage page's "Saved results from «...»" section:
    team matches carried over from an earlier stage (ITHF-style final groups).
    """
    ids = []
    for saved in _descendants(root, 'div', lambda div: _has_class(div, 'saved-matches')):
        for row in _match_rows(saved):
            match_id = extract_match_id(row.get('id'))
            if match_id:
                ids.append(match_id)
        for cell in _descendants(saved, 'td', lambda td: bool(td.get('data-match-id'))):
            match_id = extract_match_id(cell.get('data-match-id'))
            if match_id:
                ids.append(match_id)
    return list(dict.fromkeys(ids))

def _team_score_fields(cell) -> Dict[str, Any]:
    """Score, overtime, walkover and status of a team match result cell."""
    parsed = parse_score_cell(cell)
    title = (cell.get('title') or '').strip() if cell is not None else ''
    text = element_text(cell) if cell is not None else ''
    if parsed:
        score1, score2, overtime, walkover = parsed
    else:
        score1 = score2 = None
        overtime = 'Yes' if '(OT)' in text else 'No'
        walkover = 'Yes' if '(W.O)' in text else 'No'
    status = title or ('Finished' if parsed else NOT_STARTED_STATUS)
    return {
        'Score1': score1,
        'Score2': score2,
        'Overtime': overtime,
        'Walkover': walkover,
        'Status': status,
    }

def _series_decided(serie, games_in_series: int) -> bool:
    """
    True when a playoff series has a winner: one side's total in the series
    score cell (the result cell without a data-match-id) reaches a majority
    of the series' games.
    """
    totals = [
        td for td in _descendants(serie, 'td', _is_result_cell)
        if not td.get('data-match-id')
    ]
    parsed = parse_score_cell(totals[-1]) if totals else None
    if not parsed or games_in_series < 1:
        return False
    return max(parsed[0], parsed[1]) >= games_in_series // 2 + 1

def collect_team_stage_matches(
    root,
    url: str,
    tournament_finished: bool = False,
) -> Tuple[List[Dict[str, Any]], List[str]]:
    """
    Every team match on a team stage's "Schedule and results" page, played or
    not, plus the IDs of matches carried over from an earlier stage.

    Byes ("Rest") are skipped. In a playoff series the games with a score
    are returned, plus the next game while the series is not decided yet; the
    empty cells after a decided series are never played. Organisers often set
    up more games than they play (a best of 7 decided after one game), so in
    a finished tournament no game after a played one counts as upcoming.
    """
    carried_ids = _saved_match_ids(root)
    _remove_saved_matches(root)
    contexts = []

    if _is_playoff_page(root):
        for playoff_fraction, serie in _iter_playoff_series(root):
            teams = _links_in_name_cells(serie)
            if len(teams) < 2:
                continue
            team1_name, team1_id = extract_team_name_and_id(teams[0])
            team2_name, team2_id = extract_team_name_and_id(teams[1])
            if not team1_id or not team2_id:
                continue

            cells = _series_game_cells(serie)
            played = [cell for cell in cells if parse_score_cell(cell)]
            decided = (tournament_finished and bool(played)) or _series_decided(serie, len(cells))
            # The next game of a series that is not decided yet is upcoming.
            upcoming = None
            if not decided:
                upcoming = next((cell for cell in cells if cell not in played), None)
            for game_number, cell in enumerate(cells, start=1):
                if cell not in played and cell is not upcoming:
                    continue
                contexts.append({
                    'SourceURL': url,
                    'TeamMatchID': extract_match_id(cell.get('data-match-id')),
                    'Team1': team1_name,
                    'Team1ID': team1_id,
                    'Team2': team2_name,
                    'Team2ID': team2_id,
                    'Stage': 'Playoff',
                    'RoundNumber': playoff_fraction,
                    'PlayoffGameNumber': game_number,
                    'GroupName': None,
                    **_team_score_fields(cell),
                })
        return contexts, carried_ids

    for table in _descendants(root, 'table', lambda t: _has_class(t, 'grTable')):
        round_number = _round_number(table)
        group_name = _group_name(table)

        for row in _match_rows(table):
            team1_name, team1_id = extract_team_name_and_id(_first(_links_in_class_cell(row, 'ma_name1')))
            team2_name, team2_id = extract_team_name_and_id(_first(_links_in_class_cell(row, 'ma_name2')))
            if not team1_id or not team2_id:
                continue

            contexts.append({
                'SourceURL': url,
                'TeamMatchID': extract_match_id(row.get('id')),
                'Team1': team1_name,
                'Team1ID': team1_id,
                'Team2': team2_name,
                'Team2ID': team2_id,
                'Stage': 'Round-Robin',
                'RoundNumber': round_number,
                'PlayoffGameNumber': None,
                'GroupName': group_name,
                **_team_score_fields(_first_result_cell(row)),
            })

    return contexts, carried_ids

def collect_team_match_contexts(root, url: str) -> List[Dict[str, Any]]:
    """Played team matches (with a score) on a team stage page."""
    contexts, _ = collect_team_stage_matches(root, url)
    return [context for context in contexts if context.get('Score1') is not None]

def _info_value(root, label: str):
    for table in _descendants(root, 'table', lambda t: _has_class(t, 'iTable')):
        for row in _descendants(table, 'tr'):
            th = _first(_descendants(row, 'th'))
            td = _first(_descendants(row, 'td'))
            if th is not None and td is not None and element_text_stripped(th) == label:
                return td
    return None

def parse_team_match_detail(root, context: Dict[str, Any]) -> Dict[str, Any]:
    """
    Parse a team match page (/eng/match/id/{id}/): the team score in the
    header, the status and group from the info table, and the games of the
    match protocol. The protocol can be empty or only partly filled in.
    """
    header_scores = []
    for table in _descendants(root, 'table', lambda t: _has_class(t, 'miTable')):
        for th in _descendants(table, 'th', lambda th: _has_class(th, 'res')):
            header_scores.append(safe_int(element_text_stripped(th)))
        break

    status_cell = _info_value(root, 'Status')
    group_cell = _info_value(root, 'Group')
    stage_cell = _info_value(root, 'Stage')

    games = parse_team_child_matches(root, context)
    return {
        'Score1': header_scores[0] if len(header_scores) == 2 else None,
        'Score2': header_scores[1] if len(header_scores) == 2 else None,
        'Status': element_text_stripped(status_cell) if status_cell is not None else None,
        'GroupName': element_text_stripped(group_cell) if group_cell is not None else None,
        'StageName': element_text_stripped(stage_cell) if stage_cell is not None else None,
        'Games': games,
    }

def protocol_totals(games: List[Dict[str, Any]]) -> Dict[str, Tuple[float, float]]:
    """Ways a team score is commonly counted from its games."""
    wins1 = sum(1 for g in games if g['GoalsPlayer1'] > g['GoalsPlayer2'])
    wins2 = sum(1 for g in games if g['GoalsPlayer2'] > g['GoalsPlayer1'])
    draws = sum(1 for g in games if g['GoalsPlayer1'] == g['GoalsPlayer2'])
    return {
        'wins': (wins1, wins2),
        'points': (2 * wins1 + draws, 2 * wins2 + draws),
        'points_3': (3 * wins1 + draws, 3 * wins2 + draws),
        'half_points': (wins1 + draws / 2, wins2 + draws / 2),
        'goals': (
            sum(g['GoalsPlayer1'] for g in games),
            sum(g['GoalsPlayer2'] for g in games),
        ),
    }

def protocol_adds_up(score1, score2, games: List[Dict[str, Any]]) -> bool:
    """
    True when the protocol's games give the team score as wins, points
    (2 or 3 per win and 1 per draw, or 1 and 0.5) or goals. Only meaningful for a
    match with a score and at least one game.
    """
    return (score1, score2) in protocol_totals(games).values()

def build_team_match_context(context: Dict[str, Any], detail: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Combine the stage page row with the match page: the match page header
    score and status win when present (they are the official result).
    """
    row = dict(context)
    games = None
    if detail is not None:
        if detail.get('Score1') is not None and detail.get('Score2') is not None:
            row['Score1'] = detail['Score1']
            row['Score2'] = detail['Score2']
        if detail.get('Status'):
            row['Status'] = detail['Status']
        if not row.get('GroupName') and detail.get('GroupName') and row.get('Stage') != 'Playoff':
            row['GroupName'] = detail['GroupName']
        row['DetailStageName'] = detail.get('StageName')
        games = detail.get('Games') or []
    row['GamesInProtocol'] = len(games) if games is not None else None

    if games and row.get('Score1') is not None and row.get('Score2') is not None:
        if not protocol_adds_up(row['Score1'], row['Score2'], games):
            logging.warning(
                "Team match %s: %s game(s) in the protocol do not add up to the team score %s : %s (%s)",
                row.get('TeamMatchID'), len(games), row['Score1'], row['Score2'],
                ", ".join(f"{k} {a:g}:{b:g}" for k, (a, b) in protocol_totals(games).items()),
            )
            row['ProtocolAddsUp'] = False
        else:
            row['ProtocolAddsUp'] = True
    return row

def parse_team_stage_matches(
    root,
    url: str,
    detail_loader: Callable[[str], Any],
) -> List[Dict[str, Any]]:
    """
    Parse team tournament schedules and expand each aggregate match into
    played player-vs-player child matches.
    """
    match_info = []
    for context in collect_team_match_contexts(root, url):
        team_match_id = context.get('TeamMatchID')
        if not team_match_id:
            continue
        try:
            detail_root = detail_loader(str(team_match_id))
        except Exception as exc:
            logging.warning("Failed loading team match detail %s: %s", team_match_id, exc)
            continue
        match_info.extend(parse_team_child_matches(detail_root, context))
    return match_info

def parse_team_stage_matches_parallel(
    root,
    url: str,
    detail_loader: Callable[[str], Any],
    detail_workers: int,
) -> List[Dict[str, Any]]:
    contexts = [c for c in collect_team_match_contexts(root, url) if c.get('TeamMatchID')]
    if not contexts:
        return []

    with ThreadPoolExecutor(max_workers=max(1, detail_workers)) as executor:
        futures = [executor.submit(detail_loader, str(c['TeamMatchID'])) for c in contexts]
        match_info = []
        for context, future in zip(contexts, futures):
            try:
                detail_root = future.result()
            except Exception as exc:
                logging.warning("Failed loading team match detail %s: %s", context.get('TeamMatchID'), exc)
                continue
            match_info.extend(parse_team_child_matches(detail_root, context))
    return match_info

def team_match_detail_url(team_match_id: str) -> str:
    return f"{BASE_URL}/eng/match/id/{team_match_id}/"

def get_team_match_info(session, url: str, detail_workers: int = 10) -> List[Dict[str, Any]]:
    root = fetch_page(session, url)

    if detail_workers > 1:
        def detail_loader(team_match_id: str):
            return fetch_page(utils.get_thread_session(), team_match_detail_url(team_match_id))
        return parse_team_stage_matches_parallel(root, url, detail_loader, detail_workers)
    return parse_team_stage_matches(
        root, url, lambda team_match_id: fetch_page(session, team_match_detail_url(team_match_id))
    )

def load_metadata_by_id(filename: Path = METADATA_FILE) -> Dict[str, Dict[str, str]]:
    return {
        row["TournamentID"]: row
        for row in tournament_metadata.read_metadata_csv(filename)
        if row.get("TournamentID")
    }

def load_stages_by_id(filename: Path = STAGE_FILE) -> Dict[str, List[Dict[str, str]]]:
    stages_by_id: Dict[str, List[Dict[str, str]]] = {}
    for row in tournament_metadata.read_stage_csv(filename):
        tournament_id = row.get("TournamentID")
        if not tournament_id:
            continue
        stages_by_id.setdefault(tournament_id, []).append(row)
    return stages_by_id

def build_output_row(
    match: Dict[str, Any],
    stage_id: str,
    stage_sequence: str,
    tournament_id: str,
    tournament_name: str,
    tournament_date: str,
    tournament_type: str,
    stage_name: Optional[str] = None,
) -> Dict[str, Any]:
    return {
        'StageID': safe_int(stage_id),
        'MatchID': safe_int(match.get('MatchID')),
        'Player1': match.get('Player1'),
        'Player1ID': safe_int(match.get('Player1ID')),
        'Player2': match.get('Player2'),
        'Player2ID': safe_int(match.get('Player2ID')),
        'GoalsPlayer1': match.get('GoalsPlayer1'),
        'GoalsPlayer2': match.get('GoalsPlayer2'),
        'Overtime': match.get('Overtime'),
        'Walkover': match.get('Walkover'),
        'Stage': match.get('Stage'),
        'RoundNumber': match.get('RoundNumber'),
        'PlayoffGameNumber': match.get('PlayoffGameNumber'),
        'Date': tournament_date,
        'TournamentName': tournament_name,
        'TournamentID': safe_int(tournament_id),
        'StageSequence': safe_int(stage_sequence),
        'TournamentType': tournament_type,
        'TeamMatchID': safe_int(match.get('TeamMatchID')),
        'Team1': match.get('Team1'),
        'Team1ID': safe_int(match.get('Team1ID')),
        'Team2': match.get('Team2'),
        'Team2ID': safe_int(match.get('Team2ID')),
        'TeamGameNumber': safe_int(match.get('TeamGameNumber')),
        'StageName': stage_name or match.get('StageName') or None,
        'GroupName': match.get('GroupName') or None,
    }

def build_team_match_row(
    match: Dict[str, Any],
    stage_row: Dict[str, str],
    tournament_id: str,
    tournament_name: str,
    tournament_date: str,
) -> Dict[str, Any]:
    return {
        'TeamMatchID': safe_int(match.get('TeamMatchID')),
        'TournamentID': safe_int(tournament_id),
        'TournamentName': tournament_name,
        'StageID': safe_int(stage_row.get('StageID')),
        'StageName': stage_row.get('StageName') or match.get('DetailStageName') or None,
        'StageSequence': safe_int(stage_row.get('StageSequence')),
        'StageType': match.get('Stage'),
        'GroupName': match.get('GroupName') or None,
        'RoundNumber': match.get('RoundNumber'),
        'PlayoffGameNumber': match.get('PlayoffGameNumber'),
        'Team1': match.get('Team1'),
        'Team1ID': safe_int(match.get('Team1ID')),
        'Team2': match.get('Team2'),
        'Team2ID': safe_int(match.get('Team2ID')),
        'Score1': match.get('Score1'),
        'Score2': match.get('Score2'),
        'Overtime': match.get('Overtime'),
        'Walkover': match.get('Walkover'),
        'Status': match.get('Status'),
        'Date': tournament_date,
        'GamesInProtocol': match.get('GamesInProtocol'),
        'CarriedTo': None,
    }

def is_final_status(metadata_row: Optional[Dict[str, str]]) -> bool:
    return bool(metadata_row) and (metadata_row.get('Status') or '').strip() == FINAL_STATUS

def resolve_tournament(
    tournament_id: str,
    metadata_row: Optional[Dict[str, str]],
    stage_rows: List[Dict[str, str]],
    force_live: bool = False,
    standings_out: Optional[Dict[str, List[Dict[str, str]]]] = None,
) -> Tuple[Dict[str, str], List[Dict[str, str]], bool]:
    """
    Return (metadata_row, stage_rows, fetched_live) for a tournament.

    The cached metadata and stage list are used for finished tournaments. For
    anything that can still change (missing cache, not yet finished) the live
    tournament page is read, so stages added after the tournament was first
    discovered (typically playoffs) and changed dates are picked up.
    ``force_live`` reads the live page for finished tournaments too. The final
    standings of a live page are stored in ``standings_out`` when given.
    """
    if metadata_row and stage_rows and is_final_status(metadata_row) and not force_live:
        return metadata_row, stage_rows, False

    tournament_url = f"{BASE_URL}/eng/tournament/id/{tournament_id}/"
    try:
        soup = fetch_soup(utils.get_thread_session(), tournament_url)
    except Exception as exc:
        if metadata_row and stage_rows:
            logging.warning("Could not refresh tournament %s; using cached metadata: %s", tournament_id, exc)
            return metadata_row, stage_rows, False
        raise

    live_metadata = tournament_metadata.parse_tournament_metadata(soup, tournament_url, fallback_id=tournament_id)
    live_stages = tournament_metadata.parse_tournament_stages(soup, tournament_id, BASE_URL)
    if standings_out is not None:
        standings = tournament_metadata.parse_final_standings(soup, tournament_id)
        if standings:
            standings_out[str(tournament_id)] = standings
    if metadata_row and not (live_metadata.get('Type') or live_metadata.get('Status')):
        # The page did not render tournament info; don't overwrite good cache.
        live_metadata = metadata_row
    if stage_rows and not live_stages:
        live_stages = stage_rows
    return live_metadata, live_stages, True

class _TournamentJob:
    def __init__(self, tournament_id: str, url: str):
        self.tournament_id = tournament_id
        self.url = url
        self.metadata: Dict[str, str] = {}
        self.pending = 0
        self.failed = False
        self.rows: List[Dict[str, Any]] = []
        self.team_rows: List[Dict[str, Any]] = []
        self.carried: Dict[str, List[str]] = {}

    def add_matches(self, stage_row: Dict[str, str], matches: List[Dict[str, Any]]) -> None:
        metadata = self.metadata
        for match in matches:
            self.rows.append(build_output_row(
                match,
                stage_row.get('StageID', ''),
                stage_row.get('StageSequence', ''),
                self.tournament_id,
                metadata.get('Name') or 'Unknown',
                metadata.get('Date') or '',
                metadata.get('Type') or 'Unknown',
                stage_row.get('StageName') or match.get('StageName'),
            ))

    def add_team_match(self, stage_row: Dict[str, str], match: Dict[str, Any]) -> None:
        self.team_rows.append(build_team_match_row(
            match,
            stage_row,
            self.tournament_id,
            self.metadata.get('Name') or 'Unknown',
            self.metadata.get('Date') or '',
        ))

    def add_carried(self, stage_row: Dict[str, str], match_ids: List[str]) -> None:
        stage_id = stage_row.get('StageID', '')
        for match_id in match_ids:
            self.carried.setdefault(str(match_id), []).append(stage_id)

    def finished_team_rows(self) -> List[Dict[str, Any]]:
        """
        One row per team match, under the stage where it was played (the
        earliest stage that lists it as its own), with the later stages that
        list it as a saved result in CarriedTo.
        """
        def order(row):
            return (
                row.get('StageSequence') if row.get('StageSequence') is not None else 1 << 30,
                row.get('StageID') or 0,
            )

        rows: Dict[int, Dict[str, Any]] = {}
        later_stages: Dict[int, List[int]] = {}
        for row in sorted(self.team_rows, key=order):
            match_id = row.get('TeamMatchID')
            if match_id is None:
                continue
            if match_id in rows:
                later_stages.setdefault(match_id, []).append(row.get('StageID'))
                continue
            rows[match_id] = row

        for match_id, row in rows.items():
            carried = [safe_int(stage_id) for stage_id in self.carried.get(str(match_id), [])]
            carried += later_stages.get(match_id, [])
            carried = sorted({stage for stage in carried if stage is not None and stage != row.get('StageID')})
            row['CarriedTo'] = ",".join(str(stage) for stage in carried) or None
        return list(rows.values())

def _fetch_individual_stage(stage_url: str) -> List[Dict[str, Any]]:
    return get_match_info(utils.get_thread_session(), stage_url)

def _fetch_team_stage(stage_url: str, tournament_finished: bool = False) -> Tuple[List[Dict[str, Any]], List[str]]:
    root = fetch_page(utils.get_thread_session(), stage_url)
    contexts, carried_ids = collect_team_stage_matches(root, stage_url, tournament_finished)
    return [c for c in contexts if c.get('TeamMatchID')], carried_ids

def _fetch_team_detail(context: Dict[str, Any]) -> Dict[str, Any]:
    root = fetch_page(utils.get_thread_session(), team_match_detail_url(str(context['TeamMatchID'])))
    return parse_team_match_detail(root, context)

def can_reuse_team_match(context: Dict[str, Any], known: Optional[Dict[str, Any]]) -> bool:
    """
    A team match already stored as Finished, with the same score on the stage
    page, does not need its match page fetched again.
    """
    if not known or known.get('Status') != FINAL_STATUS or context.get('Status') != FINAL_STATUS:
        return False
    # A null GamesInProtocol means the match page could not be read last time.
    if known.get('GamesInProtocol') is None:
        return False
    if context.get('Score1') is None:
        return False
    return (safe_int(known.get('Score1')), safe_int(known.get('Score2'))) == (context['Score1'], context['Score2'])

def get_tournament_matches(
    tournament_urls: List[str],
    existing_stage_ids: Set[str],
    max_workers: int = 10,
    metadata_by_id: Optional[Dict[str, Dict[str, str]]] = None,
    stages_by_id: Optional[Dict[str, List[Dict[str, str]]]] = None,
    team_detail_workers: int = 5,
    live_updates: Optional[Dict[str, Tuple[Dict[str, str], List[Dict[str, str]]]]] = None,
    team_match_rows: Optional[List[Dict[str, Any]]] = None,
    known_team_matches: Optional[Dict[int, Tuple[Dict[str, Any], List[Dict[str, Any]]]]] = None,
    force_live_ids: Optional[Set[str]] = None,
    standings_out: Optional[Dict[str, List[Dict[str, str]]]] = None,
    stored_team_games: Optional[Dict[int, List[Dict[str, Any]]]] = None,
) -> pd.DataFrame:
    """
    Scrape all played matches for the given tournaments.

    Tournament pages, stage pages and team match detail pages all share one
    worker pool, so every worker stays busy regardless of how the work is
    spread across tournaments. ``team_detail_workers`` is kept for backwards
    compatibility and no longer used.

    When ``live_updates`` is given, it receives the metadata and stage rows
    read from live tournament pages, keyed by tournament ID.

    For team tournaments every team match on the stage pages is read, played
    or not, and appended to ``team_match_rows`` when given. Matches in
    ``known_team_matches`` (TeamMatchID -> (team match row, game rows)) that
    are Finished with an unchanged score reuse the stored rows instead of
    fetching the match page again. Tournaments in ``force_live_ids`` are read
    from the live tournament page even when finished. Final standings from
    live tournament pages go to ``standings_out``. When a match page cannot be
    loaded, the games stored for that match in ``stored_team_games``
    (TeamMatchID -> game rows) are kept instead of being dropped.
    """
    stored_team_games = stored_team_games or {}
    known_team_matches = known_team_matches or {}
    force_live_ids = force_live_ids or set()
    metadata_by_id = metadata_by_id or {}
    stages_by_id = stages_by_id or {}

    jobs: Dict[str, _TournamentJob] = {}
    for url in tournament_urls:
        tournament_id = tournament_metadata.extract_tournament_id(url)
        jobs.setdefault(tournament_id, _TournamentJob(tournament_id, url))

    all_matches: List[Dict[str, Any]] = []
    pending: Dict[Future, Tuple[str, _TournamentJob, Any]] = {}
    completed: "queue.Queue[Future]" = queue.Queue()

    with ThreadPoolExecutor(max_workers=max(1, max_workers)) as executor, \
            tqdm(total=len(jobs), desc="Processing tournaments", unit="tournament") as progress:

        def submit(kind: str, job: _TournamentJob, payload: Any, fn: Callable, *args) -> None:
            future = executor.submit(fn, *args)
            pending[future] = (kind, job, payload)
            job.pending += 1
            future.add_done_callback(completed.put)

        def finish(job: _TournamentJob) -> None:
            job.pending -= 1
            if job.pending:
                return
            if not job.failed:
                all_matches.extend(job.rows)
                if team_match_rows is not None:
                    team_match_rows.extend(job.finished_team_rows())
            job.rows = []
            job.team_rows = []
            progress.update(1)

        def fail(job: _TournamentJob, exc: BaseException) -> None:
            if not job.failed:
                logging.error(f'{job.url} generated an exception: {exc}')
            job.failed = True

        for job in jobs.values():
            submit(
                'tournament', job, None, resolve_tournament,
                job.tournament_id,
                metadata_by_id.get(job.tournament_id),
                stages_by_id.get(job.tournament_id, []),
                job.tournament_id in force_live_ids,
                standings_out,
            )

        while pending:
            future = completed.get()
            kind, job, payload = pending.pop(future)
            try:
                result = future.result()
            except Exception as exc:
                if kind == 'detail':
                    logging.warning("Failed loading team match detail %s: %s", payload[1].get('TeamMatchID'), exc)
                    # Keep the team match from the stage page, and the games stored
                    # for it before; the protocol is unknown otherwise.
                    team_match = build_team_match_context(payload[1], None)
                    stored = stored_team_games.get(safe_int(payload[1].get('TeamMatchID')))
                    # GamesInProtocol stays null, so the next run fetches the page again.
                    if stored:
                        job.rows.extend(dict(game) for game in stored)
                    job.add_team_match(payload[0], team_match)
                else:
                    fail(job, exc)
                finish(job)
                continue

            if job.failed:
                finish(job)
                continue

            if kind == 'tournament':
                metadata_row, stage_rows, fetched_live = result
                job.metadata = metadata_row
                if fetched_live and live_updates is not None:
                    live_updates[job.tournament_id] = (metadata_row, stage_rows)
                is_team = (metadata_row.get('Type') or 'Unknown').lower() == 'team'
                for stage_row in stage_rows:
                    stage_id = stage_row.get('StageID', '')
                    # Skip stage if already in existing_stage_ids
                    if stage_id in existing_stage_ids:
                        continue
                    stage_url = stage_row.get('StageURL') or f"{BASE_URL}/eng/tournament/stage/{stage_id}/matches/?print"
                    if is_team:
                        submit('team_stage', job, stage_row, _fetch_team_stage, stage_url,
                               is_final_status(metadata_row))
                    else:
                        submit('stage', job, stage_row, _fetch_individual_stage, stage_url)
            elif kind == 'stage':
                job.add_matches(payload, result)
            elif kind == 'team_stage':
                contexts, carried_ids = result
                job.add_carried(payload, carried_ids)
                for context in contexts:
                    known = known_team_matches.get(safe_int(context.get('TeamMatchID')))
                    if known and can_reuse_team_match(context, known[0]):
                        known_row, known_games = known
                        reused = build_team_match_context(context, None)
                        reused['GamesInProtocol'] = known_row.get('GamesInProtocol')
                        reused['DetailStageName'] = known_row.get('StageName')
                        job.add_team_match(payload, reused)
                        # Rebuild the stored games with the current tournament,
                        # stage and team match context (dates and names can change).
                        for game in known_games:
                            game = dict(game)
                            for key in ('Stage', 'RoundNumber', 'PlayoffGameNumber', 'TeamMatchID',
                                        'Team1', 'Team1ID', 'Team2', 'Team2ID', 'GroupName'):
                                if context.get(key) is not None:
                                    game[key] = context[key]
                            job.add_matches(payload, [game])
                        continue
                    submit('detail', job, (payload, context), _fetch_team_detail, context)
            elif kind == 'detail':
                stage_row, context = payload
                job.add_matches(stage_row, result['Games'])
                job.add_team_match(stage_row, build_team_match_context(context, result))
            finish(job)

    df = pd.DataFrame(all_matches, columns=MATCH_COLUMNS)

    # Convert columns to match the schema
    df['StageID'] = pd.to_numeric(df['StageID'], errors='coerce', downcast='integer')
    df['MatchID'] = pd.to_numeric(df['MatchID'], errors='coerce', downcast='integer')
    df['Player1ID'] = pd.to_numeric(df['Player1ID'], errors='coerce', downcast='integer')
    df['Player2ID'] = pd.to_numeric(df['Player2ID'], errors='coerce', downcast='integer')
    df['TournamentID'] = pd.to_numeric(df['TournamentID'], errors='coerce', downcast='integer')
    df['StageSequence'] = pd.to_numeric(df['StageSequence'], errors='coerce', downcast='integer')
    df['TeamMatchID'] = pd.to_numeric(df['TeamMatchID'], errors='coerce', downcast='integer')
    df['Team1ID'] = pd.to_numeric(df['Team1ID'], errors='coerce', downcast='integer')
    df['Team2ID'] = pd.to_numeric(df['Team2ID'], errors='coerce', downcast='integer')
    df['TeamGameNumber'] = pd.to_numeric(df['TeamGameNumber'], errors='coerce', downcast='integer')
    df['StageName'] = df['StageName'].astype('string')
    df['GroupName'] = df['GroupName'].astype('string')

    # Format 'Date' to string for Parquet compatibility.
    df['Date'] = df['Date'].apply(normalize_output_date)

    # Sort data
    df.sort_values(by=["Date", "StageSequence", "RoundNumber", "PlayoffGameNumber", "TeamMatchID", "TeamGameNumber", "MatchID"],
                   inplace=True, na_position='last')

    # Remove playoff draws
    df = df[~((df['TournamentType'] != 'Team') & (df['Stage'] == 'Playoff') & (df['GoalsPlayer1'] == df['GoalsPlayer2']))]
    df.reset_index(drop=True, inplace=True)

    return df

def build_team_matches_frame(rows: List[Dict[str, Any]]) -> pd.DataFrame:
    """Team match rows as a DataFrame with stable, nullable dtypes."""
    df = pd.DataFrame(rows, columns=TEAM_MATCH_COLUMNS)
    for column in ['TeamMatchID', 'TournamentID', 'StageID', 'StageSequence', 'Team1ID', 'Team2ID',
                   'Score1', 'Score2', 'GamesInProtocol']:
        df[column] = pd.to_numeric(df[column], errors='coerce').astype('Int64')
    for column in ['RoundNumber', 'PlayoffGameNumber']:
        df[column] = pd.to_numeric(df[column], errors='coerce').astype('float64')
    for column in ['TournamentName', 'StageName', 'StageType', 'GroupName', 'Team1', 'Team2',
                   'Overtime', 'Walkover', 'Status', 'CarriedTo']:
        df[column] = df[column].astype('string')
    df['Date'] = df['Date'].apply(normalize_output_date).astype('string')
    df = df.drop_duplicates(subset=['TeamMatchID'], keep='last')
    df = df.sort_values(
        by=['Date', 'TournamentID', 'StageSequence', 'StageID', 'RoundNumber', 'PlayoffGameNumber', 'TeamMatchID'],
        na_position='last',
    )
    return df.reset_index(drop=True)

def fill_stage_names(df: pd.DataFrame, stages_by_id: Dict[str, List[Dict[str, str]]]) -> pd.DataFrame:
    """Fill missing StageName values from the stage cache, by StageID."""
    names = {
        safe_int(stage.get('StageID')): stage.get('StageName')
        for stages in stages_by_id.values()
        for stage in stages
        if stage.get('StageName')
    }
    if 'StageName' not in df.columns:
        df['StageName'] = pd.NA
    if 'GroupName' not in df.columns:
        df['GroupName'] = pd.NA
    df['StageName'] = df['StageName'].astype('string')
    df['GroupName'] = df['GroupName'].astype('string')
    missing = df['StageName'].isna()
    if missing.any() and names:
        stage_ids = pd.to_numeric(df.loc[missing, 'StageID'], errors='coerce')
        df.loc[missing, 'StageName'] = stage_ids.map(names).astype('string')
    return df

def save_live_updates(
    live_updates: Dict[str, Tuple[Dict[str, str], List[Dict[str, str]]]],
    metadata_by_id: Dict[str, Dict[str, str]],
    stages_by_id: Dict[str, List[Dict[str, str]]],
    metadata_file: Path = METADATA_FILE,
    stage_file: Path = STAGE_FILE,
) -> None:
    """
    Write metadata and stage rows read from live tournament pages back to the
    caches, but only where something other than the scrape timestamp changed,
    so unchanged tournaments don't rewrite the CSVs every night.
    """
    def comparable(row: Optional[Dict[str, str]]) -> Dict[str, str]:
        row = row or {}
        return {
            field: row.get(field, '') or ''
            for field in tournament_metadata.METADATA_FIELDS
            if field != 'ScrapedAt'
        }

    def stage_key(rows: List[Dict[str, str]]) -> List[Tuple[str, ...]]:
        return [tuple(row.get(field, '') or '' for field in tournament_metadata.STAGE_FIELDS) for row in rows]

    changed_metadata = []
    changed_stages = []
    for tournament_id, (metadata_row, stage_rows) in live_updates.items():
        if comparable(metadata_row) != comparable(metadata_by_id.get(tournament_id)):
            changed_metadata.append(metadata_row)
        if stage_rows and stage_key(stage_rows) != stage_key(stages_by_id.get(tournament_id, [])):
            changed_stages.extend(stage_rows)

    if changed_metadata:
        tournament_metadata.upsert_metadata_csv(metadata_file, changed_metadata)
        logging.info("Updated cached metadata for %s tournaments.", len(changed_metadata))
    if changed_stages:
        tournament_metadata.upsert_stage_csv(stage_file, changed_stages)
        logging.info(
            "Updated cached stages for %s tournaments.",
            len({row['TournamentID'] for row in changed_stages}),
        )

LEGACY_DUPLICATE_COLUMNS = [
    "TournamentID",
    "StageID",
    "Player1ID",
    "Player2ID",
    "GoalsPlayer1",
    "GoalsPlayer2",
    "Date",
    "RoundNumber",
    "PlayoffGameNumber",
]

def drop_duplicate_matches(df: pd.DataFrame) -> pd.DataFrame:
    fallback_columns = [
        column for column in LEGACY_DUPLICATE_COLUMNS + ["TournamentType", "TeamMatchID", "TeamGameNumber"]
        if column in df.columns
    ]
    if "MatchID" not in df.columns:
        return df.drop_duplicates(subset=fallback_columns)

    with_match_id = df[df["MatchID"].notna()].drop_duplicates(subset=["MatchID"], keep="last")
    without_match_id = df[df["MatchID"].isna()].drop_duplicates(subset=fallback_columns, keep="last")
    return pd.concat([without_match_id, with_match_id], ignore_index=True)

def get_tournament_urls(csv_file_path: Path) -> List[str]:
    """
    Read tournament data from CSV file and return tournament URLs.
    """
    df = pd.read_csv(csv_file_path)

    tournament_urls = []
    for tournament_id in df['ID']:
        url = f"{BASE_URL}/eng/tournament/id/{tournament_id}/"
        tournament_urls.append(url)

    logging.info(f"Found {len(tournament_urls)} tournaments in {csv_file_path}")
    return tournament_urls

def id_strings(series: pd.Series) -> pd.Series:
    """Tournament IDs as strings ("7979"), regardless of int/float/str dtype."""
    return pd.to_numeric(series, errors='coerce').astype('Int64').astype('string')

def _parse_scraped_at(value: str) -> Optional[datetime]:
    try:
        parsed = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed

def is_settled_without_matches(
    metadata_row: Optional[Dict[str, str]],
    cutoff: pd.Timestamp,
    known_before: datetime,
) -> bool:
    """
    True for a tournament that is finished, outside the refresh window and has
    been known long enough to have been scraped on several runs. If such a
    tournament still has no rows, it has no player games to scrape (typically
    team tournaments that only publish aggregate scores), so re-scraping it
    every night only costs time.
    """
    if not is_final_status(metadata_row):
        return False
    date = pd.to_datetime(metadata_row.get('Date'), errors='coerce')
    if pd.isna(date) or date >= cutoff:
        return False
    scraped_at = _parse_scraped_at(metadata_row.get('ScrapedAt'))
    return scraped_at is not None and scraped_at < known_before

def known_team_matches_from(
    team_df: pd.DataFrame,
    matches_df: pd.DataFrame,
) -> Dict[int, Tuple[Dict[str, Any], List[Dict[str, Any]]]]:
    """
    Finished team matches already stored, with their game rows, keyed by
    TeamMatchID, so a refresh does not fetch their match pages again.
    """
    if team_df.empty or 'Status' not in team_df.columns:
        return {}
    finished = team_df[team_df['Status'] == FINAL_STATUS]
    if finished.empty:
        return {}
    games_by_match = stored_team_games_from(matches_df, finished['TeamMatchID'])
    known = {}
    for row in finished.to_dict('records'):
        row = {key: (None if pd.isna(value) else value) for key, value in row.items()}
        known[int(row['TeamMatchID'])] = (row, games_by_match.get(int(row['TeamMatchID']), []))
    return known

def stored_team_games_from(
    matches_df: pd.DataFrame,
    team_match_ids: Optional[pd.Series] = None,
) -> Dict[int, List[Dict[str, Any]]]:
    """Stored game rows of team matches, keyed by TeamMatchID."""
    games_by_match: Dict[int, List[Dict[str, Any]]] = {}
    if matches_df.empty or 'TeamMatchID' not in matches_df.columns:
        return games_by_match
    games = matches_df[matches_df['TeamMatchID'].notna()]
    if team_match_ids is not None:
        games = games[games['TeamMatchID'].isin(team_match_ids.dropna().astype('float64'))]
    for row in games.to_dict('records'):
        row = {key: (None if (not isinstance(value, (list, dict)) and pd.isna(value)) else value)
               for key, value in row.items()}
        games_by_match.setdefault(int(row['TeamMatchID']), []).append(row)
    return games_by_match

def merge_refreshed(
    existing: pd.DataFrame,
    new: pd.DataFrame,
    refreshed_ids: Set[str],
) -> pd.DataFrame:
    """Drop the existing rows of refreshed tournaments, then append the new rows."""
    if existing.empty:
        return new
    if refreshed_ids:
        existing = existing[~id_strings(existing["TournamentID"]).isin(refreshed_ids).fillna(False)]
    return pd.concat([existing, new], ignore_index=True)

def main() -> None:
    utils.setup_logging()

    parser = argparse.ArgumentParser(description="Scrape matches.")
    parser.add_argument("--full", action="store_true", help="Run a full scrape (all tournaments) and overwrite existing data. Default is incremental.")
    parser.add_argument("--workers", type=int, default=10, help="Parallel workers for tournament, stage and team match pages.")
    parser.add_argument("--team-detail-workers", type=int, default=5, help="Deprecated and ignored: team match pages share the --workers pool.")
    parser.add_argument(
        "--refresh-recent-days",
        type=int,
        default=14,
        help="In incremental mode, re-scrape tournaments with matches from the last N days and replace their old rows.",
    )
    parser.add_argument(
        "--refresh-unfinished-days",
        type=int,
        default=60,
        help="In incremental mode, also re-scrape tournaments from the last N days that were not finished when last scraped.",
    )
    parser.add_argument(
        "--recheck-empty",
        action="store_true",
        help="Re-scrape finished tournaments that have never produced any matches (skipped by default).",
    )
    parser.add_argument(
        "--refresh-team-events",
        action="store_true",
        help=(
            "Re-scrape every team tournament from its live tournament page and replace its rows, "
            "including team matches with an empty protocol."
        ),
    )
    args = parser.parse_args()

    # Ensure data directory exists
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    # Get tournament URLs from CSV file
    csv_file_path = DATA_DIR / "tournament_data.csv"
    tournament_urls = get_tournament_urls(csv_file_path)
    metadata_by_id = load_metadata_by_id(METADATA_FILE)
    stages_by_id = load_stages_by_id(STAGE_FILE)
    cached_stage_count = sum(len(stages) for stages in stages_by_id.values())
    logging.info(
        "Loaded metadata cache for %s tournaments and stage cache with %s stages across %s tournaments.",
        len(metadata_by_id),
        cached_stage_count,
        len(stages_by_id),
    )
    team_ids = {
        tournament_id for tournament_id, row in metadata_by_id.items()
        if (row.get('Type') or '').lower() == 'team'
    }

    output_file = MATCHES_FILE

    # Determine already scraped TournamentIDs
    scraped_ids = set()
    refresh_ids = set()
    existing_df = pd.DataFrame()
    existing_team_df = pd.DataFrame()
    today = pd.Timestamp.today().normalize()
    if args.full:
        logging.info("FULL SCRAPE MODE: Ignoring existing data. Will look at all tournaments.")
    elif output_file.exists():
        existing_df = pd.read_parquet(output_file)
        if TEAM_MATCHES_FILE.exists():
            existing_team_df = pd.read_parquet(TEAM_MATCHES_FILE)
        # A tournament counts as scraped when it has games or team matches.
        seen = pd.concat([
            existing_df[["TournamentID", "Date"]],
            existing_team_df[["TournamentID", "Date"]] if not existing_team_df.empty else None,
        ], ignore_index=True)
        existing_ids = id_strings(seen["TournamentID"])
        scraped_ids = set(existing_ids.dropna().unique())
        logging.info(f"INCREMENTAL MODE: Found {len(scraped_ids)} already scraped tournaments.")
        if args.refresh_recent_days > 0:
            dates = pd.to_datetime(seen["Date"], errors="coerce")
            cutoff = today - pd.Timedelta(days=args.refresh_recent_days)
            refresh_ids = set(existing_ids[dates >= cutoff].dropna().unique())
            logging.info(
                "Will refresh %s recently scraped tournaments from %s onward.",
                len(refresh_ids),
                cutoff.strftime("%Y-%m-%d"),
            )
        if args.refresh_unfinished_days > 0:
            # Tournaments scraped while still running can gain stages later
            # (e.g. playoffs), and their date may have been moved.
            unfinished_cutoff = today - pd.Timedelta(days=args.refresh_unfinished_days)
            unfinished_ids = {
                tournament_id
                for tournament_id in scraped_ids
                if tournament_id in metadata_by_id
                and not is_final_status(metadata_by_id[tournament_id])
                and pd.to_datetime(metadata_by_id[tournament_id].get('Date'), errors='coerce') >= unfinished_cutoff
            }
            if unfinished_ids - refresh_ids:
                logging.info(
                    "Will refresh %s more tournaments that were unfinished when scraped.",
                    len(unfinished_ids - refresh_ids),
                )
            refresh_ids |= unfinished_ids
        if args.refresh_team_events:
            logging.info("Will refresh all %s team tournaments.", len(team_ids))
            refresh_ids |= team_ids
        scraped_ids -= refresh_ids

    # Filter tournament URLs to only those not already scraped
    def extract_id_from_url(url):
        return url.rstrip("/").split("/")[-1]

    if args.full:
        tournament_urls_to_scrape = tournament_urls
    else:
        tournament_urls_to_scrape = [url for url in tournament_urls if extract_id_from_url(url) not in scraped_ids]
        if not args.recheck_empty:
            settled_cutoff = today - pd.Timedelta(days=max(args.refresh_recent_days, 14))
            known_before = datetime.now(timezone.utc) - timedelta(days=7)
            settled = [
                url for url in tournament_urls_to_scrape
                if not (args.refresh_team_events and extract_id_from_url(url) in team_ids)
                and is_settled_without_matches(
                    metadata_by_id.get(extract_id_from_url(url)),
                    settled_cutoff,
                    known_before,
                )
            ]
            if settled:
                settled_set = set(settled)
                tournament_urls_to_scrape = [url for url in tournament_urls_to_scrape if url not in settled_set]
                logging.info(
                    "Skipping %s finished tournaments that have never had player matches (use --recheck-empty to include them).",
                    len(settled),
                )

    num_skipped = len(tournament_urls) - len(tournament_urls_to_scrape)
    logging.info(f"Skipping {num_skipped} tournaments already scraped out of {len(tournament_urls)} total. {len(tournament_urls_to_scrape)} left to scrape.")

    if not tournament_urls_to_scrape:
        logging.info("No new tournaments to scrape.")
        return

    live_updates: Dict[str, Tuple[Dict[str, str], List[Dict[str, str]]]] = {}
    team_rows: List[Dict[str, Any]] = []
    standings: Dict[str, List[Dict[str, str]]] = {}
    df = get_tournament_matches(
        tournament_urls_to_scrape,
        existing_stage_ids=set(),
        max_workers=args.workers,
        metadata_by_id=metadata_by_id,
        stages_by_id=stages_by_id,
        live_updates=live_updates,
        team_match_rows=team_rows,
        known_team_matches=known_team_matches_from(existing_team_df, existing_df),
        force_live_ids=team_ids if args.refresh_team_events else set(),
        standings_out=standings,
        stored_team_games=stored_team_games_from(existing_df),
    )
    team_df = build_team_matches_frame(team_rows)
    logging.info(f"Total matches scraped: {len(df)}")
    logging.info(f"Team matches scraped: {len(team_df)}")

    all_stages = dict(stages_by_id)
    all_stages.update({tid: stages for tid, (_, stages) in live_updates.items() if stages})

    if output_file.exists() and not args.full:
        refreshed_ids = (
            set(id_strings(df["TournamentID"]).dropna().unique())
            | set(id_strings(team_df["TournamentID"]).dropna().unique())
        ) & refresh_ids
        if refreshed_ids:
            logging.info("Replacing existing rows for %s refreshed tournaments.", len(refreshed_ids))
        combined_df = drop_duplicate_matches(merge_refreshed(existing_df, df, refreshed_ids))
        combined_team_df = build_team_matches_frame(
            merge_refreshed(existing_team_df, team_df, refreshed_ids).to_dict('records')
        )
    else:
        combined_df = df
        combined_team_df = team_df

    fill_stage_names(combined_df, all_stages).to_parquet(output_file, index=False)
    logging.info(f"Saved {len(combined_df)} matches to {output_file}")
    combined_team_df.to_parquet(TEAM_MATCHES_FILE, index=False)
    logging.info(f"Saved {len(combined_team_df)} team matches to {TEAM_MATCHES_FILE}")

    save_live_updates(live_updates, metadata_by_id, stages_by_id)
    if standings:
        tournament_metadata.upsert_final_standings_csv(
            FINAL_STANDINGS_FILE, [row for rows in standings.values() for row in rows]
        )
        logging.info("Updated final standings for %s tournaments.", len(standings))

# Main execution
if __name__ == "__main__":
    main()
