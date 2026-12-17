import csv
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional

from lxml import etree
from lxml import html as lxml_html

METADATA_FIELDS = [
    "TournamentID",
    "Name",
    "Type",
    "Status",
    "Level",
    "SWRMultiplier",
    "Country",
    "City",
    "Address",
    "Date",
    "EndDate",
    "StartTime",
    "RegistrationStart",
    "RegistrationEnd",
    "Participants",
    "MaxParticipants",
    "Email",
    "PhoneNumber",
    "DetailURL",
    "ExtraMetadataJson",
    "ScrapedAt",
]

STAGE_FIELDS = [
    "TournamentID",
    "StageID",
    "StageSequence",
    "StageURL",
    "StageName",
]

FINAL_STANDINGS_FIELDS = [
    "TournamentID",
    "Place",
    "TeamID",
    "PlayerID",
    "Name",
    "Country",
    "City",
    "StageName",
]

INFO_FIELD_MAP = {
    "Tournament type": "Type",
    "Status": "Status",
    "Level of tournament": "Level",
    "Country": "Country",
    "City": "City",
    "Address": "Address",
    "Date of the tournament": "Date",
    "Date of the end of the tournament": "EndDate",
    "Time of the start": "StartTime",
    "Beginning of the registration": "RegistrationStart",
    "Finishing of the registration": "RegistrationEnd",
    "Participants": "Participants",
    "Max. number of participants": "MaxParticipants",
    "E-mail": "Email",
    "Phone number": "PhoneNumber",
}

DATE_FIELDS = {"Date", "EndDate"}
DATETIME_FIELDS = {"RegistrationStart", "RegistrationEnd"}
INT_FIELDS = {"TournamentID", "Level", "Participants", "MaxParticipants"}
FLOAT_FIELDS = {"SWRMultiplier"}

def extract_tournament_id(url: str) -> str:
    match = re.search(r"/tournament/id/(\d+)/?", url)
    if match:
        return match.group(1)
    return url.rstrip("/").split("/")[-1]

def _first_number(value: str) -> str:
    match = re.search(r"\d+", value or "")
    return match.group(0) if match else ""

def _first_float(value: str) -> str:
    match = re.search(r"\d+(?:[.,]\d+)?", value or "")
    return match.group(0).replace(",", ".") if match else ""

def _format_date(value: str) -> str:
    value = (value or "").strip()
    for fmt in ("%d.%m.%Y", "%d.%m.%y"):
        try:
            return datetime.strptime(value, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return value

def _format_datetime(value: str) -> str:
    value = (value or "").strip()
    for fmt in ("%d.%m.%Y %H:%M", "%d.%m.%Y %H.%M", "%d.%m.%y %H:%M", "%d.%m.%y %H.%M"):
        try:
            return datetime.strptime(value, fmt).strftime("%Y-%m-%d %H:%M")
        except ValueError:
            continue
    return value

def _format_time(value: str) -> str:
    value = (value or "").strip()
    match = re.search(r"(\d{1,2})[:.](\d{2})", value)
    if not match:
        return value
    return f"{int(match.group(1)):02d}:{match.group(2)}"

def normalize_metadata_value(field: str, value: str) -> str:
    value = (value or "").strip()
    if field in DATE_FIELDS:
        return _format_date(value)
    if field in DATETIME_FIELDS:
        return _format_datetime(value)
    if field == "StartTime":
        return _format_time(value)
    if field in INT_FIELDS:
        return _first_number(value)
    if field in FLOAT_FIELDS:
        return _first_float(value)
    return value

# ---------------------------------------------------------------------------
# Tournament pages are parsed with lxml directly. Building a BeautifulSoup tree
# and querying it with CSS selectors cost about 12 ms of CPU per page, which
# held the GIL long enough to slow a full refresh of ~7,000 tournament pages
# by a fifth. The helpers below mirror the BeautifulSoup/soupsieve semantics
# the parsers used before, so the parsed rows are identical. BeautifulSoup
# objects are still accepted (they are converted first).
# ---------------------------------------------------------------------------

def parse_html(text) -> etree._Element:
    """Parse an HTML document (str or bytes) into an lxml tree."""
    try:
        return lxml_html.document_fromstring(text)
    except ValueError:
        # lxml refuses str input that carries an XML encoding declaration.
        if isinstance(text, str):
            return lxml_html.document_fromstring(text.encode("utf-8"))
        raise

def as_lxml(doc):
    """An lxml element for ``doc``: an lxml element, HTML text or a BeautifulSoup object."""
    if isinstance(doc, (str, bytes)):
        return parse_html(doc)
    if isinstance(doc, etree._Element):
        return doc
    # A BeautifulSoup document or tag.
    return parse_html(str(doc))

def _iter_strings(el) -> Iterator[str]:
    # Text nodes in document order, skipping comments (like BeautifulSoup).
    if el.text and isinstance(el.tag, str):
        yield el.text
    for child in el:
        if isinstance(child.tag, str):
            yield from _iter_strings(child)
        if child.tail:
            yield child.tail

def _text(el) -> str:
    """Equivalent of BeautifulSoup's ``tag.get_text()``."""
    return "".join(_iter_strings(el))

def _text_spaced(el) -> str:
    """Equivalent of BeautifulSoup's ``tag.get_text(" ", strip=True)``."""
    return " ".join(s.strip() for s in _iter_strings(el) if s.strip())

def _text_stripped(el) -> str:
    """Equivalent of BeautifulSoup's ``tag.get_text(strip=True)``."""
    return "".join(s.strip() for s in _iter_strings(el) if s.strip())

def _has_class(el, name: str) -> bool:
    return name in (el.get("class") or "").split()

def _descendants(el, tag: str, predicate=None):
    for node in el.iter(tag):
        if node is el:
            continue
        if predicate is None or predicate(node):
            yield node

def _first(iterator):
    return next(iterator, None)

def _child_cells(row) -> list:
    return [cell for cell in row if cell.tag == "td"]

def parse_info_table(root, table_class: str = "iTable") -> Dict[str, str]:
    """Parse SportScorpion key/value info tables into a dictionary."""
    data: Dict[str, str] = {}
    for table in _descendants(root, "table", lambda t: _has_class(t, table_class)):
        for row in _descendants(table, "tr"):
            th = _first(_descendants(row, "th"))
            td = _first(_descendants(row, "td"))
            if th is None or td is None:
                continue
            key = _text_spaced(th)
            value = _text_spaced(td)
            if key:
                data[key] = value
    return data

def parse_tournament_metadata(
    soup,
    detail_url: str,
    fallback_id: Optional[str] = None,
    fallback_name: Optional[str] = None,
) -> Dict[str, str]:
    root = as_lxml(soup)
    info = parse_info_table(root)
    header = _first(_descendants(root, "h1", lambda h: h.get("id") == "header"))
    name = _text_spaced(header) if header is not None else (fallback_name or "")
    tournament_id = fallback_id or extract_tournament_id(detail_url)

    row = {field: "" for field in METADATA_FIELDS}
    row.update({
        "TournamentID": normalize_metadata_value("TournamentID", tournament_id),
        "Name": name,
        "DetailURL": detail_url,
        "ScrapedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })

    extras = {}
    for label, raw_value in info.items():
        field = INFO_FIELD_MAP.get(label)
        if not field and "SWR" in label:
            field = "SWRMultiplier"
        if field:
            row[field] = normalize_metadata_value(field, raw_value)
        else:
            extras[label] = raw_value

    row["ExtraMetadataJson"] = json.dumps(extras, ensure_ascii=False, sort_keys=True) if extras else ""
    return row

def catalog_row_from_metadata(row: Dict[str, str]) -> Dict[str, str]:
    return {
        "ID": row.get("TournamentID", ""),
        "Name": row.get("Name", ""),
        "Type": row.get("Type", ""),
    }

def _stage_name(row, has_sequence_cell: bool) -> str:
    # The stage name is the plain-text cell after the sequence cell. Rows that
    # share a sequence number (rowspan) have no sequence cell of their own.
    cells = _child_cells(row)
    index = 1 if has_sequence_cell else 0
    if len(cells) <= index:
        return ""
    cell = cells[index]
    if _first(_descendants(cell, "a")) is not None:
        return ""
    return _text_spaced(cell)

def _stage_rows(root):
    # CSS: table.stages-table tr (each row once, in document order)
    seen = set()
    for table in _descendants(root, "table", lambda t: _has_class(t, "stages-table")):
        for row in _descendants(table, "tr"):
            if row not in seen:
                seen.add(row)
                yield row

def parse_tournament_stages(soup, tournament_id: str, base_url: str) -> List[Dict[str, str]]:
    root = as_lxml(soup)
    stages = []
    current_stage_sequence = ""

    for row in _stage_rows(root):
        seq_cell = _first(_descendants(row, "td", lambda td: _has_class(td, "stage-gr")))
        if seq_cell is not None:
            current_stage_sequence = _text_stripped(seq_cell)

        # CSS: a:-soup-contains("Schedule and results")
        sched_link = _first(_descendants(row, "a", lambda a: "Schedule and results" in _text(a)))
        if sched_link is None:
            continue

        href = sched_link.get("href", "")
        match = re.search(r"/tournament/stage/(\d+)/matches/?", href)
        if not match:
            continue

        stage_id = match.group(1)
        stages.append({
            "TournamentID": str(tournament_id),
            "StageID": stage_id,
            "StageSequence": current_stage_sequence,
            "StageURL": f"{base_url}{href}?print",
            "StageName": _stage_name(row, seq_cell is not None),
        })

    return stages

def _is_res_table(el) -> bool:
    return el.tag == "table" and _has_class(el, "resTable")

def _final_standings_table(root):
    for subheader in _descendants(root, "div", lambda d: _has_class(d, "subheader")):
        if "Final standings" not in _text_spaced(subheader):
            continue
        # find_next: the first matching element after the subheader's start
        # tag in document order (its own descendants come first).
        table = _first(_descendants(subheader, "table", _is_res_table))
        if table is None:
            table = _first(t for t in subheader.xpath("following::table") if _is_res_table(t))
        if table is not None:
            return table
    return None

PROFILE_LINK_RE = re.compile(r"/(team|user)/id/\d+/")

def parse_final_standings(soup, tournament_id: str) -> List[Dict[str, str]]:
    """
    Parse the "Final standings" table of a tournament page: one row per team
    (team events, /team/id/ links) or player (individual events, /user/id/
    links). The row title names the stage that decided the place.
    """
    table = _final_standings_table(as_lxml(soup))
    if table is None:
        return []

    rows = []
    for tr in _descendants(table, "tr"):
        place_cell = _first(_descendants(tr, "td", lambda td: _has_class(td, "final-place")))
        name_cell = _first(_descendants(tr, "td", lambda td: _has_class(td, "name")))
        if place_cell is None or name_cell is None:
            continue
        # The place is the cell's own text; seed movement arrows are in a span.
        own_text = [place_cell.text or ""] + [child.tail or "" for child in place_cell]
        place = "".join(own_text).strip()
        link = _first(_descendants(name_cell, "a", lambda a: PROFILE_LINK_RE.search(a.get("href") or "")))
        href = link.get("href", "") if link is not None else ""
        team_match = re.search(r"/team/id/(\d+)/", href)
        player_match = re.search(r"/user/id/(\d+)/", href)
        name = _text_spaced(link) if link is not None else _text_spaced(name_cell)

        cells = _child_cells(tr)
        after_name = cells[cells.index(name_cell) + 1:] if name_cell in cells else []
        country = _text_spaced(after_name[0]) if len(after_name) > 0 else ""
        city = _text_spaced(after_name[1]) if len(after_name) > 1 else ""

        rows.append({
            "TournamentID": str(tournament_id),
            "Place": place,
            "TeamID": team_match.group(1) if team_match else "",
            "PlayerID": player_match.group(1) if player_match else "",
            "Name": name,
            "Country": country,
            "City": city,
            "StageName": tr.get("title", "") or "",
        })
    return rows

def read_final_standings_csv(filename: Path) -> List[Dict[str, str]]:
    if not filename.exists():
        return []
    with filename.open("r", encoding="utf-8-sig", newline="") as csvfile:
        reader = csv.DictReader(csvfile)
        return [{field: row.get(field, "") for field in FINAL_STANDINGS_FIELDS} for row in reader]

def upsert_final_standings_csv(filename: Path, rows: Iterable[Dict[str, str]]) -> None:
    """
    Replace the standings of every tournament in ``rows`` and keep the rest.
    Tournaments are kept in descending ID order (newest first), rows in page order.
    """
    incoming = [row for row in rows if row.get("TournamentID")]
    if not incoming:
        return
    incoming_ids = {row["TournamentID"] for row in incoming}
    merged = [
        row for row in read_final_standings_csv(filename)
        if row.get("TournamentID") not in incoming_ids
    ]
    merged.extend(incoming)

    def tournament_key(row):
        value = row.get("TournamentID", "")
        return -int(value) if value.isdigit() else 0

    merged.sort(key=tournament_key)  # stable: keeps page order within a tournament
    filename.parent.mkdir(parents=True, exist_ok=True)
    with filename.open("w", encoding="utf-8", newline="") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=FINAL_STANDINGS_FIELDS, lineterminator="\n")
        writer.writeheader()
        for row in merged:
            writer.writerow({field: row.get(field, "") for field in FINAL_STANDINGS_FIELDS})

def read_metadata_csv(filename: Path) -> List[Dict[str, str]]:
    if not filename.exists():
        return []
    with filename.open("r", encoding="utf-8-sig", newline="") as csvfile:
        reader = csv.DictReader(csvfile)
        return [{field: row.get(field, "") for field in METADATA_FIELDS} for row in reader]

def write_metadata_csv(filename: Path, rows: Iterable[Dict[str, str]]) -> None:
    filename.parent.mkdir(parents=True, exist_ok=True)
    with filename.open("w", encoding="utf-8", newline="") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=METADATA_FIELDS, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, "") for field in METADATA_FIELDS})

def upsert_metadata_csv(filename: Path, rows: Iterable[Dict[str, str]]) -> None:
    incoming = [row for row in rows if row.get("TournamentID")]
    if not incoming:
        return

    existing = read_metadata_csv(filename)
    incoming_by_id = {row["TournamentID"]: row for row in incoming}
    merged = []

    for row in existing:
        replacement = incoming_by_id.pop(row.get("TournamentID", ""), None)
        merged.append(replacement or row)

    merged.extend(incoming_by_id.values())
    write_metadata_csv(filename, merged)

def read_stage_csv(filename: Path) -> List[Dict[str, str]]:
    if not filename.exists():
        return []
    with filename.open("r", encoding="utf-8-sig", newline="") as csvfile:
        reader = csv.DictReader(csvfile)
        return [{field: row.get(field, "") for field in STAGE_FIELDS} for row in reader]

def write_stage_csv(filename: Path, rows: Iterable[Dict[str, str]]) -> None:
    filename.parent.mkdir(parents=True, exist_ok=True)
    with filename.open("w", encoding="utf-8", newline="") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=STAGE_FIELDS, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, "") for field in STAGE_FIELDS})

def upsert_stage_csv(filename: Path, rows: Iterable[Dict[str, str]]) -> None:
    incoming = [row for row in rows if row.get("TournamentID") and row.get("StageID")]
    if not incoming:
        return

    existing = read_stage_csv(filename)
    incoming_tournament_ids = {row["TournamentID"] for row in incoming}
    merged = [
        row for row in existing
        if row.get("TournamentID") not in incoming_tournament_ids
    ]
    merged.extend(incoming)
    write_stage_csv(filename, merged)
