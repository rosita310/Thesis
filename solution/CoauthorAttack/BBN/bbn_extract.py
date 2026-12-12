"""
Builds the BBN corpus for the co-author-editor case study from the front matter
of every publisher in PUBLISHERS, our journals' slice of the DBLP dump
(dblp_extract.py) and further passes over the dump.

    python bbn_extract.py --stage pairs
        Own-journal papers (suspect_papers.csv), their co-authorships, board terms,
        the pre-board control and the people whose full record is needed. The only stage that
        reads the database.
    python bbn_extract.py --stage coauthors
        Dump pass: every publication of those people.
    python bbn_extract.py --stage editor_authors
        Dump pass: authors of every publication of the editors, and the year of
        every publication the coauthors pass found.
    python bbn_extract.py --stage signer_authors
        Dump pass: authors of every publication of the own-journal papers' signers:
        the co-authors' own networks.
    python bbn_extract.py --stage corpus
        Writes bbn/bbn_cs2_corpus.json.
    python bbn_extract.py --stage all

The dump passes are cached; --force redoes them.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import re
import sys
import time
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path

from cs2_config import (BBN_DIR, CLASSES, COAUTHOR_MIN_PUBS, DUMP_PATH, ENV_PATH,
                        JUNIOR_MAX_PUBS, MAX_AUTHORS, OUTSIDE_BANDS, OUTSIDE_CLASSES, PUBLISHERS,
                        REPEATED_MIN, REPORTS_DIR)
from dblp_extract import (
    PROGRESS_EVERY, P_SIG_CREATOR, P_SIG_NAME, P_SIG_ORDINAL,
    P_SIG_PUBLICATION, P_YEAR, SIG_PREDS, TABLE_BOARD, TABLE_ISSUES, as_bool, connect,
    index_dblp_issues, is_cached, load_mapping, load_publishers, match_issue, open_dump,
    parse_triple, pct, predicate_of, read_csv, write_csv,
)

REC_PREFIX = "https://dblp.org/rec/"
PID_PREFIX = "https://dblp.org/pid/"
JOURNAL_KIND = "journals"


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------

def base_name(name: str) -> str:
    """'Yang Liu 0001' -> 'Yang Liu'."""
    parts = (name or "").rsplit(" ", 1)
    if len(parts) == 2 and parts[1].isdigit() and len(parts[1]) == 4:
        return parts[0]
    return name or ""


def person_id(pid: str, name: str) -> str:
    """Identity key: the DBLP PID where DBLP has one, else the printed base name."""
    return (pid or "").strip() or base_name((name or "").strip())


def name_key(name: str) -> str:
    """A name for matching: base name, lower case, without accents or punctuation.

    'W. R. STONE' -> 'w r stone', 'Jürgen Müller-Lüdke 0001' -> 'jurgen muller ludke'.
    """
    text = unicodedata.normalize("NFKD", base_name(name or "")).encode("ascii", "ignore")
    return " ".join(re.findall(r"[a-z0-9]+", text.decode().lower()))


def initials_match(a: str, b: str) -> bool:
    """Two name keys with the same surname whose first given names agree, where
    one may be an initial: 'w r stone' and 'w ross stone'."""
    a, b = a.split(), b.split()
    if len(a) < 2 or len(b) < 2 or a[-1] != b[-1]:
        return False
    x, y = a[0], b[0]
    return x == y or (len(x) == 1 and y.startswith(x)) or (len(y) == 1 and x.startswith(y))


class PeopleIndex:
    """The people behind the signatures, to tell whether an initialled name
    such as 'c douligeris' can stand for only one of them."""

    def __init__(self, signatures=()):
        self.by_surname = defaultdict(set)
        for s in signatures:
            key = name_key(s["name"])
            if key:
                self.by_surname[key.split()[-1]].add((key, person_id(s["pid"], s["name"])))
        self._cache: dict[str, bool] = {}

    def is_unique(self, key: str) -> bool:
        """True if exactly one person has this name key or one it initials_match."""
        if key not in self._cache:
            people = {pid for k, pid in self.by_surname.get(key.split()[-1], ())
                      if k == key or initials_match(key, k)}
            self._cache[key] = len(people) == 1
        return self._cache[key]


class BoardIndex:
    """The names on a board, to look up a signer's name in."""

    def __init__(self, names=(), people: PeopleIndex | None = None):
        self.keys = {name_key(n) for n in names} - {""}
        self.people = people
        self.by_surname = defaultdict(list)
        for key in sorted(self.keys):
            self.by_surname[key.split()[-1]].append(key)

    def match(self, name) -> str | None:
        """The board key this name matches: the same key, else the one key that
        initials_match it. A match that rests on an initial also needs the board
        key to fit only one person in `people`, when given. None otherwise."""
        key = name_key(name)
        if not key or key in self.keys:
            return key or None
        hits = [k for k in self.by_surname.get(key.split()[-1], ()) if initials_match(k, key)]
        if len(hits) != 1:
            return None
        hit = hits[0]
        if self.people and hit.split()[0] != key.split()[0] and not self.people.is_unique(hit):
            return None
        return hit


def venue_of(rec_uri: str) -> tuple[str, str]:
    """'https://dblp.org/rec/conf/sigmod/Abc23' -> ('conf', 'sigmod')."""
    if not rec_uri.startswith(REC_PREFIX):
        return "", ""
    parts = rec_uri[len(REC_PREFIX):].split("/")
    if len(parts) < 2:
        return "", ""
    return parts[0], parts[1]


def is_inside(rec_uri: str, inside_keys: set[str]) -> bool:
    """True if this publication is in one of the given DBLP journal keys."""
    kind, key = venue_of(rec_uri)
    return kind == JOURNAL_KIND and key in inside_keys


def career_stage(n_pubs: int) -> str:
    """The co-author's career stage."""
    return "junior" if n_pubs <= JUNIOR_MAX_PUBS else "established"


def band_of(n: int, edges) -> int:
    """Index of the band `n` falls in, given ascending inclusive upper edges."""
    for i, hi in enumerate(edges):
        if n <= hi:
            return i
    return len(edges)


def classify(n_outside: int, n_inside: int, repeated_min: int = REPEATED_MIN) -> str:
    """The collaboration class t of one co-authorship, strongest evidence first."""
    if n_outside > 0:
        return OUTSIDE_CLASSES[band_of(n_outside, OUTSIDE_BANDS)]
    return "repeated" if n_inside >= repeated_min else "single"


def issue_year(articles: list[dict]) -> str:
    """The year of a matched DBLP issue: the earliest year its articles carry."""
    years = sorted(a["year"] for a in articles if a.get("year"))
    return years[0] if years else ""


def paper_loads(coauthor_ids: list[str]) -> dict[str, float]:
    """One paper carries load 1, split over its co-authors."""
    unique = list(dict.fromkeys(cid for cid in coauthor_ids if cid))
    if not unique:
        return {}
    share = 1.0 / len(unique)
    return {cid: share for cid in unique}


def publications_of(path) -> dict[str, set[str]]:
    """person -> the publications a dump pass found for them (pid_publications.csv)."""
    pubs_of = defaultdict(set)
    for row in read_csv(path):
        pubs_of[row["person_id"]].add(row["rec_key"])
    return pubs_of


# ---------------------------------------------------------------------------
# The co-author's single habit, from their own collaboration network
# ---------------------------------------------------------------------------

def read_authors(path) -> dict[str, list[str]]:
    """publication -> its author ids, from an author-list CSV (rec_key, person_id)."""
    authors_of = defaultdict(list)
    with open(path, encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            authors_of[row["rec_key"]].append(row["person_id"])
    return authors_of


def counted_authors(ids) -> set:
    """The distinct authors of a publication the networks count: empty when it has
    fewer than two, or more than MAX_AUTHORS."""
    ids = set(ids)
    return ids if 2 <= len(ids) <= MAX_AUTHORS else set()


def networks_from(authors_of: dict, wanted: set, with_venues=False) -> tuple[dict, dict]:
    """person -> collaborator -> publications shared, and -> the venues they were in.

    Only the `wanted` people get a network. Without `with_venues` the second dict
    is empty.
    """
    depth = defaultdict(lambda: defaultdict(int))
    spread = defaultdict(lambda: defaultdict(set))
    for rec_key, ids in authors_of.items():
        ids = counted_authors(ids)
        focal = ids & wanted
        if not focal:
            continue
        venue = venue_of(rec_key) if with_venues else None
        for a in focal:
            da = depth[a]
            for b in ids:
                if b != a:
                    da[b] += 1
            if with_venues:
                sa = spread[a]
                for b in ids:
                    if b != a:
                        sa[b].add(venue)
    return depth, spread


def collaboration_networks(path, wanted: set, with_venues=False) -> tuple[dict, dict]:
    """networks_from over the author lists in `path`."""
    return networks_from(read_authors(path), wanted, with_venues)


def trace_key(editor_id: str, journal: str, coauthor_id: str) -> str:
    """The id of the co-authorship of one (editor, journal, co-author)."""
    return f"{editor_id}||{journal}||{coauthor_id}"


def trace_papers(rows) -> dict[str, set]:
    """co-authorship id -> its own-journal papers."""
    papers = defaultdict(set)
    for row in rows:
        papers[trace_key(row["editor_id"], row["journal"], row["coauthor_id"])].add(
            row["rec_key"])
    return papers


def habit_counts(coauthor_id, editor_id, collaborators: dict, own_papers,
               authors_of: dict) -> tuple[int, int]:
    """(n_A, k_A): the co-author's collaborators, and those with whom they share exactly
    one publication, without the editor and without what `own_papers` add.
    `collaborators` is the co-author's network from networks_from."""
    taken_out = Counter()
    for rec in own_papers:
        ids = counted_authors(authors_of.get(rec, ()))
        if coauthor_id in ids:
            taken_out.update(ids - {coauthor_id})
    n = k = 0
    for other, shared in collaborators.items():
        left = shared - taken_out[other]
        if other == editor_id or left <= 0:
            continue
        n += 1
        k += left == 1
    return n, k


def annotate_habits(traces: dict, papers: dict, depth: dict, authors_of: dict) -> None:
    """Add `n_collaborators` and `n_single_collaborators` (habit_counts) to every
    co-authorship; `papers` comes from trace_papers."""
    for trace_id, trace in traces.items():
        trace["n_collaborators"], trace["n_single_collaborators"] = habit_counts(
            trace["coauthor_id"], trace["editor_id"], depth.get(trace["coauthor_id"], {}),
            papers.get(trace_id, ()), authors_of)


# ---------------------------------------------------------------------------
# Stage: pairs  (DB + cached DBLP extract; no dump reading)
# ---------------------------------------------------------------------------

FRONT_MATTER_RE = re.compile(
    r"^\s*("
    r"editorial|guest editorial|introduction|foreword|preface|prologue|"
    r"welcome|letter from|message from|note from|in this issue|from the editor|"
    r"editor's note|editors' note|special issue|special section|"
    r"erratum|corrigendum|retraction|acknowledg|in memoriam|obituary|"
    r"report on|reviewers|call for papers|corrections? to\b|correction:|"
    r"\d{4} index|table of contents|information for authors|\["
    r")", re.I)


def is_front_matter(title) -> bool:
    """True if the title looks like a front-matter piece, else False."""
    return bool(FRONT_MATTER_RE.match(title or ""))


# The column that, with the issue label, identifies an issue of each publisher.
PERIOD_COLUMN = {"acm": "volume_label", "ieee": "year"}


def read_front_matter(db) -> tuple[list, dict, dict]:
    """The front-matter issues of every publisher, the board of each, and every
    board name per journal. An issue carries its `publisher` and `period`."""
    issues, per_issue, per_journal = [], defaultdict(set), defaultdict(set)
    for publisher in PUBLISHERS:
        if not db.schema_exists(publisher):
            logging.warning(f"No schema `{publisher}`; its front matter is left out.")
            continue
        period = PERIOD_COLUMN[publisher]
        for issue in db.execute_query_result(
                f'SELECT * FROM "{publisher}"."{TABLE_ISSUES}"'):
            issues.append({**issue, "publisher": publisher, "period": str(issue[period])})
        for row in db.execute_query_result(f"""
                SELECT journal_name, {period}::text AS period, issue_label, name
                FROM "{publisher}"."{TABLE_BOARD}" WHERE name IS NOT NULL"""):
            name = (row["name"] or "").strip()
            if not name:
                continue
            per_issue[(row["journal_name"], row["period"], row["issue_label"])].add(name)
            per_journal[row["journal_name"]].add(name)
    return issues, per_issue, per_journal


def dated_issues(issues, mapping, issue_index, board_of_issue, stats=None):
    """(journal, year, board, articles) per DBLP issue that a front-matter issue
    with a board maps to. Front-matter issues mapping to the same DBLP issue (the
    parts of one issue) are merged, with their boards united. `stats` counts per
    publisher how many front-matter issues were matched."""
    stats = Counter() if stats is None else stats
    merged = {}
    for issue in issues:
        journal, publisher = issue["journal_name"], issue["publisher"]
        stats[(publisher, "issues")] += 1
        keys = mapping.get(journal, [])
        hit = match_issue(issue, keys, issue_index) if keys else None
        if not hit:
            continue
        board = board_of_issue.get((journal, issue["period"], issue["issue_label"]), set())
        if not board:
            continue
        stats[(publisher, "matched")] += 1
        entry = merged.setdefault(hit[1:5], (journal, set(), hit[-1]))
        entry[1].update(board)
    for journal, board, articles in merged.values():
        yield journal, issue_year(articles), board, articles


def coauthorship_rows(article, sigs, ed_id, ed_name, journal, group, year,
                      board: BoardIndex, front_matter: int) -> list[dict]:
    """One row per distinct co-author of `ed_id` on this article, with their share of the load."""
    coauthors = [s for s in sigs if person_id(s["pid"], s["name"]) != ed_id]
    loads = paper_loads([person_id(s["pid"], s["name"]) for s in coauthors])
    rows, seen = [], set()
    for sig in coauthors:
        cid = person_id(sig["pid"], sig["name"])
        if cid in seen or cid not in loads:
            continue
        seen.add(cid)
        co_name = base_name(sig["name"])
        rows.append({
            "rec_key": article["rec_key"], "journal": journal,
            "year": year, "group": group,
            "editor_id": ed_id, "editor_name": ed_name,
            "coauthor_id": cid, "coauthor_name": co_name,
            "load": round(loads[cid], 6),
            "front_matter": front_matter,
            "coauthor_on_board": int(board.match(sig["name"]) is not None),
        })
    return rows


class PairsCollector:
    """What the pairs stage learns, issue by issue, from the dated front matter.

    An editor is any signer of an article whose name matches a name on the
    board of that article's own issue (BoardIndex.match).
    """

    def __init__(self, board_of_journal, people: PeopleIndex | None = None):
        self.people = people
        self.board_of_journal = {j: BoardIndex(names, people)
                                 for j, names in board_of_journal.items()}
        self.papers: list[dict] = []          # one row per (suspect paper x editor)
        self.rows: list[dict] = []            # suspect co-authorship rows
        self.term_years = defaultdict(list)        # (journal, editor id) -> issue years
        self.term_names = defaultdict(Counter)     # (journal, editor id) -> DBLP names
        self.term_keys = defaultdict(Counter)      # (journal, editor id) -> board name keys
        self.board_years = defaultdict(list)       # (journal, board name key) -> roster years
        self.identities_of_name = defaultdict(set)
        self.n_no_pid = 0

    def add_issue(self, journal, year, board, articles, authors_of) -> None:
        index = BoardIndex(board, self.people)
        # Keyed by name: a board member who never signed anything has no PID.
        if year:
            for key in index.keys:
                self.board_years[(journal, key)].append(year)
        for article in articles:
            sigs = authors_of.get(article["rec_key"], [])
            on_board = {}
            for s in sigs:
                key = index.match(s["name"])
                if key:
                    on_board.setdefault(person_id(s["pid"], s["name"]), (s, key))
            for editor_sig, key in on_board.values():
                self.add_paper(article, sigs, editor_sig, journal, year, key)

    def add_paper(self, article, sigs, editor_sig, journal, year, board_key="") -> None:
        ed_name = base_name(editor_sig["name"])
        ed_id = person_id(editor_sig["pid"], ed_name)
        if not editor_sig["pid"]:
            self.n_no_pid += 1
        self.identities_of_name[ed_name].add(ed_id)
        self.term_years[(journal, ed_id)].append(year)
        self.term_names[(journal, ed_id)][ed_name] += 1
        self.term_keys[(journal, ed_id)][board_key or name_key(ed_name)] += 1

        front_matter = int(is_front_matter(article.get("title")))
        rows = coauthorship_rows(article, sigs, ed_id, ed_name, journal, "suspect",
                                 article["year"] or year,
                                 self.board_of_journal.get(journal, BoardIndex()), front_matter)
        self.rows += rows
        self.papers.append({
            "rec_key": article["rec_key"], "journal": journal,
            "dblp_key": article["journal_key"], "volume": article["volume"],
            "issue": article["issue"], "year": article["year"] or year,
            "editor_id": ed_id, "editor_name": ed_name,
            "n_coauthors": len(rows),
            "front_matter": front_matter,
        })


def board_terms(term_years, term_names, term_keys, board_years) -> list[dict]:
    """A board term row per (journal, editor), with their window on that board.

    The window comes from the roster, or from the years the editor published
    when the name is on no dated issue.
    """
    rows = []
    for (journal, ed_id), years in term_years.items():
        name = term_names[(journal, ed_id)].most_common(1)[0][0]
        key = term_keys[(journal, ed_id)].most_common(1)[0][0]
        published = sorted(y for y in years if y)
        roster = sorted(board_years.get((journal, key), []))
        known = roster or published
        rows.append({
            "journal": journal, "editor_id": ed_id, "editor_name": name,
            "first_board_year": known[0] if known else "",
            "last_board_year": known[-1] if known else "",
            "n_board_issues": len(roster),
            "n_board_issues_with_a_paper": len(published),
            "first_paper_year": published[0] if published else "",
            "roster_window": int(bool(roster)),
        })
    return rows


def control_coauthorships(terms, articles_of_person, authors_of, mapping,
                          board_of_journal) -> tuple[list[dict], int]:
    """The within-editor control: same journal, before the editor joined its board."""
    rows, n_papers = [], 0
    for t in terms:
        first = t["first_board_year"]
        if not first:
            continue
        journal, ed_id, ed_name = t["journal"], t["editor_id"], t["editor_name"]
        inside_keys = set(mapping.get(journal, []))
        for article in articles_of_person.get(ed_id, []):
            if article["journal_key"] not in inside_keys:
                continue
            if not article["year"] or article["year"] >= first:
                continue
            n_papers += 1
            rows += coauthorship_rows(
                article, authors_of.get(article["rec_key"], []), ed_id, ed_name,
                journal, "control", article["year"],
                board_of_journal.get(journal, BoardIndex()),
                int(is_front_matter(article.get("title"))))
    return rows, n_papers


def print_pairs_summary(pairs: PairsCollector, control_rows, terms, wanted,
                        n_control_papers, issue_stats) -> None:
    n_solo = sum(1 for p in pairs.papers if p["n_coauthors"] == 0)
    editors = {p["editor_id"] for p in pairs.papers}
    ambiguous = [n for n, ids in pairs.identities_of_name.items() if len(ids) > 1]
    from_roster = sum(1 for t in terms if t["roster_window"])
    later = sum(1 for t in terms if t["first_paper_year"] and t["first_board_year"]
                and t["first_paper_year"] > t["first_board_year"])

    for publisher in sorted({p for p, _ in issue_stats}):
        n, hit = issue_stats[(publisher, "issues")], issue_stats[(publisher, "matched")]
        print(f"  {publisher} front-matter issues matched to DBLP "
              f"{hit:>6} of {n} ({pct(hit, n)})")
    print(f"\n  suspect papers (paper x editor)     {len(pairs.papers):>7}")
    print(f"  ...solo (no co-author, no node)     {n_solo:>7}  "
          f"({pct(n_solo, len(pairs.papers))})")
    print(f"  suspect co-authorship rows          {len(pairs.rows):>7}")
    print(f"  distinct editors                    {len(editors):>7}")
    print(f"  ...whose name maps to >1 identity   {len(ambiguous):>7}  "
          f"(the homonyms DBLP does split)")
    print(f"  ...signatures with no DBLP PID      {pairs.n_no_pid:>7}  "
          f"(identity falls back to the name)")
    print(f"  control papers (pre-board, same j)  {n_control_papers:>7}")
    print(f"  board windows taken from the roster   {from_roster:>7}  "
          f"({pct(from_roster, len(terms))})")
    print(f"  ...where the editor first published later than joining "
          f"{later} ({pct(later, len(terms))})")
    print(f"  control co-authorship rows          {len(control_rows):>7}")
    print(f"  people whose full record is needed  {len(wanted):>7}")
    print("\nNext: --stage coauthors  (the first dump pass)")


def stage_pairs(db, reports_dir: Path, out_dir: Path, mapping_path: Path) -> None:
    extract_dir = reports_dir / "extract"
    if not (extract_dir / "articles.csv").exists():
        sys.exit(f"\nERROR: no cached DBLP extract under {extract_dir}.\n"
                 f"Run the extract first:\n"
                 f"    python dblp_extract.py --stage extract  --out-dir {reports_dir}\n"
                 f"    python dblp_extract.py --stage discover --out-dir {reports_dir}\n"
                 f"    (verify journal_mapping_proposed.csv, save it as journal_mapping.csv)\n")
    articles = read_csv(extract_dir / "articles.csv")
    signatures = read_csv(extract_dir / "signatures.csv")
    mapping = load_mapping(mapping_path)

    authors_of = defaultdict(list)
    for sig in signatures:
        authors_of[sig["rec_key"]].append(sig)
    issue_index = index_dblp_issues(articles, mapping)

    issues, board_of_issue, board_of_journal = read_front_matter(db)
    print(f"\n=== PAIRS: {len(issues)} front-matter issues, "
          f"{len(board_of_journal)} journals with a board ===")

    pairs = PairsCollector(board_of_journal, PeopleIndex(signatures))
    issue_stats = Counter()
    for journal, year, board, arts in dated_issues(issues, mapping, issue_index,
                                                   board_of_issue, issue_stats):
        pairs.add_issue(journal, year, board, arts, authors_of)
    terms = board_terms(pairs.term_years, pairs.term_names, pairs.term_keys,
                        pairs.board_years)

    article_of = {a["rec_key"]: a for a in articles}
    articles_of_person = defaultdict(list)
    for sig in signatures:
        article = article_of.get(sig["rec_key"])
        if article:
            articles_of_person[person_id(sig["pid"], sig["name"])].append(article)
    control_rows, n_control_papers = control_coauthorships(
        terms, articles_of_person, authors_of, mapping, pairs.board_of_journal)

    all_rows = pairs.rows + control_rows
    wanted = sorted({r["editor_id"] for r in all_rows}
                    | {r["coauthor_id"] for r in all_rows}
                    | {p["editor_id"] for p in pairs.papers})

    write_csv(out_dir / "suspect_papers.csv", pairs.papers)
    write_csv(out_dir / "coauthorships.csv", all_rows)
    write_csv(out_dir / "editor_board_terms.csv", terms)
    # Every name on every board, also those who never published there.
    write_csv(out_dir / "board_roster.csv",
              [{"journal": j, "name": n, "first_year": min(v),
                "last_year": max(v), "n_issues": len(v)}
               for (j, n), v in sorted(pairs.board_years.items())])
    write_csv(out_dir / "wanted_pids.csv", [{"person_id": p} for p in wanted])

    print_pairs_summary(pairs, control_rows, terms, wanted, n_control_papers, issue_stats)


# ---------------------------------------------------------------------------
# Stages: coauthors, editor_authors, signer_authors  (one dump pass each)
# ---------------------------------------------------------------------------

KEEP_PREDS = (SIG_PREDS - {P_SIG_ORDINAL}) | {P_SIG_PUBLICATION, P_YEAR}


def scan_signatures(dump: Path, looking_for: str, row_for,
                    years_for: set = frozenset()) -> tuple[list[dict], dict[str, str]]:
    """The dump's author signatures, as `row_for(person, publication)` shapes them,
    and the year of every publication in `years_for` that the dump gives one.

    `row_for` returns the CSV row to keep, or None to drop the signature. With
    `years_for`, every kept row also gets the year of its publication.
    """
    pending: dict[str, dict] = {}
    rows: list[dict] = []
    years: dict[str, str] = {}
    start = time.time()

    print(f"  scanning {dump} for {looking_for} ...")
    with open_dump(dump) as f:
        for i, line in enumerate(f, 1):
            if i % PROGRESS_EVERY == 0:
                print(f"    {i / 1e6:.0f}M lines, {len(rows)} signatures kept, "
                      f"{len(pending)} buffered, {time.time() - start:.0f}s")
            if predicate_of(line) not in KEEP_PREDS:
                continue
            triple = parse_triple(line)
            if triple is None:
                continue
            subject, predicate, obj = triple
            if predicate == P_YEAR:
                if subject in years_for:
                    years[subject] = obj
                continue
            if predicate in SIG_PREDS:
                pending.setdefault(subject, {})[predicate] = obj
                continue
            sig = pending.pop(subject, None)
            if sig is None:
                continue
            row = row_for(person_id(sig.get(P_SIG_CREATOR, ""), sig.get(P_SIG_NAME, "")),
                          obj)
            if row is not None:
                rows.append(row)

    print(f"  done in {time.time() - start:.0f}s: {len(rows)} signatures, "
          f"{len({r['person_id'] for r in rows})} people over "
          f"{len({r['rec_key'] for r in rows})} publications")
    if pending:
        logging.warning(f"{len(pending)} signature nodes never named a publication")
    if years_for:
        for row in rows:
            row["year"] = years.get(row["rec_key"], "")
    return rows, years


def stage_coauthors(out_dir: Path, dump: Path, force: bool) -> None:
    """Every publication of every person the corpus needs a full record for."""
    out_path = out_dir / "pid_publications.csv"
    if is_cached(out_path, force):
        return
    wanted = {r["person_id"] for r in read_csv(out_dir / "wanted_pids.csv")}
    if not wanted:
        sys.exit("\nERROR: wanted_pids.csv is empty. Run --stage pairs first.\n")
    print(f"\n=== COAUTHORS: one pass over the dump for {len(wanted)} people ===")
    rows, _ = scan_signatures(
        dump, f"the signatures of {len(wanted)} people",
        lambda person, rec: {"person_id": person, "rec_key": rec}
        if person in wanted else None)
    write_csv(out_path, rows)
    print("\nNext: --stage editor_authors")


def scan_authors_of(out_path: Path, out_dir: Path, dump: Path, people: set,
                    banner: str, next_stage: str, years_path: Path | None = None) -> None:
    """The full author list of every publication of `people`, from one dump pass.

    With `years_path`, the same pass also writes there the year of every publication
    in pid_publications.csv, and the author rows carry the year.
    """
    records = read_csv(out_dir / "pid_publications.csv")
    pubs = {r["rec_key"] for r in records if r["person_id"] in people}
    if not pubs:
        sys.exit("\nERROR: no publications for any of them. Run --stage coauthors first.\n")
    dated = {r["rec_key"] for r in records} if years_path else frozenset()
    del records
    print(f"\n=== {banner}: one pass over the dump for the {len(pubs)} publications "
          f"of {len(people)} people ===")
    rows, years = scan_signatures(
        dump, f"the authors of {len(pubs)} publications",
        lambda person, rec: {"rec_key": rec, "person_id": person}
        if rec in pubs else None,
        years_for=dated)
    write_csv(out_path, rows)
    if years_path:
        print(f"  {len(years)} of {len(dated)} publications have a year")
        write_csv(years_path, [{"rec_key": rec, "year": year}
                               for rec, year in sorted(years.items())])
    print(f"\nNext: --stage {next_stage}")


def stage_editor_authors(out_dir: Path, dump: Path, force: bool) -> None:
    """The full author list and the year of every publication an editor signed, and the year of every publication of the editors and co-authors."""
    out_path = out_dir / "editor_pub_authors.csv"
    years_path = out_dir / "publication_years.csv"
    if is_cached(out_path, force) and is_cached(years_path, force):
        return
    editors = {r["editor_id"] for r in read_csv(out_dir / "suspect_papers.csv")}
    if not editors:
        sys.exit("\nERROR: suspect_papers.csv is empty. Run --stage pairs first.\n")
    scan_authors_of(out_path, out_dir, dump, editors, "EDITOR AUTHORS", "signer_authors",
                    years_path=years_path)


def stage_signer_authors(out_dir: Path, reports_dir: Path, dump: Path, force: bool) -> None:
    """The full author list of every publication of every signer of an own-journal paper."""
    out_path = out_dir / "signer_pub_authors.csv"
    if is_cached(out_path, force):
        return
    suspects = {r["rec_key"] for r in read_csv(out_dir / "suspect_papers.csv")
                if not as_bool(r.get("front_matter"))}
    signers = {person_id(s["pid"], s["name"])
               for s in read_csv(reports_dir / "extract" / "signatures.csv")
               if s["rec_key"] in suspects}
    scan_authors_of(out_path, out_dir, dump, signers, "SIGNER AUTHORS", "corpus")


# ---------------------------------------------------------------------------
# Stage: corpus
# ---------------------------------------------------------------------------

def inout_points(editor_id: str, seats: dict, pubs, mapping, authors_of_pub,
                 year_of: dict) -> list:
    """The in/out gate: one (x, y) point per year the editor sits on a board.

    `seats` maps each journal to the editor's (first, last) board year there. In a
    year, x counts the co-authors on the editor's publications in the journals whose
    board they sit on that year, and y the co-authors on their other publications of
    that year. A journal without a DBLP key is left out.
    """
    keys_of = {j: set(mapping.get(j, [])) for j in seats}
    inside, outside = defaultdict(set), defaultdict(set)
    for rec in pubs:
        year = year_of.get(rec, "")
        if not year:
            continue
        year = int(year)
        on_board = [j for j, (first, last) in seats.items()
                    if first <= year <= last and keys_of[j]]
        if not on_board:
            continue
        here = any(is_inside(rec, keys_of[j]) for j in on_board)
        (inside if here else outside)[year].update(authors_of_pub.get(rec, ()))
    return [{"year": year, "x": len(inside[year] - {editor_id}),
             "y": len(outside[year] - {editor_id})}
            for year in sorted(set(inside) | set(outside))]


def exclusion(entry, coauthor_pubs, min_pubs=COAUTHOR_MIN_PUBS) -> str:
    """Why this co-authorship is excluded from the evidence, or "" if it is not.

    board_member  the co-author sits on the same board.
    front_matter  every paper the pair shares is front matter.
    short_record  the co-author has fewer than `min_pubs` publications.
    """
    if entry["on_board"]:
        return "board_member"
    if entry["n_papers"] and entry["n_front_matter"] == entry["n_papers"]:
        return "front_matter"
    if coauthor_pubs < min_pubs:
        return "short_record"
    return ""


def first_year(recs, year_of) -> int | None:
    """The earliest year of `recs`, or None if none of them has one."""
    return min((int(year_of[r]) for r in recs if year_of.get(r)), default=None)


def pubs_before(pubs, shared, year_of) -> int:
    """The co-author's publications from years before their first publication with
    the editor. Without a dated shared publication, the whole record counts."""
    first = first_year(shared, year_of)
    if first is None:
        return len(pubs)
    return sum(1 for r in pubs if year_of.get(r) and int(year_of[r]) < first)


def build_traces(rows, pubs_of, mapping, controlled_of, repeated_min=REPEATED_MIN,
                publisher_of=None, year_of=None):
    """One co-authorship per (editor, journal, co-author), with its paper count w_i, class,
    career stage and first year. The career stage counts the co-author's publications
    before the first one with the editor (`year_of`: publication -> year)."""
    publisher_of = publisher_of or {}
    year_of = year_of or {}
    grouped = defaultdict(lambda: {"paper_count": 0.0, "n_papers": 0, "rec_keys": [],
                                   "years": {}, "n_front_matter": 0, "on_board": False})
    labels: dict[str, str] = {}
    for row in rows:
        key = (row["editor_id"], row["journal"], row["coauthor_id"])
        entry = grouped[key]
        entry["paper_count"] += float(row["load"])
        entry["n_papers"] += 1
        entry["rec_keys"].append(row["rec_key"])
        entry["years"][row["rec_key"]] = row.get("year", "")
        entry["n_front_matter"] += as_bool(row.get("front_matter"))
        entry["on_board"] = entry["on_board"] or as_bool(row.get("coauthor_on_board"))
        labels[row["coauthor_id"]] = row["coauthor_name"]

    traces = {}
    for (ed_id, journal, co_id), entry in grouped.items():
        inside_keys = set(mapping.get(journal, []))
        # The own-journal papers are unioned in, in case the dump pass missed a signature.
        shared = (pubs_of.get(ed_id, set()) & pubs_of.get(co_id, set())) | set(entry["rec_keys"])
        inside = {r for r in shared if is_inside(r, inside_keys)}
        outside = shared - inside
        # Strict reading: venues the editor also edits do not count as outside.
        controlled = controlled_of.get(ed_id, set()) - inside_keys
        outside_strict = {r for r in outside if not is_inside(r, controlled)}
        trace_id = trace_key(ed_id, journal, co_id)
        n_pubs = len(pubs_of.get(co_id, set()))
        n_before = pubs_before(pubs_of.get(co_id, set()), shared, year_of)
        first = first_year(shared, year_of) or first_year(entry["rec_keys"], entry["years"])
        traces[trace_id] = {
            "editor_id": ed_id, "journal": journal,
            "publisher": publisher_of.get(journal, ""), "coauthor_id": co_id,
            "coauthor_name": labels.get(co_id, co_id),
            "paper_count": round(entry["paper_count"], 6),
            "n_shared_own_journal": entry["n_papers"],
            "n_shared_inside": len(inside), "n_shared_outside": len(outside),
            "n_shared_outside_strict": len(outside_strict),
            "coauthor_pubs": n_pubs, "coauthor_pubs_before": n_before,
            "career_stage": career_stage(n_before),
            "first_year": first,
            "collab_class": classify(len(outside), len(inside), repeated_min),
            "n_front_matter": entry["n_front_matter"],
            "coauthor_on_board": entry["on_board"],
            "exclusion": exclusion(entry, n_pubs),
            # filled by annotate_habits, which needs the networks; None without them
            "n_collaborators": None, "n_single_collaborators": None,
        }
    return traces


def baseline_counts(traces) -> dict:
    """counts[journal][career_stage][class]: the paper count behind the baseline
    distribution, with the journal's publisher."""
    counts = defaultdict(lambda: defaultdict(lambda: defaultdict(float)))
    publisher = {}
    for trace in traces.values():
        counts[trace["journal"]][trace["career_stage"]][trace["collab_class"]] += (
            trace["paper_count"])
        publisher[trace["journal"]] = trace.get("publisher", "")
    return {
        journal: {
            "publisher": publisher[journal],
            "baseline_counts": {stage: {s: round(bins.get(s, 0.0), 6) for s in CLASSES}
                                for stage, bins in by_stage.items()},
        }
        for journal, by_stage in counts.items()
    }


def index_by_editor(traces) -> dict:
    """editor id -> the ids of that editor's co-authorships."""
    index = defaultdict(list)
    for trace_id, trace in traces.items():
        index[trace["editor_id"]].append(trace_id)
    return index


def editor_diagnostics(editor_index, labels, papers, pubs_of, mapping,
                       authors_of_pub, year_of, windows) -> dict:
    """Per editor: what they published, where, and their in/out gate points.

    `inout_points` is None when --stage editor_authors has not been run.
    `windows` maps (journal, editor) to the (first, last) board year, for the seats
    in which the editor has an own-journal paper.
    """
    papers_by_editor = defaultdict(list)
    for paper in papers:
        papers_by_editor[paper["editor_id"]].append(paper)
    seats_of = defaultdict(dict)
    for (journal, ed_id), window in windows.items():
        seats_of[ed_id][journal] = window

    per_editor = {}
    for ed_id in sorted(set(editor_index) | set(papers_by_editor)):
        own = papers_by_editor.get(ed_id, [])
        in_journals = {p["journal"] for p in own}
        in_keys = {k for j in in_journals for k in mapping.get(j, [])}
        pubs = pubs_of.get(ed_id, set())
        seats = seats_of.get(ed_id, {})
        per_editor[ed_id] = {
            "name": labels.get(ed_id, ed_id),
            "is_pid": ed_id.startswith(PID_PREFIX),
            "journals": sorted(in_journals),
            "n_own_journal_papers": len(own),
            "n_pubs_outside_journal":
                sum(1 for r in pubs if not is_inside(r, in_keys)),
            "inout_points": (inout_points(ed_id, seats, pubs, mapping, authors_of_pub,
                                          year_of) if authors_of_pub else None),
        }
    return per_editor


def print_corpus_summary(traces, control_traces, excluded, papers,
                         n_editors, n_control_editors) -> None:
    total_paper_count = sum(n["paper_count"] for n in traces.values())
    excluded_paper_count = sum(n["paper_count"] for n in excluded.values())
    n_solo = sum(1 for p in papers if int(p["n_coauthors"]) == 0)
    by_class, paper_count_by_class = Counter(), defaultdict(float)
    for trace in traces.values():
        by_class[trace["collab_class"]] += 1
        paper_count_by_class[trace["collab_class"]] += trace["paper_count"]

    print(f"\n=== CORPUS: {len(traces)} co-authorships over {n_editors} editors ===")
    print(f"  total paper count {total_paper_count:.1f}; with the {excluded_paper_count:.1f} "
          f"excluded added back {total_paper_count + excluded_paper_count:.1f}, against "
          f"{len(papers)} own-journal papers of which {n_solo} solo")
    print(f"  {'class':<12}{'co-auth.':>9}{'share':>9}{'w':>10}{'w share':>9}")
    for t in CLASSES:
        w = paper_count_by_class[t]
        print(f"  {t:<12}{by_class[t]:>9}{pct(by_class[t], len(traces)):>9}"
              f"{w:>10.1f}{pct(w, total_paper_count):>9}")
    junior = sum(n["paper_count"] for n in traces.values() if n["career_stage"] == "junior")
    junior_today = sum(n["paper_count"] for n in traces.values()
                       if career_stage(n["coauthor_pubs"]) == "junior")
    print(f"  junior co-authors (at most {JUNIOR_MAX_PUBS} publications before the first "
          f"with the editor) {pct(junior, total_paper_count)} of the paper count, on their record "
          f"today {pct(junior_today, total_paper_count)}")
    print(f"  control co-authorships (pre-board) {len(control_traces)} over "
          f"{n_control_editors} editors")
    print(f"  excluded before scoring     {len(excluded)} co-authorships, paper count "
          f"{excluded_paper_count:.1f} "
          f"({pct(excluded_paper_count, excluded_paper_count + total_paper_count)} of what was "
          f"extracted); "
          f"bbn_report.py breaks this down by reason")


def warn_missing(path: Path, needed_for: str, stage: str) -> None:
    logging.warning(f"{path.name} not found -- {needed_for} will be unavailable. "
                    f"Run --stage {stage}.")


def stage_corpus(out_dir: Path, mapping_path: Path) -> None:
    mapping = load_mapping(mapping_path)
    publisher_of = load_publishers(mapping_path)
    rows = read_csv(out_dir / "coauthorships.csv")
    papers = read_csv(out_dir / "suspect_papers.csv")
    terms = read_csv(out_dir / "editor_board_terms.csv")
    pubs_of = publications_of(out_dir / "pid_publications.csv")
    years_path = out_dir / "publication_years.csv"
    if not years_path.exists():
        sys.exit(f"\nERROR: {years_path.name} not found. Run --stage editor_authors "
                 "--force.\n")
    pub_year = {row["rec_key"]: row["year"] for row in read_csv(years_path)}

    authors_path = out_dir / "editor_pub_authors.csv"
    authors_of_pub, year_of = defaultdict(set), {}
    if authors_path.exists():
        for row in read_csv(authors_path):
            if "year" not in row:
                sys.exit(f"\nERROR: {authors_path.name} predates the year column. "
                         "Run --stage editor_authors --force.\n")
            authors_of_pub[row["rec_key"]].add(row["person_id"])
            year_of[row["rec_key"]] = row["year"]
    else:
        warn_missing(authors_path, "the in/out co-author gate", "editor_authors")

    windows = {(row["journal"], row["editor_id"]):
               (int(row["first_board_year"]), int(row["last_board_year"]))
               for row in terms if row["first_board_year"] and row["last_board_year"]}

    # The journals each editor sits on a board of.
    controlled_of = defaultdict(set)
    for row in terms:
        controlled_of[row["editor_id"]].update(mapping.get(row["journal"], []))

    own_journal_rows = [r for r in rows if r["group"] == "suspect"]
    control_rows = [r for r in rows if r["group"] == "control"]
    traces = build_traces(own_journal_rows, pubs_of, mapping, controlled_of,
                        publisher_of=publisher_of, year_of=pub_year)
    control_traces = build_traces(control_rows, pubs_of, mapping, controlled_of,
                                publisher_of=publisher_of, year_of=pub_year)
    del pub_year

    signer_path = out_dir / "signer_pub_authors.csv"
    if signer_path.exists():
        authors_of = read_authors(signer_path)
        wanted = {n["coauthor_id"] for group in (traces, control_traces)
                  for n in group.values()}
        depth, _ = networks_from(authors_of, wanted)
        annotate_habits(traces, trace_papers(own_journal_rows), depth, authors_of)
        annotate_habits(control_traces, trace_papers(control_rows), depth, authors_of)
        del authors_of, depth
    else:
        warn_missing(signer_path, "the single habit", "signer_authors")

    excluded = {k: v for k, v in traces.items() if v["exclusion"]}
    traces = {k: v for k, v in traces.items() if not v["exclusion"]}
    control_traces = {k: v for k, v in control_traces.items() if not v["exclusion"]}

    editor_index = index_by_editor(traces)
    control_index = index_by_editor(control_traces)

    labels: dict[str, str] = {}
    for row in terms:
        labels.setdefault(row["editor_id"], row["editor_name"])
    for paper in papers:
        labels.setdefault(paper["editor_id"], paper["editor_name"])

    corpus = {
        "model": "cs2_class_with_single_habit",
        "config": {
            "publishers": sorted(set(publisher_of.values())),
            "classes": CLASSES,
            "repeated_min": REPEATED_MIN,
            "split_outside": True,
            "outside_bands": OUTSIDE_BANDS,
            "junior_max_pubs": JUNIOR_MAX_PUBS,
            "coauthor_min_pubs": COAUTHOR_MIN_PUBS,
            "career_stages": ["junior", "established"],
            "max_authors": MAX_AUTHORS,
            "paper_count_rule": "an own-journal paper weighs 1, split over its co-authors",
        },
        "journals": baseline_counts(traces),
        "coauthorships": traces,
        "editor_index": {k: sorted(v) for k, v in editor_index.items()},
        "editor_labels": labels,
        "editors": editor_diagnostics(editor_index, labels, papers, pubs_of,
                                      mapping, authors_of_pub, year_of, windows),
        "control_coauthorships": control_traces,
        "control_index": {k: sorted(v) for k, v in control_index.items()},
        "excluded_coauthorships": excluded,
    }

    out_path = out_dir / "bbn_cs2_corpus.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(corpus, f, ensure_ascii=False, indent=2)

    print_corpus_summary(traces, control_traces, excluded, papers,
                         len(editor_index), len(control_index))
    print(f"\nWrote {out_path}\nNext: python bbn_infer.py")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build the CS2 co-authorship BBN corpus (read-only).")
    parser.add_argument("--stage", required=True,
                        choices=["pairs", "coauthors", "editor_authors",
                                 "signer_authors", "corpus", "all"])
    parser.add_argument("--reports-dir", default=str(REPORTS_DIR),
                        help="dblp_extract.py's --out-dir (holds extract/ and the mapping)")
    parser.add_argument("--out-dir", default=str(BBN_DIR), help="where the BBN files go")
    parser.add_argument("--dump", default=None,
                        help=f"path to the unzipped dblp .nt (default: {DUMP_PATH})")
    parser.add_argument("--env", default=None,
                        help=f"path to the .env with the POSTGRES_* values (default: {ENV_PATH})")
    parser.add_argument("--mapping", default=None,
                        help="verified journal mapping CSV "
                             "(default: <reports-dir>/journal_mapping.csv)")
    parser.add_argument("--force", action="store_true",
                        help="redo a cached dump pass (coauthors, editor_authors, "
                             "signer_authors)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s - %(levelname)s - %(message)s")

    reports_dir = Path(args.reports_dir)
    out_dir = Path(args.out_dir)
    mapping_path = Path(args.mapping) if args.mapping else reports_dir / "journal_mapping.csv"
    dump = Path(args.dump) if args.dump else DUMP_PATH

    if args.stage in ("pairs", "all"):
        db = connect(Path(args.env) if args.env else ENV_PATH)
        stage_pairs(db, reports_dir, out_dir, mapping_path)
    if args.stage in ("coauthors", "all"):
        stage_coauthors(out_dir, dump, args.force)
    if args.stage in ("editor_authors", "all"):
        stage_editor_authors(out_dir, dump, args.force)
    if args.stage in ("signer_authors", "all"):
        stage_signer_authors(out_dir, reports_dir, dump, args.force)
    if args.stage in ("corpus", "all"):
        stage_corpus(out_dir, mapping_path)


if __name__ == "__main__":
    main()
