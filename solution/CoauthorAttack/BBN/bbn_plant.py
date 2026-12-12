"""
Planted attacks: fake editors whose careers rest on coercion, each scored on its own
against the real corpus without the gate, and ranked among the real editors with at
least MIN_OWN_JOURNAL_PAPERS own-journal papers. Writes bbn_cs2_planted.csv beside the
corpus.

A fake editor's uncoerced papers are real co-authorships of other editors in the
journal, the last one cut to the paper count still needed; the baselines leave them
out. Each coerced co-author shares nothing with the editor outside the journal and gets
the single habit and first year of a random real co-author of the journal.

    python bbn_plant.py [--in bbn/bbn_cs2_corpus.json]
"""

from __future__ import annotations

import bisect
import csv
import math
import random
import statistics
from collections import defaultdict

from bbn_infer import (corpus_path_argument, load_corpus, rank_corpus, reference,
                       score_editor)
from cs2_config import (FALLBACK_MIN_N, MIN_OWN_JOURNAL_PAPERS, PLANT_BOARDS, PLANT_COAUTHORS,
                        PLANT_DRAWS, PLANT_PROFILES, PLANT_RECORDS, PLANT_SEED, PLANT_SHARES,
                        REMAIN_THRESHOLD)

SINGLE, REPEATED, HALF = PLANT_PROFILES


# ---------------------------------------------------------------------------
# The fake editor
# ---------------------------------------------------------------------------

def coerced_count(record, share):
    """The coerced papers of a record, rounded half up: half of 15 is 8."""
    return int(record * share + 0.5)


def split(n, parts):
    """`n` divided over `parts` as evenly as possible, the larger part first."""
    return [n // parts + (i < n % parts) for i in range(parts)]


def coerced_classes(profile, papers, repeated_min, coauthors=PLANT_COAUTHORS):
    """(class, paper count) of the co-authorships of `papers` coerced papers; the paper
    counts add up to `papers`."""
    if papers == 0:
        return []
    if profile == SINGLE:
        return [("single", 1 / coauthors)] * (papers * coauthors)
    if profile == REPEATED:
        t = "repeated" if papers >= repeated_min else "single"
        return [(t, papers / coauthors)] * coauthors
    if profile == HALF:
        single, repeated = split(papers, 2)
        return (coerced_classes(SINGLE, single, repeated_min, coauthors)
                + coerced_classes(REPEATED, repeated, repeated_min, coauthors))
    raise ValueError(f"unknown profile {profile!r}")


class Journals:
    """The real scored co-authorships per journal, from which a fake editor's uncoerced
    papers and the habits of their coerced co-authors are drawn."""

    def __init__(self, coauthorships, publisher_of):
        self.publisher_of = publisher_of
        self.traces = defaultdict(list)
        for trace in coauthorships.values():
            self.traces[trace["journal"]].append(trace)

    def paper_count(self, journal):
        return sum(n["paper_count"] for n in self.traces.get(journal, []))

    def eligible(self, records=PLANT_RECORDS, min_n=FALLBACK_MIN_N):
        """The journals that can supply the largest uncoerced part and keep N_min for
        their own baseline, sorted."""
        return sorted(j for j in self.traces if self.paper_count(j) >= max(records) + min_n)

    def uncoerced(self, journal, papers, rng):
        """(traces, own) for `papers` uncoerced papers: real co-authorships drawn without
        replacement until their paper count makes up `papers`. `traces` are scored, the
        last one cut to the paper count still needed; `own` are the originals, which the
        baselines leave out."""
        traces, own, needed = [], [], float(papers)
        for trace in rng.sample(self.traces[journal], len(self.traces[journal])):
            if needed <= 1e-9:
                break
            traces.append({**trace, "paper_count": min(trace["paper_count"], needed)})
            own.append(trace)
            needed -= trace["paper_count"]
        return traces, own

    def donor(self, journal, rng):
        """A random real co-authorship of the journal, whose co-author lends a coerced
        co-author their habit and first year."""
        return rng.choice(self.traces[journal])


def coerced_traces(journal, profile, papers, rng, journals, repeated_min):
    """The co-authorships of `papers` coerced papers in `journal`."""
    traces = []
    for t, w in coerced_classes(profile, papers, repeated_min):
        donor = journals.donor(journal, rng)
        traces.append({"journal": journal, "collab_class": t, "paper_count": w,
                       "career_stage": donor["career_stage"],
                       "first_year": donor.get("first_year"),
                       "n_collaborators": donor["n_collaborators"],
                       "n_single_collaborators": donor["n_single_collaborators"]})
    return traces


def fake_editor(seats, record, share, profile, rng, journals, repeated_min):
    """(traces, own) of a fake editor whose record is spread evenly over `seats`."""
    traces, own = [], []
    coerced = coerced_count(record, share)
    for journal, n_coerced, n_uncoerced in zip(seats, split(coerced, len(seats)),
                                               split(record - coerced, len(seats))):
        uncoerced, originals = journals.uncoerced(journal, n_uncoerced, rng)
        traces += uncoerced + coerced_traces(journal, profile, n_coerced, rng, journals,
                                             repeated_min)
        own += originals
    return traces, own


# ---------------------------------------------------------------------------
# The test
# ---------------------------------------------------------------------------

def settings():
    """(profile, boards, record, share) of every kind of fake editor: every profile on
    one board, and the single profile on each number of boards in PLANT_BOARDS."""
    kinds = [(p, 1) for p in PLANT_PROFILES] + [(SINGLE, b) for b in PLANT_BOARDS if b > 1]
    return [(p, b, r, s) for p, b in kinds for r in PLANT_RECORDS for s in PLANT_SHARES]


def seats_for(journal, boards, eligible, publisher_of, rng):
    """`journal` and `boards - 1` other eligible journals of its publisher, or None."""
    others = [j for j in eligible if j != journal
              and publisher_of.get(j) == publisher_of.get(journal)]
    if len(others) < boards - 1:
        return None
    return [journal] + rng.sample(others, boards - 1)


def rank_among(woe, real_woes):
    """The rank a weight of evidence takes among the real editors' (sorted), 1 = lowest."""
    return bisect.bisect_left(real_woes, woe) + 1


def run(data):
    """One trial per fake editor."""
    ref = reference(data)
    journals = Journals(data["coauthorships"], ref.publisher_of)
    eligible = journals.eligible()
    repeated_min = data["config"]["repeated_min"]
    real_woes = sorted(r["woe"] for r in rank_corpus(data, inout_gate=False))
    trials = []
    for profile, boards, record, share in settings():
        for journal in eligible:
            for draw in range(PLANT_DRAWS):
                rng = random.Random(f"{PLANT_SEED}|{PLANT_PROFILES[profile]}|{boards}|"
                                    f"{record}|{share:.4f}|{journal}|{draw}")
                seats = seats_for(journal, boards, eligible, ref.publisher_of, rng)
                if seats is None:
                    continue
                traces, own = fake_editor(seats, record, share, profile, rng, journals,
                                          repeated_min)
                p, log_odds, _ = score_editor(traces, ref, own=own)
                woe = log_odds / math.log(10)
                trials.append({"profile": profile, "boards": boards, "record": record,
                               "share": share, "journal": journal, "p": p, "woe": woe,
                               "rank": rank_among(woe, real_woes)})
    return trials, len(real_woes), eligible


def summarise(trials):
    """Per kind of fake editor: how many there are, the share that remains (P below the
    threshold), and the median P and rank."""
    groups = defaultdict(list)
    for t in trials:
        groups[(t["profile"], t["boards"], t["record"], t["share"])].append(t)
    rows = []
    for (profile, boards, record, share), ts in groups.items():
        rows.append({"profile": profile, "boards": boards, "record": record,
                     "share": round(share, 4), "coerced": coerced_count(record, share),
                     "fakes": len(ts),
                     "remaining": sum(t["p"] < REMAIN_THRESHOLD for t in ts) / len(ts),
                     "median_p": statistics.median(t["p"] for t in ts),
                     "median_rank": statistics.median(t["rank"] for t in ts),
                     "worst_rank": max(t["rank"] for t in ts)})
    order = {s[:3] + (round(s[3], 4),): i for i, s in enumerate(settings())}
    rows.sort(key=lambda r: order[(r["profile"], r["boards"], r["record"], r["share"])])
    return rows


def write_csv(path, rows):
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        for r in rows:
            writer.writerow({**r, "remaining": round(r["remaining"], 4),
                             "median_p": round(r["median_p"], 6)})


def print_table(rows, n_real, eligible):
    print(f"\n=== PLANTED ATTACKS: fake editors scored against {n_real} real editors "
          f"(>= {MIN_OWN_JOURNAL_PAPERS} own-journal papers), no gate ===")
    print(f"  {len(eligible)} journals, {PLANT_DRAWS} fake editors per journal and kind; "
          f"remaining = P < {REMAIN_THRESHOLD}; rank 1 = lowest W")
    print(f"  {'profile':<28}{'boards':>7}{'record':>7}{'coerced':>8}{'fakes':>7}"
          f"{'remaining':>10}{'median P':>11}{'median rank':>12}{'worst rank':>11}")
    for r in rows:
        print(f"  {r['profile']:<28}{r['boards']:>7}{r['record']:>7}{r['coerced']:>8}"
              f"{r['fakes']:>7}{r['remaining']:>10.1%}{r['median_p']:>11.2e}"
              f"{r['median_rank']:>12.0f}{r['worst_rank']:>11}")


def main():
    in_path = corpus_path_argument("CS2 planted attacks: fake editors whose careers rest "
                                   "on coercion.")
    data = load_corpus(in_path)
    trials, n_real, eligible = run(data)
    rows = summarise(trials)
    out_path = in_path.resolve().parent / "bbn_cs2_planted.csv"
    write_csv(out_path, rows)
    print_table(rows, n_real, eligible)
    print(f"\nWrote {out_path}")


if __name__ == "__main__":
    main()
