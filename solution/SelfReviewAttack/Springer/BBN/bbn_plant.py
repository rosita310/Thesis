"""
Plants self-reviews in the papers of authors that no variant of the model leaves, and
counts how many of them each variant leaves then. Writes bbn_cs1_planted.csv beside the
corpus.

A self-reviewed paper has a gap of PLANT_DAYS days, or its real gap if that is shorter;
its z takes the journal's mu_j/sigma_j and its bin the corpus edges, as in bbn_extract.py.
Only papers of a peer-reviewed article type (normal_type) are planted, one author at a
time. A simplification: mu_j/sigma_j and the bin edges stay those of the corpus, though the
planted gaps would move them a little.

    python bbn_plant.py [--in bbn_baselines/bbn_corpus.json]
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import random
import statistics

from bbn_extract import GAP_FLOOR_DAYS
from bbn_infer import (ALPHA, ALPHA_SWEEP, DEFAULT_IN, MANIP_DIST, MANIP_SWEEP, PLANT_AUTHORS,
                       PLANT_DAYS, PLANT_PAPERS, PLANT_SEED, PRIOR, PRIOR_SWEEP,
                       REMAIN_THRESHOLD, Z_OUTER_PCT_DEFAULT, Z_OUTER_PCT_SWEEP, _bin_of,
                       _edges_for_outer, build_pooled, fmt_p, rank_corpus, rebin_corpus,
                       score_author)

# The sensitivity sweeps of bbn_infer.py, one setting changed at a time; outer_pct re-bins
# the corpus at another mild_fast/typical edge.
VARIANTS = {
    "default": {},
    **{f"prior {p:g}": {"prior": p} for p in PRIOR_SWEEP if p != PRIOR},
    **{f"alpha {a:g}": {"alpha": a} for a in ALPHA_SWEEP if a != ALPHA},
    **{f"m(b) {name}": {"manip": m} for name, m in MANIP_SWEEP.items() if m != MANIP_DIST},
    **{f"p{px}": {"outer_pct": px} for px in Z_OUTER_PCT_SWEEP if px != Z_OUTER_PCT_DEFAULT},
}

COLUMNS = ["variant", "days", "papers", "authors", "remaining", "remaining_share",
           "median_p", "too_few"]


def self_review(gap, days, reference, edges) -> dict:
    """The gap with `days` days, z from its journal's (mu_j, sigma_j) in `reference` and the
    bin under `edges`; unchanged if its real gap is `days` or shorter."""
    if gap["gap_days"] <= days:
        return gap
    mu, sigma = reference[gap["journal_id"]]
    z = (math.log(max(days, GAP_FLOOR_DAYS)) - mu) / sigma
    return {**gap, "gap_days": days, "z": round(z, 3), "z_bin": _bin_of(z, edges),
            "above_ceiling": False}


def planted_count(n_papers, n) -> int:
    """How many of an author's n papers are self-reviewed: `n_papers`, or a share of the n
    such as '50%', rounded up."""
    if isinstance(n_papers, str):
        return math.ceil(int(n_papers.rstrip("%")) * n / 100)
    return n_papers


def plant(gaps, order, days, n_papers, reference, edges) -> tuple[list[dict], bool]:
    """(the gaps with the first planted_count papers in `order` (indexes of the peer-reviewed
    gaps) self-reviewed, whether `order` holds fewer papers than that)."""
    k = planted_count(n_papers, len(gaps))
    gaps = list(gaps)
    for i in order[:k]:
        gaps[i] = self_review(gaps[i], days, reference, edges)
    return gaps, k > len(order)


def swap(journals, pooled, old, new) -> tuple[dict, dict]:
    """The baseline counts with every gap of `old` moved to its bin in `new`."""
    journals, pooled = dict(journals), dict(pooled)
    for before, after in zip(old, new):
        if before["z_bin"] == after["z_bin"]:
            continue
        jid, article_type = before["journal_id"], before["article_type"]
        context = f"{article_type}|{before['page_class']}"
        journal = journals[jid]
        counts = dict(journal["baseline_counts"][context])
        counts[before["z_bin"]] -= 1
        counts[after["z_bin"]] += 1
        journals[jid] = {**journal,
                         "baseline_counts": {**journal["baseline_counts"], context: counts}}
        type_counts = dict(pooled[article_type])
        type_counts[before["z_bin"]] -= 1
        type_counts[after["z_bin"]] += 1
        pooled[article_type] = type_counts
    return journals, pooled


def gaps_of(data, ident) -> list[dict]:
    """An author's gaps, in the order of iter_outliers."""
    return [{**data["papers"][d], "doi": d} for d in data["author_index"][ident]
            if d in data["papers"]]


def edges_of(data, outer_pct=None) -> list[tuple[float, str]]:
    """The bin edges of the corpus, or those with the outer edge at `outer_pct`."""
    if outer_pct is not None:
        return _edges_for_outer(data["config"], outer_pct)
    return [(float(edge), label) for edge, label in data["config"]["z_edges"]]


def rank_alone(data, edges, reference, order, days, n_papers, alpha=ALPHA, prior=PRIOR,
               manip=MANIP_DIST) -> list[dict]:
    """For each author in `order`, {ident, p_baseline, too_few} on the corpus with only their
    papers self-reviewed. Their own papers never count in their baseline, so it is that of
    `data` and rescoring them alone is exact."""
    bins = data["config"]["z_bins"]
    journals = data["journals"]
    pooled = build_pooled(journals, bins)
    rows = []
    for ident, indexes in order.items():
        gaps = gaps_of(data, ident)
        planted, too_few = plant(gaps, indexes, days, n_papers, reference, edges)
        swapped = swap(journals, pooled, gaps, planted)
        rows.append({"ident": ident, "too_few": too_few,
                     "p_baseline": score_author(planted, *swapped, bins, alpha, prior,
                                                manip=manip)[0]})
    return rows


def remaining(rows, threshold=REMAIN_THRESHOLD) -> set[str]:
    return {r["ident"] for r in rows if r["p_baseline"] < threshold}


def pool(rows_of) -> list[str]:
    """The authors scored by every variant and left by none."""
    left = set().union(*(remaining(rows) for rows in rows_of.values()))
    return sorted(set.intersection(*({r["ident"] for r in rows} for rows in rows_of.values()))
                  - left)


def draw(authors, gaps_by_author, n_authors=PLANT_AUTHORS, seed=PLANT_SEED) -> dict:
    """ident -> a random order of the indexes of their peer-reviewed gaps, for `n_authors`
    of `authors`."""
    rng = random.Random(seed)
    order = {}
    for ident in rng.sample(authors, min(n_authors, len(authors))):
        peer = [i for i, g in enumerate(gaps_by_author[ident]) if g["article_type"] == "normal_type"]
        order[ident] = rng.sample(peer, len(peer))
    return order


def run(data, variants=VARIANTS, days_grid=PLANT_DAYS, paper_counts=PLANT_PAPERS,
        n_authors=PLANT_AUTHORS, seed=PLANT_SEED):
    """(the pool size, one result row per days, number of self-reviewed papers and variant).
    A variant re-binned at a percentile the corpus lacks is skipped."""
    pcts = data["config"].get("z_percentiles", {})
    corpora, settings = {}, {}
    for name, kwargs in variants.items():
        kwargs = dict(kwargs)
        outer_pct = kwargs.pop("outer_pct", None)
        if outer_pct is not None and f"p{outer_pct}" not in pcts:
            continue
        corpora[name] = (data if outer_pct is None else rebin_corpus(data, outer_pct),
                         edges_of(data, outer_pct))
        settings[name] = kwargs
    reference = {jid: (j["ref_mean"], j["ref_std"]) for jid, j in data["journals"].items()}
    authors = pool({name: rank_corpus(corpora[name][0], **settings[name])[0]
                    for name in corpora})
    order = draw(authors, {ident: gaps_of(data, ident) for ident in authors}, n_authors, seed)
    results = []
    for days in days_grid:
        for n_papers in paper_counts:
            for name, (corpus, edges) in corpora.items():
                rows = rank_alone(corpus, edges, reference, order, days, n_papers,
                                  **settings[name])
                n_remaining = len(remaining(rows))
                results.append({
                    "variant": name, "days": days, "papers": n_papers, "authors": len(order),
                    "remaining": n_remaining,
                    "remaining_share": round(n_remaining / len(order), 4) if order else 0,
                    "median_p": (statistics.median(r["p_baseline"] for r in rows)
                                 if rows else ""),
                    "too_few": sum(r["too_few"] for r in rows),
                })
    return len(authors), results


def print_results(results) -> None:
    print(f"{'variant':<16} {'days':>4} {'papers':>6} {'remaining':>16} {'median P':>9} "
          f"{'too few':>7}")
    for r in results:
        print(f"{r['variant']:<16} {r['days']:>4} {r['papers']:>6} "
              f"{r['remaining']:>5} ({r['remaining_share']:>6.1%}) "
              f"{fmt_p(r['median_p']):>9} {r['too_few']:>7}")


def main():
    parser = argparse.ArgumentParser(description="CS1 planted attacks on the self-review BBN.")
    parser.add_argument("--in", dest="in_path", default=DEFAULT_IN, help="corpus JSON from extract")
    in_path = parser.parse_args().in_path
    if not os.path.exists(in_path):
        raise SystemExit(f"Run bbn_extract.py first; {in_path} not found.")
    with open(in_path, encoding="utf-8") as f:
        data = json.load(f)
    n_pool, results = run(data)
    n = results[0]["authors"] if results else 0
    print(f"pool: {n_pool} scored authors that no variant leaves; planted {n}"
          + (" (the whole pool)" if n < PLANT_AUTHORS else "")
          + f", seed {PLANT_SEED}, one author at a time; too few: authors with fewer "
          f"peer-reviewed papers than asked\n")
    print_results(results)
    out_path = os.path.join(os.path.dirname(os.path.abspath(in_path)), "bbn_cs1_planted.csv")
    with open(out_path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(results)
    print(f"\nWrote {out_path}")


if __name__ == "__main__":
    main()
