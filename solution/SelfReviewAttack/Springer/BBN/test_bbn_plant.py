"""
Tests for bbn_plant.py, on a synthetic corpus. No data file needed.

    python test_bbn_plant.py
"""

from __future__ import annotations

import math
from collections import defaultdict

import bbn_plant as plant
from bbn_infer import _bin_of, rank_corpus, rebin_corpus
from cs1_config import GAP_CEILING_DAYS, GAP_FLOOR_DAYS

_failures = 0

BINS = ["typical", "mild_fast", "extreme", "very_extreme", "ultra_extreme"]
EDGES = [[-4.0, "ultra_extreme"], [-2.5, "very_extreme"], [-1.6, "extreme"],
         [-0.9, "mild_fast"], ["inf", "typical"]]
PERCENTILES = {"p0.1": -4.0, "p1": -2.5, "p5": -1.6, "p10": -1.2, "p15": -0.9, "p25": -0.5}
MU, SIGMA = math.log(100), 0.8     # a 100-day gap has z = 0; 1 day ultra, 7 very, 14 extreme
REFERENCE = {j: (MU, SIGMA) for j in ("J0", "J1", "J2")}
EDGE_TUPLES = [(float(e), label) for e, label in EDGES]


def check(label, condition):
    global _failures
    if not condition:
        _failures += 1
    print(f"  [{'PASS' if condition else 'FAIL'}] {label}")


def paper(days, journal="J0", article_type="normal_type"):
    z = (math.log(max(days, GAP_FLOOR_DAYS)) - MU) / SIGMA
    return {"journal_id": journal, "gap_days": days, "z": round(z, 3),
            "z_bin": _bin_of(z, EDGE_TUPLES), "article_type": article_type,
            "page_class": "normal", "above_ceiling": days > GAP_CEILING_DAYS}


def with_counts(data):
    """`data` with the baseline counts rebuilt from its papers, as bbn_extract.py does."""
    counts = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))
    for p in data["papers"].values():
        counts[p["journal_id"]][f"{p['article_type']}|{p['page_class']}"][p["z_bin"]] += 1
    return {**data, "journals": {
        jid: {"ref_mean": MU, "ref_std": SIGMA,
              "baseline_counts": {c: {b: binc.get(b, 0) for b in BINS} for c, binc in cs.items()}}
        for jid, cs in counts.items()}}


def corpus(n_authors=30):
    """Three journals of 1000 unattributed papers, and authors with one very_extreme gap
    (5 days), six typical gaps and a typical paper of a fast type."""
    papers, index = {}, {}
    shares = [(100, 850), (40, 100), (20, 40), (5, 9), (1, 1)]   # (days, papers) per bin
    for j in ("J0", "J1", "J2"):
        for days, n in shares:
            for i in range(n):
                papers[f"{j}/bg/{days}/{i}"] = paper(days, j)
    for a in range(n_authors):
        dois = [f"a{a}/{i}" for i in range(8)]
        papers[dois[0]] = paper(5, f"J{a % 3}")
        for i in range(1, 7):
            papers[dois[i]] = paper(100, f"J{(a + i) % 3}")
        papers[dois[7]] = paper(100, f"J{a % 3}", "fast_type")
        index[f"author{a}"] = dois
    return with_counts({"model": "test", "papers": papers, "author_index": index,
                        "config": {"z_bins": BINS, "z_edges": EDGES,
                                   "z_percentiles": PERCENTILES}})


def test_self_review():
    print("\n-- a self-reviewed paper --")
    gap = {**paper(200), "above_ceiling": True}
    s = plant.self_review(gap, 7, REFERENCE, EDGE_TUPLES)
    z = (math.log(7) - MU) / SIGMA
    check("z from the journal's mu/sigma of ln(gap), binned with the corpus edges",
          (s["gap_days"], s["z"], s["z_bin"]) == (7, round(z, 3), "very_extreme"))
    check("a planted paper is no longer above the ceiling", s["above_ceiling"] is False)
    check(f"the gap is floored at GAP_FLOOR_DAYS ({GAP_FLOOR_DAYS})",
          plant.self_review(paper(100), 0, REFERENCE, EDGE_TUPLES)["z"]
          == round((math.log(GAP_FLOOR_DAYS) - MU) / SIGMA, 3))
    short = paper(2)
    check("a shorter real gap is kept", plant.self_review(short, 7, REFERENCE, EDGE_TUPLES) is short)
    check("so is an equal one", plant.self_review(paper(7), 7, REFERENCE, EDGE_TUPLES) == paper(7))


def test_plant():
    print("\n-- planting in an author's papers --")
    check("a number of papers is that number", plant.planted_count(2, 9) == 2)
    check("a quarter of five papers is two", plant.planted_count("25%", 5) == 2)
    check("half of three is two", plant.planted_count("50%", 3) == 2)
    check("100% is every paper", plant.planted_count("100%", 7) == 7)
    gaps = [paper(100), paper(80), paper(3), paper(100, article_type="fast_type"), paper(60)]
    original = [dict(g) for g in gaps]
    planted, too_few = plant.plant(gaps, [4, 2, 0, 1], 7, 2, REFERENCE, EDGE_TUPLES)
    check("the first n papers in the order are planted, the shorter real gap kept",
          [g["gap_days"] for g in planted] == [100, 80, 3, 100, 7])
    check("the other papers are the same objects", all(planted[i] is gaps[i] for i in (0, 1, 2, 3)))
    check("the author's gaps themselves are untouched", gaps == original)
    check("enough peer-reviewed papers: not too few", too_few is False)
    every, too_few = plant.plant(gaps, [4, 2, 0, 1], 7, "100%", REFERENCE, EDGE_TUPLES)
    check("100% plants every peer-reviewed paper and leaves the fast type",
          [g["gap_days"] for g in every] == [7, 7, 3, 100, 7])
    check("fewer peer-reviewed papers than asked is too few", too_few is True)


def test_draw():
    print("\n-- drawing the authors --")
    rows = {"a": [{"ident": "p", "p_baseline": 0.9}, {"ident": "q", "p_baseline": 0.1},
                  {"ident": "r", "p_baseline": 0.9}],
            "b": [{"ident": "p", "p_baseline": 0.9}, {"ident": "q", "p_baseline": 0.9},
                  {"ident": "r", "p_baseline": 0.2}, {"ident": "s", "p_baseline": 0.9}]}
    check("authors left by any variant or not scored by all are not in the pool",
          plant.pool(rows) == ["p"])
    gaps = {"p": [paper(100), paper(100, article_type="fast_type"), paper(50), paper(9)],
            "t": [paper(100)] * 3}
    order = plant.draw(["p", "t"], gaps, n_authors=10, seed=0)
    check("a pool smaller than asked is drawn whole", set(order) == {"p", "t"})
    check("the order holds every peer-reviewed paper once, no fast type",
          sorted(order["p"]) == [0, 2, 3])
    check("the same seed draws the same", plant.draw(["p", "t"], gaps, 10, 0) == order)
    check("a smaller draw", len(plant.draw(["p", "t"], gaps, 1, 0)) == 1)


def test_swap():
    print("\n-- the baseline counts --")
    data = corpus(3)
    gaps = plant.gaps_of(data, "author0")
    planted, _ = plant.plant(gaps, [1, 2], 1, 2, REFERENCE, EDGE_TUPLES)
    pooled = plant.build_pooled(data["journals"], BINS)
    journals, new_pooled = plant.swap(data["journals"], pooled, gaps, planted)
    rebuilt = with_counts({**data, "papers": {**data["papers"], **{
        g["doi"]: {k: v for k, v in g.items() if k != "doi"} for g in planted}}})
    check("the swapped counts are those rebuilt from the planted papers",
          journals == rebuilt["journals"]
          and new_pooled == {t: dict(c) for t, c in
                             plant.build_pooled(rebuilt["journals"], BINS).items()})
    check("the corpus counts are untouched", data == corpus(3))


def planted_corpus(data, planted):
    papers = {**data["papers"], **{g["doi"]: {k: v for k, v in g.items() if k != "doi"}
                                   for g in planted}}
    return with_counts({**data, "papers": papers})


def test_rank_alone():
    print("\n-- planting one author at a time --")
    data = corpus()
    order = {"author1": [3, 0, 5, 1], "author4": [6, 2, 0], "author8": [0, 1, 2, 3, 4, 5, 6]}
    for name, kwargs in {"default": {}, "m(b) shallow": plant.VARIANTS["m(b) shallow"],
                         "p10": {"outer_pct": 10}}.items():
        kwargs = dict(kwargs)
        outer_pct = kwargs.pop("outer_pct", None)
        scored = data if outer_pct is None else rebin_corpus(data, outer_pct)
        alone = plant.rank_alone(scored, plant.edges_of(data, outer_pct), REFERENCE, order,
                                 3, 2, **kwargs)
        same = True
        for row in alone:
            planted, _ = plant.plant(plant.gaps_of(data, row["ident"]), order[row["ident"]],
                                     3, 2, REFERENCE, EDGE_TUPLES)
            full = planted_corpus(data, planted)
            if outer_pct is not None:
                full = rebin_corpus(full, outer_pct)
            p = {r["ident"]: r["p_baseline"] for r in rank_corpus(full, **kwargs)[0]}
            same &= math.isclose(row["p_baseline"], p[row["ident"]], rel_tol=1e-12)
        check(f"{name}: each author as rank_corpus scores them with the corpus rebuilt", same)
        unplanted = plant.rank_alone(scored, plant.edges_of(data, outer_pct), REFERENCE, order,
                                     3, 0, **kwargs)
        before = {r["ident"]: r["p_baseline"] for r in rank_corpus(scored, **kwargs)[0]}
        check(f"{name}: no planted paper is the unplanted score",
              all(r["p_baseline"] == before[r["ident"]] for r in unplanted))


def test_monotone():
    print("\n-- planting more or faster --")
    data = corpus(6)
    order = {f"author{a}": list(range(7))[a:] + list(range(7))[:a] for a in range(6)}
    rises = []
    for name, kwargs in plant.VARIANTS.items():
        kwargs = dict(kwargs)
        outer_pct = kwargs.pop("outer_pct", None)
        scored = data if outer_pct is None else rebin_corpus(data, outer_pct)
        p = {(days, n): {r["ident"]: r["p_baseline"] for r in plant.rank_alone(
                scored, plant.edges_of(data, outer_pct), REFERENCE, order, days, n, **kwargs)}
             for days in (1, 3, 7, 14) for n in (0, 1, 2, 3, "25%", "50%", "100%")}
        for a, b in [((s, n), (f, n)) for n in (1, 3, "100%") for s, f in ((14, 7), (7, 3), (3, 1))] + [
                ((d, m), (d, n)) for d in (1, 7, 14)
                for m, n in ((0, 1), (1, 2), (2, 3), (0, "25%"), ("25%", "50%"), ("50%", "100%"))]:
            rises += [(name, a, b) for ident in order if p[b][ident] > p[a][ident]]
    check("on a corpus where m(b) / g(b) grows with speed, no variant raises P(H=1)",
          rises == [])


def test_run():
    print("\n-- the test --")
    data = corpus()
    variants = {"default": {}, "p10": {"outer_pct": 10}, "prior 0.8": {"prior": 0.8}}
    n_pool, results = plant.run(data, variants=variants, days_grid=[1, 14],
                                paper_counts=[1, 3, "100%"], n_authors=10, seed=0)
    check("every author is scored and left by every variant", n_pool == 30)
    check("one row per days, number of papers and variant",
          len(results) == 2 * 3 * 3 and {r["variant"] for r in results}
          == {"default", "p10", "prior 0.8"})
    try:
        plant.run(data, variants={**variants, "p20": {"outer_pct": 20}}, days_grid=[1],
                  paper_counts=[1], n_authors=1, seed=0)
        raised = False
    except ValueError:
        raised = True
    check("a variant at a percentile the corpus lacks (p20) fails, not skipped", raised)
    check("ten of them drawn", all(r["authors"] == 10 for r in results))
    every = [r for r in results if r["papers"] == "100%"]
    check("100% is too few for every author with a fast-type paper",
          all(r["too_few"] == 10 for r in every)
          and all(r["too_few"] == 0 for r in results if r["papers"] != "100%"))
    check("every peer-reviewed paper at one day: everyone remains",
          all(r["remaining"] == 10 and r["remaining_share"] == 1.0
              for r in every if r["days"] == 1))
    weak = [r for r in results if (r["days"], r["papers"]) == (14, 1)]
    check("one paper at 14 days (extreme): nobody remains",
          all(r["remaining"] == 0 and r["median_p"] >= 0.5 for r in weak))


def main():
    test_self_review()
    test_plant()
    test_draw()
    test_swap()
    test_rank_alone()
    test_monotone()
    test_run()
    print("\nRESULT:", "ALL PASS" if _failures == 0 else f"{_failures} FAILURE(S)")
    raise SystemExit(1 if _failures else 0)


if __name__ == "__main__":
    main()
