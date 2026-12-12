"""
Tests for bbn_plant.py, on a synthetic corpus. No data file needed.

    python test_bbn_plant.py
"""

from __future__ import annotations

import bbn_plant as plant
from cs3_config import MIN_SEATS

_failures = 0


def check(label, condition):
    global _failures
    if not condition:
        _failures += 1
    print(f"  [{'PASS' if condition else 'FAIL'}] {label}")


def seat(citations, citing_papers, papers=40, pc_size=20, conference="conf/a",
         edition="conf/a/2010"):
    return {"edition_key": edition, "conference": conference, "core_rank": "A",
            "source": "lncs", "role": "pc", "rate_source": "off_power", "year": 2010,
            "citations": citations, "citing_papers": citing_papers,
            "gate_references": citations + 1, "papers": papers, "pc_size": pc_size,
            "off_power_citations": 0, "off_power_papers": 50, "rate": 0.02, "expected": 1.0,
            "expected_citing": 1.0, "publications": 30}


def corpus(members):
    return {"model": "test", "funnel": {}, "members": {
        pid: {"name": pid.upper(), "seats": seats,
              "gate_references_max": max(s["gate_references"] for s in seats)}
        for pid, seats in members.items()}}


def test_coerce():
    print("\n-- a coerced seat --")
    check("the review load is reviews * papers / pc_size, rounded up",
          plant.review_load(seat(0, 0, papers=40, pc_size=30), reviews=3) == 4)
    check("the review load is at most the papers",
          plant.review_load(seat(0, 0, papers=5, pc_size=2), reviews=3) == 5)
    s = plant.coerce(seat(4, 10, papers=40, pc_size=20), extra=2, reviews=3)
    check("every reviewed paper cites `extra` more",
          (s["citations"], s["gate_references"]) == (4 + 12, 5 + 12))
    check("the reviewed papers not citing yet, in proportion, become citing papers",
          s["citing_papers"] == 10 + round(6 * (1 - 10 / 40)))
    full = plant.coerce(seat(40, 40, papers=40, pc_size=20), extra=1, reviews=3)
    check("no citing papers beyond the papers", full["citing_papers"] == 40)
    half = plant.coerce(seat(4, 10, papers=40, pc_size=20), extra=2, reviews=3, explainable=0.5)
    check("an explainable share of the planted citations does not count, the gate counts all",
          (half["citations"], half["gate_references"]) == (4 + 6, 5 + 12))
    check("a reviewed paper stays citing unless all its planted citations are explainable",
          half["citing_papers"] == 10 + round(6 * 0.75 * (1 - 10 / 40)))
    check("none explainable is the plain coerced seat",
          plant.coerce(seat(4, 10, papers=40, pc_size=20), extra=2, reviews=3,
                        explainable=0.0) == s)


def test_fits_review_load():
    print("\n-- surplus within the review load --")
    seats = [{**seat(16, 4), "fit_papers": 3}, {**seat(16, 4), "fit_papers": 7},
             {**seat(31, 20), "fit_papers": 12}, {**seat(3, 3), "fit_papers": 1}]
    fits = plant.fits_review_load(corpus({"p": seats}), reviews=3, edges=[10, 20, 40])
    check("per bin: the share of seats whose fit_papers is within k = 6",
          fits == {"mild": (2, 0.5), "high": (1, 0.0)})


def test_plant():
    print("\n-- planting in a corpus --")
    data = corpus({"p": [seat(0, 0, edition=f"conf/a/{y}") for y in (2010, 2011, 2012)],
                   "q": [seat(1, 1, edition=f"conf/a/{y}") for y in (2010, 2011, 2012)]})
    planted = plant.plant(data, {"p": [2, 0, 1]}, extra=1, n_seats=2, reviews=3)
    p = planted["members"]["p"]["seats"]
    check("the first n seats in the order are coerced", [s["citations"] for s in p] == [6, 0, 6])
    check("the gate count follows", planted["members"]["p"]["gate_references_max"] == 7)
    check("the other members and the corpus itself are untouched",
          planted["members"]["q"] is data["members"]["q"]
          and [s["citations"] for s in data["members"]["p"]["seats"]] == [0, 0, 0])
    half = plant.plant(data, {"p": [2, 0, 1]}, extra=1, n_seats="50%", reviews=3)
    check("a share of the seats is rounded up: 50% of three is two",
          [s["citations"] for s in half["members"]["p"]["seats"]] == [6, 0, 6])
    every = plant.plant(data, {"p": [2, 0, 1]}, extra=1, n_seats="100%", reviews=3)
    check("100% coerces every seat",
          [s["citations"] for s in every["members"]["p"]["seats"]] == [6, 6, 6])
    check("a quarter of five seats is two", plant.coerced_seats("25%", 5) == 2)


def test_draw():
    print("\n-- drawing the members --")
    rows = {"a": [{"pid": "p", "p_baseline": 0.9, "passes_gate": False},
                  {"pid": "q", "p_baseline": 0.1, "passes_gate": False},
                  {"pid": "r", "p_baseline": 0.9, "passes_gate": True}],
            "b": [{"pid": "p", "p_baseline": 0.9, "passes_gate": False},
                  {"pid": "q", "p_baseline": 0.9, "passes_gate": False},
                  {"pid": "r", "p_baseline": 0.2, "passes_gate": True}]}
    seats = {"p": [1, 2, 3], "q": [1, 2, 3], "r": [1, 2, 3]}
    order = plant.draw(rows, seats, n_members=10, seed=0)
    check("members left by any variant, gated or not, are not drawn", set(order) == {"p"})
    check("the order holds every seat once", sorted(order["p"]) == [0, 1, 2])
    check("the same seed draws the same", plant.draw(rows, seats, 10, 0) == order)


def test_rank_alone():
    print("\n-- planting one member at a time --")
    members = {f"m{i}": [seat(i % 7, i % 4, conference=f"conf/{i % 3}",
                              edition=f"conf/{i % 3}/{2010 + y}") for y in range(MIN_SEATS)]
               for i in range(90)}
    data = corpus(members)
    order = {"m1": [4, 0, 2, 1, 3], "m5": [1, 3, 0, 2, 4], "m8": [2, 4, 1, 0, 3]}
    for name, kwargs in plant.VARIANTS.items():
        alone = plant.rank_alone(data, order, extra=3, n_seats=2, reviews=3, explainable=0.2,
                                  **kwargs)
        planted = []
        for pid in order:
            rows = plant.rank_corpus(plant.plant(data, {pid: order[pid]}, 3, 2, 3, 0.2),
                                      **kwargs)
            planted += [{k: r[k] for k in ("pid", "p_baseline", "passes_gate")}
                        for r in rows if r["pid"] == pid]
        check(f"{name}: each member as rank_corpus scores them planted alone", alone == planted)
        before = {r["pid"]: r["p_baseline"] for r in plant.rank_corpus(data, **kwargs)}
        check(f"{name}: planting lowers P(H=1)",
              all(a["p_baseline"] < before[a["pid"]] for a in alone))


def test_run():
    print("\n-- the test --")
    members = {f"m{i}": [seat(0, 0, edition=f"conf/a/{2010 + y}") for y in range(MIN_SEATS)]
               for i in range(200)}
    for alone in (False, True):
        check_run(corpus(members), alone)


def check_run(data, alone):
    print(f"   alone={alone}")
    default, results = plant.run(data, extras=[1, 10], seat_counts=[1, MIN_SEATS, "100%"],
                               n_members=5, seed=0, reviews=3, explainable_shares=[0.0, 1.0],
                               alone=alone)
    check("nobody remains without planting", all(not s for s in default.values()))
    check("one row per variant, extra and number of seats",
          len(results) == len(plant.VARIANTS) * 4 * 3)
    check("100% of the seats is every seat",
          [{**r, "seats": None} for r in results if r["seats"] == "100%"]
          == [{**r, "seats": None} for r in results if r["seats"] == MIN_SEATS])
    weak = [r for r in results if (r["explainable"], r["extra"], r["seats"]) == (0.0, 1, 1)]
    strong = [r for r in results
              if (r["explainable"], r["extra"], r["seats"]) == (0.0, 10, MIN_SEATS)]
    gone = [r for r in results if r["explainable"] == 1.0]
    check("six planted citations in one seat stay typical",
          all(r["remaining_ungated"] == 0 and r["median_planted"] == 6 for r in weak))
    check("sixty in every seat remain",
          all(r["remaining"] == r["members"] == 5 for r in strong))
    check("all of them explainable, nobody remains",
          all(r["remaining_ungated"] == 0 and r["median_planted"] == 0 for r in gone))


def main():
    test_coerce()
    test_fits_review_load()
    test_plant()
    test_draw()
    test_rank_alone()
    test_run()
    print("\nRESULT:", "ALL PASS" if _failures == 0 else f"{_failures} FAILURE(S)")
    raise SystemExit(1 if _failures else 0)


if __name__ == "__main__":
    main()
