"""
Tests for bbn_plant.py, on a synthetic corpus. No data file needed.

    python test_bbn_plant.py
"""

from __future__ import annotations

import copy
import random

import bbn_infer as infer
import bbn_plant as plant

_failures = 0


def check(label, condition):
    global _failures
    if not condition:
        _failures += 1
    print(f"  [{'PASS' if condition else 'FAIL'}] {label}")


def approx(a, b, tol=1e-9):
    return abs(a - b) <= tol


# --- the synthetic corpus --------------------------------------------------
# One ACM journal J1 with a paper count of 77, as the extract emits it: editor E with one
# outside co-authorship, editor O with the rest. Every co-author has 40 collaborators;
# those of the `single` co-authorships have more single collaborators than the rest, so a
# coerced co-author can get an adjusted baseline distribution.

CLASSES = ["outside_5plus", "outside_2_4", "outside_1", "repeated", "single"]


def trace(collab_class, paper_count, coauthor, stage="established", n_collaborators=40,
          n_single_collaborators=None):
    if n_single_collaborators is None:
        n_single_collaborators = 30 if collab_class == "single" else 15
    return {"editor_id": "E", "journal": "J1", "publisher": "acm", "coauthor_id": coauthor,
            "coauthor_name": coauthor, "collab_class": collab_class,
            "paper_count": paper_count, "career_stage": stage,
            "n_collaborators": n_collaborators,
            "n_single_collaborators": n_single_collaborators}


REAL = [trace("outside_5plus", 2.0, "a")]
OTHERS = {f"O||J1||{t}{i}": {**trace(t, 1.0, f"{t}{i}"), "editor_id": "O"}
          for t, n in [("outside_5plus", 40), ("outside_2_4", 15), ("outside_1", 10),
                       ("repeated", 2), ("single", 8)] for i in range(n)}


def corpus(real=REAL):
    traces = {**OTHERS, **{f"E||J1||{n['coauthor_id']}": n for n in real}}
    counts = {}
    for n in traces.values():
        counts[n["collab_class"]] = counts.get(n["collab_class"], 0.0) + n["paper_count"]
    return {"config": {"classes": CLASSES, "repeated_min": 2, "junior_max_pubs": 10},
            "journals": {"J1": {"publisher": "acm",
                                "baseline_counts": {"established": counts}}},
            "coauthorships": traces,
            "editor_index": {"E": [f"E||J1||{n['coauthor_id']}" for n in real],
                             "O": list(OTHERS)},
            "editors": {"E": {"n_own_journal_papers": infer.MIN_OWN_JOURNAL_PAPERS,
                              "inout_points": [{"journal": "J1", "x": 2, "y": 20}]},
                        "O": {"n_own_journal_papers": 75,
                              "inout_points": [{"journal": "J1", "x": 75, "y": 300}]}}}


def two_journal_corpus():
    """The synthetic corpus with J2, a copy of J1 with its own co-authorships."""
    data = corpus()
    data["journals"]["J2"] = copy.deepcopy(data["journals"]["J1"])
    for key, n in list(data["coauthorships"].items()):
        data["coauthorships"][key.replace("J1", "J2")] = {**n, "journal": "J2"}
    return data


def with_in_baseline(data, coerced):
    """The corpus as it would be had the coerced co-authorships been extracted with it: in
    the journal's baseline and among the co-authorships the typical habit is taken over."""
    data = copy.deepcopy(data)
    counts = data["journals"]["J1"]["baseline_counts"]["established"]
    for i, n in enumerate(coerced):
        counts[n["collab_class"]] = counts.get(n["collab_class"], 0.0) + n["paper_count"]
        data["coauthorships"][f"F||J1||coerced{i}"] = {**n, "editor_id": "F"}
    return data


# --- the fake editor -----------------------------------------------------------

def test_counts():
    print("\n-- coerced papers and splits --")
    check("a third, half, and two-thirds of 15 papers are 5, 8, and 10 coerced",
          [plant.coerced_count(15, s) for s in (1 / 3, 1 / 2, 2 / 3)] == [5, 8, 10])
    check("a third, half, and two-thirds of 30 papers are 10, 15, and 20 coerced",
          [plant.coerced_count(30, s) for s in (1 / 3, 1 / 2, 2 / 3)] == [10, 15, 20])
    check("a record is split as evenly as possible, the larger part first",
          plant.split(5, 2) == [3, 2] and plant.split(4, 2) == [2, 2]
          and plant.split(3, 1) == [3])


def test_coerced_classes():
    print("\n-- the coerced co-authorships --")
    single = plant.coerced_classes(plant.SINGLE, 2, 2, coauthors=3)
    check("single: every paper brings three new `single` co-authorships",
          len(single) == 6 and all(t == "single" for t, _ in single))
    check("single: each paper weighs 1, split over its co-authors",
          approx(sum(w for _, w in single), 2.0))
    repeated = plant.coerced_classes(plant.REPEATED, 5, 2, coauthors=3)
    check("repeated: three `repeated` co-authors carrying the whole paper count",
          len(repeated) == 3 and {t for t, _ in repeated} == {"repeated"}
          and approx(sum(w for _, w in repeated), 5.0))
    check("repeated, one paper: the co-authors are still `single`",
          {t for t, _ in plant.coerced_classes(plant.REPEATED, 1, 2)} == {"single"})
    half = plant.coerced_classes(plant.HALF, 5, 2, coauthors=3)
    check("half single, half repeated, five papers: three single papers and two repeated",
          [t for t, _ in half].count("single") == 9
          and [t for t, _ in half].count("repeated") == 3
          and approx(sum(w for _, w in half), 5.0))
    check("no coerced papers, no co-authorships",
          plant.coerced_classes(plant.SINGLE, 0, 2) == [])


def test_journals():
    print("\n-- drawing from the real journal --")
    data = two_journal_corpus()
    journals = plant.Journals(data["coauthorships"], {"J1": "acm", "J2": "acm"})
    check("a journal with a paper count of 77 can supply a record of 30 and keep 30",
          journals.eligible(records=[30]) == ["J1", "J2"])
    check("...but not a record of 50", journals.eligible(records=[50]) == [])
    rng = random.Random(4)
    traces, own = journals.uncoerced("J1", 7, rng)
    check("the uncoerced co-authorships make up exactly the uncoerced papers",
          approx(sum(n["paper_count"] for n in traces), 7.0))
    check("they are drawn without replacement, from the journal itself",
          len({n["coauthor_id"] for n in own}) == len(own)
          and all(n["journal"] == "J1" for n in own))
    check("the baselines leave out the whole originals",
          [n["coauthor_id"] for n in own] == [n["coauthor_id"] for n in traces]
          and sum(n["paper_count"] for n in own) >= 7.0)
    cut = journals.uncoerced("J1", 1.5, random.Random(1))
    check("the last co-authorship counts only with the paper count still needed",
          approx(sum(n["paper_count"] for n in cut[0]), 1.5))


def test_fake_editor():
    print("\n-- a fake editor --")
    data = two_journal_corpus()
    journals = plant.Journals(data["coauthorships"], {"J1": "acm", "J2": "acm"})
    traces, own = plant.fake_editor(["J1"], 15, 1 / 2, plant.SINGLE, random.Random(2),
                                    journals, 2)
    coerced = [n for n in traces if "coauthor_id" not in n]
    check("half of 15 papers: 8 coerced and 7 uncoerced",
          approx(sum(n["paper_count"] for n in coerced), 8.0)
          and approx(sum(n["paper_count"] for n in traces) - 8.0, 7.0))
    check("the coerced co-authors share nothing outside the journal",
          {n["collab_class"] for n in coerced} == {"single"})
    check("a coerced co-author takes the habit of a real co-author of the journal",
          all(n["n_collaborators"] == 40 for n in coerced))
    two, _ = plant.fake_editor(["J1", "J2"], 30, 2 / 3, plant.SINGLE, random.Random(2),
                               journals, 2)
    w = {j: sum(n["paper_count"] for n in two if n["journal"] == j) for j in ("J1", "J2")}
    check("on two boards, the record is split evenly over both journals",
          approx(w["J1"], 15.0) and approx(w["J2"], 15.0))


def test_leave_out_is_exact():
    print("\n-- the fake score equals a corpus extracted with the fake editor --")
    data = corpus()
    ref = infer.reference(data)
    journals = plant.Journals(data["coauthorships"], ref.publisher_of)
    traces, own = plant.fake_editor(["J1"], 15, 2 / 3, plant.HALF, random.Random(3),
                                    journals, 2)
    coerced = [n for n in traces if "coauthor_id" not in n]
    _, quick, _ = infer.score_editor(traces, ref, own=own)
    full_ref = infer.reference(with_in_baseline(data, coerced))
    _, full, _ = infer.score_editor(traces, full_ref, own=own + coerced)
    check(f"scored against the real corpus == extracted with it ({quick:.6f} vs {full:.6f})",
          approx(quick, full))


# --- the test --------------------------------------------------------------------

def test_run():
    print("\n-- the run --")
    trials, n_real, eligible = plant.run(two_journal_corpus())
    check("every kind of fake editor is made in every eligible journal",
          {(t["profile"], t["boards"], t["record"], round(t["share"], 4), t["journal"])
           for t in trials}
          == {s[:3] + (round(s[3], 4), j) for s in plant.settings() for j in eligible})
    check("the real ranking the fakes are placed in has every real editor", n_real == 2)
    by = {}
    for t in trials:
        if t["profile"] == plant.SINGLE and t["boards"] == 1 and t["record"] == 30:
            by.setdefault(round(t["share"], 4), []).append(t["p"])
    medians = [sorted(by[s])[len(by[s]) // 2] for s in sorted(by)]
    check("a larger coerced share lowers P(H=1 | E)",
          all(a > b for a, b in zip(medians, medians[1:])))
    check("a career two-thirds built on single coercion remains",
          all(p < 0.5 for p in by[round(2 / 3, 4)]))
    rows = plant.summarise(trials)
    check("the summary has a row for every kind of fake editor",
          len(rows) == len(plant.settings()))
    check("rank 1 is below every real editor, and ties rank before",
          plant.rank_among(-5.0, [-1.0, 0.5]) == 1 and plant.rank_among(0.5, [-1.0, 0.5]) == 2
          and plant.rank_among(9.0, [-1.0, 0.5]) == 3)
    one = plant.run(corpus())[0]
    check("with one eligible journal, no fake editor can sit on two boards",
          not any(t["boards"] == 2 for t in one))


def main():
    test_counts()
    test_coerced_classes()
    test_journals()
    test_fake_editor()
    test_leave_out_is_exact()
    test_run()
    print("\nRESULT:", "ALL PASS" if _failures == 0 else f"{_failures} FAILURE(S)")
    raise SystemExit(1 if _failures else 0)


if __name__ == "__main__":
    main()
