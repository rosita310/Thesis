"""
Tests for bbn_report.py: the sweep machinery, the stability line and the
reports on the single habit. No data file needed.

    python test_bbn_report.py
"""

from __future__ import annotations

import io
import math
from contextlib import redirect_stdout

import bbn_report as report
import cs2_config as cfg

_failures = 0


def check(label, condition):
    global _failures
    if not condition:
        _failures += 1
    print(f"  [{'PASS' if condition else 'FAIL'}] {label}")


def approx(a, b, tol=1e-9):
    return abs(a - b) <= tol


def captured(fn, *args, **kwargs) -> str:
    buf = io.StringIO()
    with redirect_stdout(buf):
        fn(*args, **kwargs)
    return buf.getvalue()


def trace(editor, coauthor, collab_class, paper_count, inside=1, outside=0,
          outside_strict=None, n_collaborators=None, n_single_collaborators=0):
    return {"editor_id": editor, "journal": "J", "publisher": "acm", "coauthor_id": coauthor,
            "coauthor_name": coauthor, "collab_class": collab_class,
            "paper_count": paper_count,
            "career_stage": "established", "n_shared_inside": inside,
            "n_shared_outside": outside,
            "n_shared_outside_strict": outside if outside_strict is None else outside_strict,
            "n_shared_own_journal": 1, "coauthor_pubs": 50,
            "n_collaborators": n_collaborators, "n_single_collaborators": n_single_collaborators}


def corpus():
    """Three editors in one journal, on the production classes. E1 is venue-
    locked, E2 repeats with one group, E3 has an outside co-authorship in a venue E3 also
    edits (so it is `outside_1` by default and `single` under the strict reading).
    E1 passes the in/out gate; E2's board seat lies on the diagonal and E3's below it."""
    seats = {"E1": (3, 1), "E2": (2, 2), "E3": (1, 4)}
    traces = {
        "E1||J||a": trace("E1", "a", "single", 1.0),
        "E2||J||b": trace("E2", "b", "repeated", 2.0, inside=2),
        "E3||J||c": trace("E3", "c", "outside_1", 2.0, outside=1, outside_strict=0),
    }
    journals = {"J": {"publisher": "acm", "baseline_counts": {"established": {
        "outside_5plus": 30.0, "outside_2_4": 20.0, "outside_1": 22.0,
        "repeated": 12.0, "single": 13.0}}}}
    return {"config": {"classes": cfg.CLASSES, "repeated_min": 2, "junior_max_pubs": 10},
            "journals": journals,
            "coauthorships": traces,
            "editor_index": {e: [k for k in traces if k.startswith(e)] for e in
                             ("E1", "E2", "E3")},
            "editor_labels": {"E1": "Ed One", "E2": "Ed Two", "E3": "Ed Three"},
            "editors": {e: {"n_own_journal_papers": cfg.MIN_OWN_JOURNAL_PAPERS,
                            "is_pid": False, "inout_points": [{"year": 2010, "x": x, "y": y}]}
                        for e, (x, y) in seats.items()}}


def test_sweep_settings():
    print("\n-- the m(t) shapes --")
    for name, shape in cfg.MANIP_SWEEP.items():
        check(f"m(t) shape `{name}` sums to 1 over the right classes",
              set(shape) == set(cfg.MANIP_DIST) and approx(sum(shape.values()), 1.0))


def test_reclassify():
    print("\n-- reclassifying the corpus for the definitional sweeps --")
    data = corpus()
    swept = report.reclassify_corpus(data, repeated_min=3)
    check("R>=3 pushes a 2-paper in-journal pair from `repeated` to `single`",
          swept["coauthorships"]["E2||J||b"]["collab_class"] == "single")
    check("...and leaves the original corpus untouched",
          data["coauthorships"]["E2||J||b"]["collab_class"] == "repeated")
    check("the outside classes are unaffected by the repeated threshold",
          swept["coauthorships"]["E3||J||c"]["collab_class"] == "outside_1")
    strict = report.reclassify_corpus(data, repeated_min=2, outside_reading="strict")
    check("the strict `outside` reading demotes a co-authorship in a venue the editor edits",
          strict["coauthorships"]["E3||J||c"]["collab_class"] == "single")
    base = swept["journals"]["J"]["baseline_counts"]["established"]
    check("the baseline is rebuilt from the reclassified co-authorships, by paper count",
          approx(base["single"], 3.0) and approx(base["outside_1"], 2.0)
          and approx(base["repeated"], 0.0))
    check("...over all five classes, so a class with no co-authorship is present at 0",
          set(base) == set(cfg.CLASSES))
    check("the habit counts travel with the reclassified co-authorships",
          all("n_collaborators" in n for n in swept["coauthorships"].values()))
    check("a corpus without control co-authorships reclassifies without them",
          report.reclassify_corpus({**data, "control_coauthorships": {}}, 2)
          ["control_coauthorships"] == {})


def test_stability_line():
    print("\n-- the ranking-stability line --")
    base_pos = {"A": 0, "B": 1, "C": 2}
    variant = [{"ident": "C", "p_baseline": 0.1}, {"ident": "A", "p_baseline": 0.2},
               {"ident": "D", "p_baseline": 0.9}]
    line = captured(report.report_stability, "x", variant, base_pos)
    check("the variant's remaining editors are everyone below the threshold",
          "size=2" in line)
    check("in-common counts the editors that remain under both",
          "in-common=   2/3" in line)
    check("the rank shifts are |1| for A and |2| for C, so median 2 and max 2",
          "median|Drank|=2" in line and "max|Drank|=2" in line)
    line = captured(report.report_stability, "x", [], base_pos)
    check("a variant with no remaining editor reports zeros rather than failing",
          "size=0" in line and "in-common=   0/3" in line and "median|Drank|=0" in line)


def test_gate_report():
    print("\n-- the in/out gate report --")
    data = corpus()
    out = captured(report.print_gate, report.rank_corpus(data, inout_gate=False))
    check("the gate is reported over every scored editor, not only the passing ones",
          "editors plotted 3 of 3" in out)
    check("only the seat above the diagonal is counted as red",
          "points in the red region x > y        1" in out)
    check("an editor with one red seat passes",
          "editors with >= 1 red point           1" in out)
    check("the tie on the diagonal is reported as a widening of the gate",
          "x >= y and x >= 1: 2 points, 2 editors" in out)
    check("the widened gate still refuses a year with no co-author at all",
          not report.passes_with_ties([{"year": 2010, "x": 0, "y": 0}])
          and report.passes_with_ties([{"year": 2010, "x": 2, "y": 2}]))


def test_publishers():
    print("\n-- per publisher --")
    rows = report.rank_corpus(corpus(), inout_gate=False)
    rows[0] = {**rows[0], "publishers": "acm|ieee"}
    out = captured(report.print_publishers, rows, rows[:1])
    check("an editor on both publishers' boards is counted under each",
          "acm              3            1" in out and "ieee             1            1" in out)
    check("...and reported once as such", "more than one publisher: 1" in out)


def test_sweeps_run():
    print("\n-- the sweeps on a corpus where no editor remains --")
    data = corpus()
    rows = report.rank_corpus(data)
    left = report.remaining(rows)
    out = captured(report.print_sweeps, data, rows, left,
                   {r["ident"]: i for i, r in enumerate(left)})
    if left:
        check("(no editor was expected to remain in this corpus)", False)
    check("with no remaining editor the sweeps fall back to the head of the ranking",
          "(no editor is below" in out)
    check("every sweep section is printed",
          all(h in out for h in ("ALPHA SENSITIVITY", "PRIOR SENSITIVITY",
                                 "SHAPE OF m(t)", "RANKING STABILITY",
                                 "HABIT BOUNDARY", "DEFINITION SENSITIVITY")))
    check("the boundary table has a row without the single habit and one per N_min",
          "  none  " in out and all(f"  {n:<6}" in out for n in cfg.HABIT_MIN_SWEEP))
    check("the alpha table has one row per swept alpha",
          all(f"  {a:<6}" in out for a in cfg.ALPHA_SWEEP))


def habit_corpus():
    """corpus() with habit counts: E1's co-author has few single collaborators, E2's
    many; and other editors' co-authors fill journal J well past N_min."""
    data = corpus()
    traces = dict(data["coauthorships"])
    traces["E1||J||a"] = {**traces["E1||J||a"], "n_collaborators": 99,
                          "n_single_collaborators": 9}
    traces["E2||J||b"] = {**traces["E2||J||b"], "n_collaborators": 99,
                          "n_single_collaborators": 89}
    for i in range(40):
        traces[f"O||J||o{i}"] = {**trace("O", f"o{i}", "outside_5plus", 1.0, outside=6,
                                         n_collaborators=49,
                                         n_single_collaborators=24 + i % 3)}
    traces["O||J||k0"] = trace("O", "k0", "single", 0.5, n_collaborators=60,
                               n_single_collaborators=0)
    traces["O||J||small"] = trace("O", "small", "single", 1.0, n_collaborators=5,
                                  n_single_collaborators=5)
    index = {e: [k for k in traces if k.startswith(e + "|")] for e in ("E1", "E2", "E3", "O")}
    editors = {**data["editors"], "O": {"n_own_journal_papers": 40, "is_pid": False,
                                        "inout_points": [{"year": 2010, "x": 1, "y": 9}]}}
    return {**data, "coauthorships": traces, "editor_index": index, "editors": editors}


def test_habit_ratio_bins():
    print("\n-- the bins of the habit ratio --")
    check("an edge belongs to the bin above it",
          [report.habit_ratio_bin(r, [0.5, 1.0]) for r in (0.1, 0.5, 0.99, 1.0, 7)]
          == [0, 1, 1, 2, 2])
    check("the labels name every bin, the open ends included",
          report.habit_ratio_labels([0.25, 0.5, 2.0]) == ["<0.25", "0.25-0.5", "0.5-2", ">2"])
    details = [{"habit_ratio": 0.4, "paper_count": 1.0, "collab_class": "single",
                "single_p": 0.04, "journal_single_p": 0.1},
               {"habit_ratio": 0.6, "paper_count": 3.0, "collab_class": "outside_1",
                "single_p": 0.06, "journal_single_p": 0.1},
               {"habit_ratio": 1.5, "paper_count": 2.0, "collab_class": "single",
                "single_p": 0.15, "journal_single_p": 0.1}]
    rows = report.calibration(details, edges=[1.0])
    check("the calibration has one row per non-empty bin",
          [r["bin"] for r in rows] == ["<1", ">1"])
    low = rows[0]
    check("...with means weighted by paper count and the observed `single` share",
          approx(low["paper_count"], 4.0) and approx(low["habit_ratio"], 0.55)
          and approx(low["observed"], 0.25) and approx(low["predicted"], 0.055)
          and approx(low["journal"], 0.1))


def test_habit_reports():
    print("\n-- the reports on the single habit --")
    data = habit_corpus()
    ungated = report.rank_corpus(data, inout_gate=False)
    out = captured(report.print_coverage, data)
    check("coverage: the share of the paper count whose co-author reaches N_min",
          f"{'acm':<10}{45:>9}{46.5:>10.1f}" in out
          and f"{report.pct(43.5, 46.5):>12}" in out)
    out = captured(report.print_typical_habit, report.reference(data), ungated)
    check("typical habit: J has its own value, no journal falls back",
          "1 journals: 1 with their own typical habit" in out and "0 fall back" in out)
    out = captured(report.print_no_single_collaborators, ungated)
    check("k_A = 0: the one co-author without a single collaborator is reported",
          "1 co-authorships, paper count 0.50" in out and "collaborators 60" in out)
    out = captured(report.print_calibration, ungated, report.reference(data))
    check("calibration: a table over all publishers and one per publisher",
          "all publishers: 43 adjusted" in out and "acm: 43 adjusted" in out)
    default = {r["ident"]: i for i, r in enumerate(report.remaining(ungated))}
    out = captured(report.print_habit_sweep, data, default, default)
    check("the ablation and one line per boundary, gated and not",
          out.count(", gate ") == 1 + len(cfg.HABIT_MIN_SWEEP)
          and out.count(", no gate ") == 1 + len(cfg.HABIT_MIN_SWEEP)
          and "adjusted w 0.0%" in out)
    by_id = {r["ident"]: r for r in ungated}
    off = {r["ident"]: r for r in report.rank_corpus(data, inout_gate=False,
                                                     habit_min=math.inf)}
    check("a co-author with few single collaborators makes a `single` co-authorship count "
          "more against the baseline; one without habit counts leaves the score as it was",
          by_id["E1"]["woe"] < off["E1"]["woe"] and by_id["E3"]["woe"] == off["E3"]["woe"])
    out = captured(report.print_count_ablation, data, ungated)
    check("the count comparison names the network without the single habit",
          "network without the single habit" in out)


def test_ranking_head():
    print("\n-- the head of the ranking --")
    rows = [{"p_baseline": p} for p in (0.1, 0.3, 0.6, 0.92, 0.97)]
    out = captured(report.print_ranking_head, rows, "x")
    check("#1, the range of the next ones, and the counts below each level",
          "#1 P=0.1000" in out and "#2-#5 P 0.3000-0.9700" in out
          and "below 0.5: 2" in out and "below 0.9: 3" in out
          and f"below the prior {cfg.PRIOR}: 4" in out)


def main():
    test_sweep_settings()
    test_reclassify()
    test_stability_line()
    test_gate_report()
    test_publishers()
    test_sweeps_run()
    test_habit_ratio_bins()
    test_habit_reports()
    test_ranking_head()
    print("\nRESULT:", "ALL PASS" if _failures == 0 else f"{_failures} FAILURE(S)")
    raise SystemExit(1 if _failures else 0)


if __name__ == "__main__":
    main()
