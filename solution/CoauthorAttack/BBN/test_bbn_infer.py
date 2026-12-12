"""
Tests for bbn_infer.py, on a synthetic corpus. No data file needed.

    python test_bbn_infer.py
"""

from __future__ import annotations

import math

import bbn_infer as infer

_failures = 0


def check(label, condition):
    global _failures
    if not condition:
        _failures += 1
    print(f"  [{'PASS' if condition else 'FAIL'}] {label}")


def approx(a, b, tol=1e-6):
    return abs(a - b) <= tol


# --- the synthetic corpus --------------------------------------------------
# A three-class model is enough to exercise the machinery, which is generic over
# the classes. Journal J1's baseline INCLUDES the scored editor's own co-authorships, as
# the extract emits them; leave-one-editor exclusion takes them back out again.

CLASSES = ["outside", "repeated", "single"]
JOURNALS = {"J1": {"publisher": "acm", "baseline_counts": {
    "established": {"outside": 300.0, "repeated": 60.0, "single": 40.0},
    "junior": {"outside": 40.0, "repeated": 20.0, "single": 60.0},
}}}
ALPHA = 0.20
MANIP = {"outside": 0.0, "repeated": 0.15, "single": 0.85}


def corpus(journals=JOURNALS, **extra):
    return {"config": {"classes": CLASSES, "repeated_min": 2, "junior_max_pubs": 10},
            "journals": journals, **extra}


def ref(journals=JOURNALS):
    return infer.reference(corpus(journals))


REF = ref()


def trace(collab_class, paper_count, record="established", coauthor="c", inside=1, outside=0,
          journal="J1", **extra):
    return {"journal": journal, "collab_class": collab_class, "paper_count": paper_count,
            "career_stage": record,
            "coauthor_id": coauthor, "coauthor_name": coauthor, "editor_id": "E",
            "n_shared_inside": inside, "n_shared_outside": outside,
            "n_shared_outside_strict": outside,
            "n_shared_own_journal": 1, "coauthor_pubs": 50, **extra}


def posterior(traces, alpha=ALPHA, prior=infer.PRIOR, r=REF):
    return infer.score_editor(traces, r, alpha, prior, manip=MANIP)[0]


def ranking_corpus():
    """Three editors in J1: E1 with one locked co-authorship below the diagonal, E2
    with one outside co-authorship and a red board seat, and E3 without gate points."""
    traces = {
        "E1||J1||a": {**trace("single", 3.0, coauthor="a"), "editor_id": "E1"},
        "E2||J1||b": {**trace("outside", 3.0, coauthor="b", outside=2), "editor_id": "E2"},
        "E3||J1||c": {**trace("repeated", 1.0, coauthor="c", inside=2), "editor_id": "E3"},
    }
    return corpus(
        coauthorships=traces,
        editor_index={"E1": ["E1||J1||a"], "E2": ["E2||J1||b"], "E3": ["E3||J1||c"]},
        editor_labels={"E1": "Ed One", "E2": "Ed Two", "E3": "Ed Three"},
        editors={
            "E1": {"n_own_journal_papers": infer.MIN_OWN_JOURNAL_PAPERS, "is_pid": False,
                   "inout_points": [{"year": 2010, "x": 1, "y": 5}]},
            "E2": {"n_own_journal_papers": infer.MIN_OWN_JOURNAL_PAPERS, "is_pid": True,
                   "inout_points": [{"year": 2010, "x": 0, "y": 3},
                                    {"year": 2011, "x": 4, "y": 2}]},
            "E3": {"n_own_journal_papers": infer.MIN_OWN_JOURNAL_PAPERS, "is_pid": False},
        })


# --- the likelihood ratio ---------------------------------------------------

def test_likelihood_ratios():
    print("\n-- the likelihood ratio of one co-authorship --")
    gdist, _ = infer.baseline_dist(REF, "J1", "established", [])
    check(f"LR_outside == 1/(1-alpha) = {1 / (1 - ALPHA):.5f} "
          f"(got {infer.trace_lr('outside', gdist, ALPHA, MANIP):.8f})",
          approx(infer.trace_lr("outside", gdist, ALPHA, MANIP), 1 / (1 - ALPHA), 1e-9))
    check("LR_single < 1 (a locked co-authorship counts against the baseline)",
          infer.trace_lr("single", gdist, ALPHA, MANIP) < 1)
    check("LR_repeated sits between the two (partial dampening)",
          infer.trace_lr("single", gdist, ALPHA, MANIP)
          < infer.trace_lr("repeated", gdist, ALPHA, MANIP)
          < infer.trace_lr("outside", gdist, ALPHA, MANIP))
    check("the reference smooths every baseline into a distribution",
          approx(sum(gdist.values()), 1.0))


# --- the single habit ------------------------------------------------------------

N_MIN = int(infer.FALLBACK_MIN_N)


def habit_trace(editor, journal, paper_count, n, k, collab_class="single"):
    """A co-authorship whose co-author has n collaborators, k of them single ones."""
    return {**trace(collab_class, paper_count, coauthor=f"{editor}{journal}{n}-{k}",
                    journal=journal),
            "editor_id": editor, "n_collaborators": n, "n_single_collaborators": k}


def share(n, k):
    return (k + 0.5) / (n + 1)


def habit_corpus():
    """ACM journals J1 (well populated) and J2 (thin), IEEE journal I1. E sits on
    J1 and J2; O1..O4 are other editors. Two co-authors are below N_MIN."""
    others = [habit_trace("O1", "J1", 20.0, 39, 19), habit_trace("O2", "J1", 20.0, 39, 29),
              habit_trace("O3", "J2", 10.0, 39, 14), habit_trace("O4", "I1", 40.0, 39, 39),
              habit_trace("O1", "J1", 5.0, N_MIN - 1, 0), habit_trace("O3", "J2", 5.0, 3, 3)]
    mine = [habit_trace("E", "J1", 10.0, 39, 9), habit_trace("E", "J2", 4.0, 59, 50)]
    traces = {f"{n['editor_id']}||{n['journal']}||{n['coauthor_id']}": n
             for n in others + mine}
    journals = {**JOURNALS,
                "J2": {"publisher": "acm", "baseline_counts": {"established": {
                    "outside": 10.0, "repeated": 2.0, "single": 7.0}}},
                "I1": {"publisher": "ieee", "baseline_counts": {"established": {
                    "outside": 30.0, "repeated": 0.0, "single": 10.0}}}}
    index = {}
    for key, n in traces.items():
        index.setdefault(n["editor_id"], []).append(key)
    return corpus(journals, coauthorships=traces, editor_index=index,
                  editors={e: {"n_own_journal_papers": infer.MIN_OWN_JOURNAL_PAPERS}
                           for e in index}), mine


def test_single_habit():
    print("\n-- the co-author's single habit --")
    check("the habit is (k + 0.5) / (n + 1)",
          approx(infer.single_habit({"n_collaborators": 39, "n_single_collaborators": 9}),
                 9.5 / 40))
    zero = infer.single_habit({"n_collaborators": 40, "n_single_collaborators": 0})
    check(f"the pseudo-count keeps the habit above 0 when k = 0 (got {zero:.4f})",
          zero > 0 and approx(zero, 0.5 / 41))
    check("...and below 1 when every collaborator is a single collaborator",
          infer.single_habit({"n_collaborators": 40, "n_single_collaborators": 40}) < 1)
    check("N_min collaborators qualify, one fewer do not, no network never",
          infer.qualifies({"n_collaborators": N_MIN}, N_MIN)
          and not infer.qualifies({"n_collaborators": N_MIN - 1}, N_MIN)
          and not infer.qualifies({"n_collaborators": None}, 0))


def test_typical_habit():
    print("\n-- the typical habit: leave-one-editor-out and the publisher fallback --")
    data, mine = habit_corpus()
    r = infer.reference(data)
    others_acm = 20 * share(39, 19) + 20 * share(39, 29) + 10 * share(39, 14)
    with_mine = others_acm + 10 * share(39, 9) + 4 * share(59, 50)
    whole, level = infer.typical_habit(r, "J1", [])
    expected = (20 * share(39, 19) + 20 * share(39, 29) + 10 * share(39, 9)) / 50
    check(f"J1's typical habit is the mean habit, weighted by paper count, of its qualifying "
          f"co-authorships ({whole:.4f})", level == "journal" and approx(whole, expected))
    loo, level = infer.typical_habit(r, "J1", mine)
    check(f"leaving the editor out removes their own co-authorships ({loo:.4f})",
          level == "journal"
          and approx(loo, (20 * share(39, 19) + 20 * share(39, 29)) / 40))
    pooled, level = infer.typical_habit(r, "J2", [])
    thin, level_mine = infer.typical_habit(r, "J2", mine)
    check(f"a journal below N_min falls back to its publisher (got {level}, "
          f"{level_mine} with the editor left out)", level == level_mine == "pooled")
    check("...whose pool is the ACM journals only, without the editor's own "
          "co-authorships", approx(thin, others_acm / 50)
          and approx(pooled, with_mine / 64))
    check("a publisher with no qualifying paper count gives no typical habit",
          infer.typical_habit(infer.reference(corpus()), "J1", []) == (None, ""))
    off = infer.reference(data, habit_min=math.inf)
    check("habit_min = inf leaves the sums empty",
          off.habit_journal == {} and off.habit_pooled == {})


def test_adjusted_column():
    print("\n-- the adjusted baseline distribution --")
    gdist, _ = infer.baseline_dist(REF, "J1", "established", [])
    odds = gdist["single"] / (1 - gdist["single"])
    for habit_ratio in (0.1, 0.8, 1.0, 1.7):
        g = infer.adjusted_column(gdist, habit_ratio)
        new_odds = g["single"] / (1 - g["single"])
        check(f"habit ratio {habit_ratio}: the odds of g_i(single) are the journal's times "
              f"the ratio and the column sums to 1",
              approx(new_odds, odds * habit_ratio) and approx(sum(g.values()), 1.0))
    g = infer.adjusted_column(gdist, 1.7)
    check("the other classes are rescaled by one common factor",
          approx(g["outside"] / gdist["outside"], g["repeated"] / gdist["repeated"]))
    huge = infer.adjusted_column(gdist, 1e6)
    check("a huge habit ratio keeps g_i(single) below 1 and the column summing to 1",
          huge["single"] < 1 and approx(sum(huge.values()), 1.0))
    check("for a rare `single` the odds scaling is close to scaling the probability",
          abs(infer.odds_scaled(0.02, 1.5) - 0.03) < 0.001)
    check("for a common `single` it leaves the other classes room (0.6 at ratio 1.5 gives 0.692)",
          approx(infer.odds_scaled(0.6, 1.5), 2.25 / 3.25))

    data, _ = habit_corpus()
    r = infer.reference(data)
    j1 = [n for n in data["coauthorships"].values()
          if n["journal"] == "J1" and infer.qualifies(n, N_MIN)]
    gj, _ = infer.baseline_dist(r, "J1", "established", [])
    singles = [infer.adjusted_dist(r, n, gj, [])[0]["single"] for n in j1]
    mean = (sum(g * n["paper_count"] for g, n in zip(singles, j1))
            / sum(n["paper_count"] for n in j1))
    check(f"over the journal's own qualifying paper count, g_i(single) averages a little below "
          f"g(single|j), as the odds scaling is concave ({mean:.5f} vs {gj['single']:.5f})",
          0.95 * gj["single"] < mean <= gj["single"])

    below = habit_trace("E", "J1", 1.0, N_MIN - 1, 0)
    check("a co-author below N_min keeps the journal's column",
          infer.adjusted_dist(r, below, gj, [below]) == (gj, None, ""))
    low = habit_trace("E", "J1", 1.0, 99, 5)
    high = habit_trace("E", "J1", 1.0, 99, 90)
    lr_low = infer.trace_lr("single", infer.adjusted_dist(r, low, gj, [])[0], ALPHA, MANIP)
    lr_high = infer.trace_lr("single", infer.adjusted_dist(r, high, gj, [])[0], ALPHA, MANIP)
    check("a `single` co-authorship counts more against the baseline with a co-author who "
          "rarely has single collaborators than with one who often does", lr_low < lr_high)
    check("an outside co-authorship keeps LR = 1/(1-alpha) whatever the co-author's habit",
          approx(infer.trace_lr("outside", infer.adjusted_dist(r, low, gj, [])[0],
                               ALPHA, MANIP), 1 / (1 - ALPHA)))


def test_no_qualifying_node_is_the_tie_model():
    print("\n-- with no co-author over the boundary, no single habit --")
    data, _ = habit_corpus()
    small = {k: {**n, "n_collaborators": min(n["n_collaborators"], N_MIN - 1)}
             for k, n in data["coauthorships"].items()}
    data = {**data, "coauthorships": small}
    rows = infer.rank_corpus(data, ALPHA, manip=MANIP, inout_gate=False)
    check("no co-authorship is adjusted", not any(d["adjusted"] for r in rows for d in r["detail"]))
    plain = infer.rank_corpus(data, ALPHA, manip=MANIP, inout_gate=False,
                              habit_min=math.inf)
    check("every score equals the scoring with the adjustment switched off",
          [(r["ident"], r["woe"]) for r in rows] == [(r["ident"], r["woe"]) for r in plain])
    r = infer.reference(data)
    by_hand = {}
    for e, ids in data["editor_index"].items():
        own = [small[i] for i in ids]
        by_hand[e] = math.log(infer.PRIOR / (1 - infer.PRIOR)) + sum(
            n["paper_count"] * math.log(infer.trace_lr(
                n["collab_class"], infer.baseline_dist(r, n["journal"], "established", own)[0],
                ALPHA, MANIP)) for n in own)
    check("...and the model by hand: log prior odds + SUM w * log LR(t)",
          all(approx(row["woe"] * math.log(10), by_hand[row["ident"]]) for row in rows))

    full, _ = habit_corpus()
    adjusted = {r["ident"]: r for r in infer.rank_corpus(full, ALPHA, manip=MANIP,
                                                         inout_gate=False)}
    off = {r["ident"]: r for r in infer.rank_corpus(full, ALPHA, manip=MANIP,
                                                    inout_gate=False, habit_min=math.inf)}
    check("with qualifying co-authors the score does move",
          not approx(adjusted["E"]["woe"], off["E"]["woe"]))
    d = {x["journal"]: x for x in adjusted["E"]["detail"]}
    check("the detail records the habit ratio, the journal's and the adjusted g, and the "
          "typical habit's level",
          d["J1"]["adjusted"] and d["J1"]["habit_level"] == "journal"
          and d["J2"]["habit_level"] == "pooled"
          and approx(d["J2"]["single_p"],
                     infer.odds_scaled(d["J2"]["journal_single_p"], d["J2"]["habit_ratio"]),
                     1e-5))


def test_load_accumulation():
    """One 4-author paper (4 co-authorships of paper count 1/4) must move the score by exactly as
    much as one 1-co-author paper in the same class."""
    print("\n-- the paper count in the score --")
    big_paper = [trace("single", 0.25, coauthor=f"c{i}") for i in range(4)]
    small_paper = [trace("single", 1.0)]
    check(f"a 4-co-author paper scores exactly like a 1-co-author paper "
          f"({posterior(big_paper):.6f} vs {posterior(small_paper):.6f})",
          approx(posterior(big_paper), posterior(small_paper)))
    check("...and both are more suspicious than the prior",
          posterior(big_paper) < infer.PRIOR)
    check("two locked papers beat one",
          posterior([trace("single", 2.0)]) < posterior(small_paper))
    check("an outside co-authorship raises P(H=1 | E) above the prior",
          posterior([trace("outside", 1.0)]) > infer.PRIOR)
    check("a locked paper plus an outside co-authorship is milder than the locked paper alone",
          posterior([trace("single", 1.0), trace("outside", 1.0)])
          > posterior(small_paper))
    _, log_odds, detail = infer.score_editor(big_paper, REF, ALPHA, manip=MANIP)
    check("the detail carries one record per co-authorship, with its contribution",
          len(detail) == 4 and approx(sum(d["weighted_log_lr"] for d in detail),
                                      log_odds - infer.score_editor([], REF, ALPHA)[1],
                                      1e-4))


# --- the baseline ------------------------------------------------------------

def test_baseline_fallback():
    print("\n-- leave-one-editor-out and the fallback levels --")
    own = [trace("single", 30.0)]
    excluded, _ = infer.baseline_dist(REF, "J1", "established", own)
    included, level = infer.baseline_dist(REF, "J1", "established", [])
    check("exclusion shrinks the editor's own class in the baseline",
          excluded["single"] < included["single"])
    check(f"a well-populated journal is the first level (got {level})",
          level == "journal")

    # The rule the docstring promises: FALLBACK_MIN_N is checked AFTER exclusion.
    own_journal = {"J3": {"publisher": "acm", "baseline_counts": {"established": {
        "outside": 5.0, "repeated": 0.0, "single": 30.0}}}}
    r = ref({**JOURNALS, **own_journal})
    mine = [trace("single", 30.0, journal="J3")]
    _, level_alone = infer.baseline_dist(r, "J3", "established", [])
    _, level_mine = infer.baseline_dist(r, "J3", "established", mine)
    check(f"a journal with a paper count of 35 passes N_min on its own (got {level_alone})",
          level_alone == "journal")
    check(f"...but not once the editor who IS 30 of it is taken out (got {level_mine})",
          level_mine == "pooled")
    pooled_dist, _ = infer.baseline_dist(r, "J3", "established", mine)
    check("the pooled fallback also leaves the editor out",
          pooled_dist["single"]
          < infer.baseline_dist(r, "J3", "established", [],
                               condition_on_career_stage=False)[0]["single"])

    thin = {"J2": {"publisher": "acm", "baseline_counts": {
        "junior": {"outside": 1.0, "repeated": 0.0, "single": 2.0}}}}
    r = ref({**JOURNALS, **thin})
    _, level = infer.baseline_dist(r, "J2", "junior", [])
    check(f"a thin journal falls back to pooled (got {level})", level == "pooled")
    _, level = infer.baseline_dist(r, "J2", "junior", [], condition_on_career_stage=True)
    check(f"conditioned on career stage, a thin journal falls back to "
          f"pooled:career_stage first (got {level})", level == "pooled:career_stage")
    ieee = {"I1": {"publisher": "ieee", "baseline_counts": {
        "junior": {"outside": 0.0, "repeated": 0.0, "single": 5.0}}}}
    dist, level = infer.baseline_dist(ref({**JOURNALS, **ieee}), "I1", "junior", [])
    check(f"a thin journal falls back to its own publisher's pool, not another's "
          f"(got {level}, single={dist['single']:.3f})",
          level == "pooled" and approx(dist["single"], 5.5 / 6.5))
    _, level = infer.baseline_dist(infer.reference(corpus({})), "JX", "junior", [])
    check(f"an unknown journal with no pooled data still returns a distribution "
          f"(got {level})", level == "pooled")


def test_publishers_kept_apart():
    print("\n-- publishers are scored apart --")
    thin = {"J2": {"publisher": "acm", "baseline_counts": {"established": {
        "outside": 1.0, "repeated": 0.0, "single": 2.0}}}}
    ieee = {"I1": {"publisher": "ieee", "baseline_counts": {"established": {
        "outside": 0.0, "repeated": 0.0, "single": 500.0}}}}
    acm_trace = [trace("single", 1.0, journal="J2")]
    alone = posterior(acm_trace, r=ref({**JOURNALS, **thin}))
    together = posterior(acm_trace, r=ref({**JOURNALS, **thin, **ieee}))
    check("an ACM editor's posterior is unchanged when IEEE journals are added",
          approx(alone, together, 1e-12))
    both = posterior(acm_trace + [trace("single", 1.0, journal="I1")],
                     r=ref({**JOURNALS, **thin, **ieee}))
    check("an editor on both publishers' boards adds up the evidence of both",
          not approx(both, together))


def test_career_stage_is_not_a_parent():
    """The count is measured as of the dump rather than as of the paper, so the
    default marginalizes over career stage; the switch exists for the diagnostic."""
    print("\n-- the co-author's career stage --")
    lr_est = infer.trace_lr("single", infer.baseline_dist(
        REF, "J1", "established", [])[0], ALPHA, MANIP)
    lr_jun = infer.trace_lr("single", infer.baseline_dist(
        REF, "J1", "junior", [])[0], ALPHA, MANIP)
    check(f"career stage does not change the LR by default "
          f"(junior {lr_jun:.4f} == established {lr_est:.4f})", approx(lr_jun, lr_est))

    lr_est_s = infer.trace_lr("single", infer.baseline_dist(
        REF, "J1", "established", [], condition_on_career_stage=True)[0], ALPHA, MANIP)
    lr_jun_s = infer.trace_lr("single", infer.baseline_dist(
        REF, "J1", "junior", [], condition_on_career_stage=True)[0], ALPHA, MANIP)
    check(f"with condition_on_career_stage=True, `single` is milder for a junior co-author "
          f"(LR {lr_jun_s:.3f} > {lr_est_s:.3f})", lr_jun_s > lr_est_s)
    _, level = infer.baseline_dist(REF, "J1", "established", [], condition_on_career_stage=True)
    check(f"condition_on_career_stage=True reaches the journal:career_stage level (got {level})",
          level == "journal:career_stage")


def test_recent_period():
    """J1's paper count of 520 holds 40 of recent co-authorships, 30 of them `single`."""
    print("\n-- recent and older co-authorships --")
    recent = {"E1||J1||a": {**trace("single", 30.0, coauthor="a", first_year=2025),
                            "editor_id": "E1"},
              "E1||J1||b": {**trace("outside", 10.0, coauthor="b", first_year=2026),
                            "editor_id": "E1"},
              "E2||J1||c": {**trace("single", 5.0, coauthor="c", first_year=2010),
                            "editor_id": "E2"}}
    r = infer.reference(corpus(coauthorships=recent), recent_from=2025)
    check("a co-authorship from recent_from on is recent, one before it or undated is not",
          infer.period(recent["E1||J1||a"], 2025) == "recent"
          and infer.period(recent["E2||J1||c"], 2025) == "older"
          and infer.period(trace("single", 1.0), 2025) == "older"
          and infer.period(recent["E1||J1||a"], None) is None)

    new, level_new = infer.baseline_dist(r, "J1", "established", [], when="recent")
    old, level_old = infer.baseline_dist(r, "J1", "established", [], when="older")
    check(f"a recent co-authorship is judged against the journal's recent ones "
          f"(got {level_new}, single={new['single']:.3f})",
          level_new == "journal:recent" and approx(new["single"], 30.5 / 41.5))
    check(f"an older one against the rest of the journal "
          f"(got {level_old}, single={old['single']:.3f})",
          level_old == "journal:older" and approx(old["single"], 70.5 / 481.5))
    _, level = infer.baseline_dist(r, "J1", "established", [recent["E1||J1||a"]],
                                  when="recent")
    check(f"with the editor's own recent paper count left out, too little is recent and the "
          f"whole journal is used (got {level})", level == "journal")

    one_new = [{**trace("single", 1.0), "first_year": 2025}]
    one_old = [{**trace("single", 1.0), "first_year": 2010}]
    check("a recent `single` co-authorship counts less against the editor than an older one",
          posterior(one_new, r=r) > posterior(one_old, r=r))
    off = infer.reference(corpus(coauthorships=recent), recent_from=None)
    check("without a split, the year does not matter",
          approx(posterior(one_new, r=off), posterior(one_old, r=off), 1e-12))


# --- ranking, gates and output ------------------------------------------------

def test_ranking():
    print("\n-- ranking, shares and the in/out gate --")
    rows = infer.rank_corpus(ranking_corpus(), ALPHA, infer.PRIOR, manip=MANIP,
                             inout_gate=False)
    check("ranking puts the locked editor first and the outside co-authorship last",
          [r["name"] for r in rows] == ["Ed One", "Ed Three", "Ed Two"])
    check("ranking is sorted ascending by weight of evidence",
          [r["woe"] for r in rows] == sorted(r["woe"] for r in rows))
    check("every ranking column is on every row",
          all(set(infer.RANKING_COLUMNS) <= set(r) for r in rows))
    check("a row carries its co-authorships and one detail record per co-authorship",
          all(len(r["detail"]) == r["n_coauthorships"] == len(r["traces"]) for r in rows))
    check("the pid column is filled only for a DBLP-identified editor",
          [r["pid"] for r in rows] == ["", "", "E2"])
    check("each row lists the publishers of the editor's journals",
          all(r["publishers"] == "acm" for r in rows))

    by_name = {r["name"]: r for r in rows}
    check("the in/out gate flag follows the year with the largest surplus on a board",
          by_name["Ed Two"]["passes_inout_gate"] and not by_name["Ed One"]["passes_inout_gate"]
          and by_name["Ed Two"]["inout_x"] == 4 and by_name["Ed Two"]["inout_year"] == 2011)
    check("an editor without gate points does not pass",
          not by_name["Ed Three"]["passes_inout_gate"])

    gated = infer.rank_corpus(ranking_corpus(), ALPHA, infer.PRIOR, manip=MANIP,
                              inout_gate=True)
    check("applying the in/out gate keeps only the editors with a red seat",
          [r["name"] for r in gated] == ["Ed Two"])
    check("...without changing their posterior",
          approx(gated[0]["p_baseline"], by_name["Ed Two"]["p_baseline"], 1e-12))

    few = ranking_corpus()
    few["editors"]["E3"]["n_own_journal_papers"] = infer.MIN_OWN_JOURNAL_PAPERS - 1
    kept = infer.rank_corpus(few, ALPHA, infer.PRIOR, manip=MANIP, inout_gate=False)
    check("an editor with fewer own-journal papers than n_min is not ranked",
          [r["name"] for r in kept] == ["Ed One", "Ed Two"])
    check("...and is ranked without the minimum",
          len(infer.rank_corpus(few, ALPHA, infer.PRIOR, manip=MANIP, inout_gate=False,
                                min_papers=0)) == 3)

    pointless = ranking_corpus()
    for info in pointless["editors"].values():
        info.pop("inout_points", None)
    try:
        infer.rank_corpus(pointless, manip=MANIP, inout_gate=True)
        stopped = False
    except SystemExit:
        stopped = True
    check("the gate refuses a corpus without in/out points instead of ranking nobody",
          stopped)

    shares, paper_count = infer.class_shares([trace("single", 3.0), trace("outside", 0.2),
                                       trace("outside", 0.2), trace("outside", 0.2)])
    check(f"class shares are weighted by paper count (single={shares['single']:.3f})",
          approx(shares["single"], 3.0 / 3.6) and approx(paper_count, 3.6))


def test_records():
    print("\n-- the scored records --")
    rows = infer.rank_corpus(ranking_corpus(), ALPHA, infer.PRIOR, manip=MANIP,
                             inout_gate=False)
    records = infer.editor_records(rows, threshold=0.9)
    check("one record per scored editor, in ranking order",
          [e["name"] for e in records] == [r["name"] for r in rows])
    check("the remains flag is P(H=1 | E) below the threshold",
          [e["remains"] for e in records]
          == [r["p_baseline"] < 0.9 for r in rows])
    many = [trace("single", 1.0, coauthor="a"), trace("outside", 1.0, coauthor="b"),
            trace("repeated", 1.0, coauthor="c")]
    row = {**rows[0], "traces": many,
           "detail": infer.score_editor(many, REF, ALPHA, manip=MANIP)[2]}
    contributions = [d["weighted_log_lr"] for d in
                     infer.editor_records([row])[0]["coauthorships"]]
    check("a record's co-authorships are listed most incriminating first",
          contributions == sorted(contributions) and contributions[0] < 0)


def test_inout_gate():
    print("\n-- the in/out boundary (figure 8.7) --")
    check("a year exactly on the diagonal does not pass (Westerbaan's x > y)",
          not infer.passes_inout_gate([{"year": 2010, "x": 3, "y": 3}]))
    check("one more co-author inside than outside passes",
          infer.passes_inout_gate([{"year": 2010, "x": 4, "y": 3}]))
    check("a year with one co-author inside and none outside passes",
          infer.passes_inout_gate([{"year": 2010, "x": 1, "y": 0}]))
    check("one red year carries an editor whose other years are blameless",
          infer.passes_inout_gate([{"year": 2010, "x": 1, "y": 9},
                                   {"year": 2011, "x": 4, "y": 2}]))
    check("more outside than inside in every year fails",
          not infer.passes_inout_gate([{"year": 2010, "x": 2, "y": 3}]))
    check("a year with no co-author at all (only solo papers) does not pass",
          not infer.passes_inout_gate([{"year": 2010, "x": 0, "y": 0}]))
    check("an editor who was never plotted is never a pass",
          not infer.passes_inout_gate(None) and not infer.passes_inout_gate([]))
    check("the largest surplus is the largest x - y, not the largest ratio",
          infer.max_surplus_point([{"year": 2010, "x": 2, "y": 1},
                               {"year": 2011, "x": 30, "y": 25}])["year"] == 2011)
    check("no points means no largest surplus", infer.max_surplus_point([]) is None)


def test_formatting():
    print("\n-- formatting --")
    check("a tiny posterior is never printed as 0.0000",
          infer.fmt_p(1e-7) == "1.00e-07" and infer.fmt_p(0.5) == "0.5000")
    check("extreme log-odds do not overflow, and 0 log-odds is P = 0.5",
          infer.log_odds_to_p(-800) == 0.0 and infer.log_odds_to_p(800) == 1.0
          and approx(infer.log_odds_to_p(0), 0.5))


def main():
    test_likelihood_ratios()
    test_single_habit()
    test_typical_habit()
    test_adjusted_column()
    test_no_qualifying_node_is_the_tie_model()
    test_load_accumulation()
    test_baseline_fallback()
    test_publishers_kept_apart()
    test_career_stage_is_not_a_parent()
    test_recent_period()
    test_ranking()
    test_records()
    test_inout_gate()
    test_formatting()
    print("\nRESULT:", "ALL PASS" if _failures == 0 else f"{_failures} FAILURE(S)")
    raise SystemExit(1 if _failures else 0)


if __name__ == "__main__":
    main()
