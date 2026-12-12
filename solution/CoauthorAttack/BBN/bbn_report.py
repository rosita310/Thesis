"""
Diagnostics and sensitivity sweeps over the scored corpus, printed to the console.

Reports: the remaining editors per publisher and journal, the exclusions, the in/out
gate, co-author career stage, the within-editor board-term control, the head of the
ranking, and the single habit (coverage, the typical habit, co-authors without a single
collaborator, calibration). Sweeps: alpha, pi, m(t), the single habit (off, and its
boundary), R_min and the `outside` reading, the co-author's record boundary, recency,
the entry conditions (gate and n_min), and the network against a count.

    python bbn_report.py [--in bbn/bbn_cs2_corpus.json]
"""

from __future__ import annotations

import math
import statistics
from collections import Counter, defaultdict

from bbn_extract import baseline_counts, classify, index_by_editor
from bbn_infer import (class_shares, corpus_path_argument, fmt_p, load_corpus, merge,
                       passes_inout_gate, qualifies, rank_corpus, reference, score_editor,
                       smooth, trace_lr, typical_habit)
from cs2_config import (ALPHA, ALPHA_SWEEP, COAUTHOR_MIN_PUBS_SWEEP, FALLBACK_MIN_N,
                        HABIT_MIN_SWEEP, HABIT_RATIO_BINS, HEAD_P_LEVELS, INOUT_GATE,
                        MANIP_DIST, MANIP_SWEEP, MIN_CONTROL_COAUTHORSHIPS, MIN_OWN_JOURNAL_PAPERS,
                        MIN_RECORD_SWEEP, OUTSIDE_READINGS, PRIOR, PRIOR_SWEEP, RECENT_FROM,
                        RECENT_FROM_SWEEP, REMAIN_THRESHOLD, REPEATED_SWEEP)
from dblp_extract import pct

# Console layout only.
SWEEP_PRINT_CAP = 12
LOWEST_PRINT_CAP = 3        # ungated editors described without names
JOURNAL_PRINT_CAP = 25
MIN_REMAINING_PER_JOURNAL = 5
HEAD_SIZE = 10              # the head of the ranking: #1 and the next nine
YEARS_PRINT_FROM = 2018     # first years before this one are printed together

NO_HABIT = math.inf         # a boundary no co-author reaches: no single habit


def passes_with_ties(points) -> bool:
    """The gate widened to the diagonal: x >= y and x >= 1."""
    return bool(points) and any(p["x"] >= max(p["y"], 1) for p in points)


# ---------------------------------------------------------------------------
# Reports
# ---------------------------------------------------------------------------

def print_publishers(rows, remaining_rows):
    """Ranked and remaining editors per publisher; an editor on boards of several
    publishers is counted under each."""
    ranked = Counter(p for r in rows for p in r["publishers"].split("|") if p)
    left = Counter(p for r in remaining_rows for p in r["publishers"].split("|") if p)
    both = sum(1 for r in rows if "|" in r["publishers"])
    print("\n=== PER PUBLISHER ===")
    print(f"  {'publisher':<10}{'ranked':>8}{'remaining':>13}")
    for publisher in sorted(ranked):
        print(f"  {publisher:<10}{ranked[publisher]:>8}{left[publisher]:>13}")
    print(f"  editors on boards of more than one publisher: {both}")


def print_journals(remaining_rows):
    """The journals the remaining editors concentrate in."""
    per_journal = Counter(journal for r in remaining_rows
                          for journal in {n["journal"] for n in r["traces"]})
    ranked = sorted(per_journal.items(), key=lambda kv: (-kv[1], kv[0]))
    print(f"\n=== JOURNALS BY #REMAINING EDITORS (>= {MIN_REMAINING_PER_JOURNAL}) ===")
    for journal, count in ranked[:JOURNAL_PRINT_CAP]:
        if count < MIN_REMAINING_PER_JOURNAL:
            break
        print(f"  {count:>5}  {journal[:60]}")


def print_gate(rows):
    """The in/out gate over every scored editor; `rows` must be the ranking with
    neither the gate nor a minimum record."""
    print("\n=== IN/OUT CO-AUTHOR GATE (fig. 8.7: x = in-journal co-authors, y = outside) ===")
    plotted = [r for r in rows if r.get("inout_points")]
    if not plotted:
        print("  unavailable: run `python bbn_extract.py --stage editor_authors`,")
        print("  then rebuild the corpus with --stage corpus.")
        return
    points = [p for r in plotted for p in r["inout_points"]]
    red = [p for p in points if passes_inout_gate([p])]
    passing = [r for r in plotted if r["passes_inout_gate"]]
    print(f"  editors plotted {len(plotted)} of {len(rows)}; "
          f"points (editor x year on a board) {len(points)}")
    print(f"  points in the red region x > y   {len(red):>6}"
          f"  ({pct(len(red), len(points))})")
    print(f"  editors with >= 1 red point      {len(passing):>6}"
          f"  ({pct(len(passing), len(plotted))})")
    ties = [r for r in plotted if passes_with_ties(r["inout_points"])]
    print(f"  ...with ties on the diagonal included, x >= y and x >= 1: "
          f"{sum(passes_with_ties([p]) for p in points)} points, {len(ties)} editors")
    print(f"  passing editors: median "
          f"{statistics.median(r['n_own_journal_papers'] for r in passing)} own-journal "
          f"papers, "
          f"{sum(r['n_own_journal_papers'] >= MIN_OWN_JOURNAL_PAPERS for r in passing)} "
          f"with >= {MIN_OWN_JOURNAL_PAPERS}")
    quiet = [r for r in passing
             if all(p["y"] == 0 for p in r["inout_points"] if passes_inout_gate([p]))]
    print(f"  ...of which {len(quiet)} pass only in years with nothing published outside "
          f"({len(remaining(at_least(quiet, MIN_OWN_JOURNAL_PAPERS)))} remaining)")
    margins = sorted((p["x"] - p["y"] for p in points), reverse=True)
    n = len(margins)
    print("  x - y at the top of the distribution: "
          + ", ".join(f"p{p}={margins[min(n - 1, int(n * (100 - p) / 100))]}"
                      for p in (99, 95, 90, 75, 50)))
    print(f"  (INOUT_GATE={INOUT_GATE}: "
          + ("only the passing editors are ranked below)" if INOUT_GATE
             else "every scored editor is ranked below)"))


def print_excluded(data):
    """What the corpus excluded before scoring, and why."""
    excluded = data.get("excluded_coauthorships")
    if not excluded:
        return
    kept = sum(n["paper_count"] for n in data["coauthorships"].values())
    dropped = sum(n["paper_count"] for n in excluded.values())
    print("\n=== EXCLUDED BEFORE SCORING ===")
    print(f"  co-authorships {len(excluded)}, paper count {dropped:.1f} "
          f"({pct(dropped, dropped + kept)} of the extracted evidence)")
    by_reason = defaultdict(lambda: [0, 0.0])
    for n in excluded.values():
        tally = by_reason[n["exclusion"]]
        tally[0] += 1
        tally[1] += n["paper_count"]
    for reason, (count, w) in sorted(by_reason.items(), key=lambda kv: -kv[1][1]):
        print(f"    {reason:<14}{count:>6} co-authorships{w:>10.1f} paper count")
    classes = Counter(n["collab_class"] for n in excluded.values())
    print("  the classes they would have contributed: "
          + ", ".join(f"{t}={classes.get(t, 0)}" for t in data["config"]["classes"]))


def print_record_diagnostic(rows, data, default_pos):
    """The class mix per co-author career stage, and the ranking conditioned on it."""
    traces = [n for r in rows for n in r["traces"]]
    stages = sorted({n["career_stage"] for n in traces})
    print("\n=== CO-AUTHOR CAREER STAGE (diagnostic; NOT a parent of the class) ===")
    print("  (the co-author's publications before their first one with the editor)")
    print(f"  {'career stage':<14}{'co-auth.':>9}{'w':>10}"
          + "".join(f"{t:>11}" for t in data["config"]["classes"]))
    for stage in stages:
        subset = [n for n in traces if n["career_stage"] == stage]
        shares, w = class_shares(subset)
        print(f"  {stage:<14}{len(subset):>9}{w:>10.1f}"
              + "".join(f"{shares.get(t, 0.0):>10.1%} " for t in data["config"]["classes"]))

    print("\n  what conditioning on it would do to the ranking:")
    report_stability("conditioned on career stage",
                     rank_corpus(data, condition_on_career_stage=True), default_pos)


def print_board_terms(rows, data):
    """The class mix before and during the board term, pooled and per editor."""
    controls = data.get("control_coauthorships", {})
    if not controls:
        print("\n=== WITHIN-EDITOR BOARD-TERM CONTROL: no pre-board co-authorships extracted ===")
        return
    board_traces = [n for r in rows for n in r["traces"]]
    scored = {r["ident"] for r in rows}
    control_traces = [n for n in controls.values() if n["editor_id"] in scored]
    s_shares, s_paper_count = class_shares(board_traces)
    c_shares, c_paper_count = class_shares(control_traces)

    print("\n=== WITHIN-EDITOR BOARD-TERM CONTROL (same editor, same journal, before the board) ===")
    print("  (a diagnostic, NOT evidence in the network)")
    print(f"  {'class':<12}{'during term':>15}{'before term':>15}{'shift':>10}")
    for t in data["config"]["classes"]:
        during, before = s_shares.get(t, 0.0), c_shares.get(t, 0.0)
        print(f"  {t:<12}{during:>14.1%}{before:>15.1%}{during - before:>+10.1%}")
    print(f"  paper count {s_paper_count:>14.1f}{c_paper_count:>15.1f}"
          f"   ({len({n['editor_id'] for n in control_traces})} editors have a control)")

    have = [r for r in rows if r["n_control_coauthorships"] >= MIN_CONTROL_COAUTHORSHIPS]
    print(f"\n  editors with >= {MIN_CONTROL_COAUTHORSHIPS} control co-authorships: {len(have)}"
          f" of {len(rows)}  <- the within-editor test is only available for these")
    if have:
        rose = sum(1 for r in have if r["share_single"] > r["control_share_single"])
        print(f"  ...whose `single` share ROSE on joining the board: {rose} "
              f"({pct(rose, len(have))})")


def print_ranking_head(rows, label):
    """P(H=1 | E) of #1, the range over the next nine, and how many editors fall
    below each level of HEAD_P_LEVELS and below the prior."""
    if not rows:
        return
    ps = [r["p_baseline"] for r in rows]
    nxt = ps[1:HEAD_SIZE]
    print(f"  {label:<8} ranked {len(rows)}; #1 P={fmt_p(ps[0])}"
          + (f", #2-#{len(nxt) + 1} P {fmt_p(min(nxt))}-{fmt_p(max(nxt))}" if nxt else "")
          + "".join(f"; below {q}: {sum(p < q for p in ps)}" for q in HEAD_P_LEVELS)
          + f"; below the prior {PRIOR}: {sum(p < PRIOR for p in ps)}")


def print_head(rows, ungated):
    print("\n=== THE HEAD OF THE RANKING ===")
    print_ranking_head(rows, "gate" if INOUT_GATE else "default")
    print_ranking_head(ungated, "no gate")


# ---------------------------------------------------------------------------
# The single habit
# ---------------------------------------------------------------------------

def paper_count_share(traces, keep) -> str:
    """The share of the paper count of `traces` for which `keep` holds, as a percentage."""
    total = sum(n["paper_count"] for n in traces)
    return pct(sum(n["paper_count"] for n in traces if keep(n)), total) if total else "-"


def print_coverage(data):
    """How much of the scored paper count has a co-author with N_min collaborators,
    per publisher and per class."""
    traces = list(data["coauthorships"].values())
    publishers = sorted({n.get("publisher", "") for n in traces})

    def adjusted(n):
        return qualifies(n, FALLBACK_MIN_N)

    print(f"\n=== SINGLE HABIT: COVERAGE "
          f"(co-authors with >= {FALLBACK_MIN_N:g} collaborators) ===")
    print(f"  {'publisher':<10}{'co-auth.':>9}{'w':>10}{'adjusted co-auth.':>18}"
          f"{'adjusted w':>12}{'no network':>12}")
    for label in publishers + ["all"]:
        group = [n for n in traces if label == "all" or n.get("publisher", "") == label]
        print(f"  {label:<10}{len(group):>9}{sum(n['paper_count'] for n in group):>10.1f}"
              f"{pct(sum(map(adjusted, group)), len(group)):>18}"
              f"{paper_count_share(group, adjusted):>12}"
              f"{paper_count_share(group, lambda n: not n.get('n_collaborators')):>12}")
    by_class = {t: [n for n in traces if n["collab_class"] == t]
                for t in data["config"]["classes"]}
    print("  adjusted share of the paper count per class: "
          + ", ".join(f"{t} {paper_count_share(group, adjusted)}"
                      for t, group in by_class.items()))


def print_typical_habit(ref, ungated):
    """The spread of the typical habit over the journals (each journal whole, no
    editor left out), and how often the scored co-authorships fall back to the
    publisher."""
    print("\n=== THE JOURNAL'S TYPICAL HABIT ===")
    for publisher in sorted(set(ref.publisher_of.values())):
        journals = [j for j, p in ref.publisher_of.items() if p == publisher]
        values = [typical_habit(ref, j, []) for j in journals]
        own = sorted(r for r, level in values if level == "journal")
        weighted, w = ref.habit_pooled.get(publisher, (0.0, 0.0))
        pooled = f"{weighted / w:.3f}" if w else "-"
        spread = (f"min {own[0]:.3f}, median {statistics.median(own):.3f}, "
                  f"max {own[-1]:.3f}" if own else "none")
        print(f"  {publisher:<6} {len(journals)} journals: {len(own)} with their own "
              f"typical habit "
              f"({spread}); {len(journals) - len(own)} fall back to the publisher's "
              f"{pooled}")
    details = adjusted_details(ungated)
    fallback = [d for d in details if d["habit_level"] == "pooled"]
    print(f"  scored, with the editor left out: {len(fallback)} of {len(details)} adjusted "
          f"co-authorships use the publisher's typical habit "
          f"({paper_count_share(details, lambda d: d['habit_level'] == 'pooled')} of their "
          f"paper count)")


def adjusted_details(rows):
    """The detail records of every adjusted co-authorship in `rows`."""
    return [d for r in rows for d in r["detail"] if d["adjusted"]]


def habit_ratio_bin(habit_ratio, edges=HABIT_RATIO_BINS) -> int:
    """Index of the bin of the habit ratio, given ascending exclusive upper edges."""
    for i, edge in enumerate(edges):
        if habit_ratio < edge:
            return i
    return len(edges)


def habit_ratio_labels(edges=HABIT_RATIO_BINS) -> list[str]:
    """'<0.25', '0.25-0.5', ..., '>2' for the bins of habit_ratio_bin."""
    return ([f"<{edges[0]:g}"] + [f"{a:g}-{b:g}" for a, b in zip(edges, edges[1:])]
            + [f">{edges[-1]:g}"])


def calibration(details, edges=HABIT_RATIO_BINS) -> list[dict]:
    """Per bin of the habit ratio, weighted by paper count over the adjusted
    co-authorships: its mean, the observed `single` share, the adjusted g_i(single) and
    the journal's g(single)."""
    bins = defaultdict(list)
    for d in details:
        bins[habit_ratio_bin(d["habit_ratio"], edges)].append(d)
    out = []
    for i, label in enumerate(habit_ratio_labels(edges)):
        group = bins.get(i, [])
        w = sum(d["paper_count"] for d in group)
        if not w:
            continue

        def mean(key):
            return sum(d[key] * d["paper_count"] for d in group) / w

        out.append({"bin": label, "coauthorships": len(group), "paper_count": w,
                    "habit_ratio": mean("habit_ratio"),
                    "observed": sum(d["paper_count"] for d in group
                                    if d["collab_class"] == "single") / w,
                    "predicted": mean("single_p"), "journal": mean("journal_single_p")})
    return out


def print_calibration_table(details, label):
    rows = calibration(details)
    print(f"\n  {label}: {len(details)} adjusted co-authorships, "
          f"paper count {sum(d['paper_count'] for d in details):.1f}")
    print(f"  {'ratio':>9}{'co-auth.':>9}{'w':>9}{'mean ratio':>11}{'obs single':>12}"
          f"{'g_i(single)':>13}{'journal g':>11}{'obs/pred':>10}")
    for r in rows:
        print(f"  {r['bin']:>9}{r['coauthorships']:>9}{r['paper_count']:>9.1f}"
              f"{r['habit_ratio']:>11.2f}"
              f"{r['observed']:>12.3f}{r['predicted']:>13.3f}{r['journal']:>11.3f}"
              f"{r['observed'] / r['predicted']:>10.2f}")
    total = sum(r["paper_count"] for r in rows)
    if total:
        print(f"  {'all':>9}{len(details):>9}{total:>9.1f}"
              f"{sum(r['habit_ratio'] * r['paper_count'] for r in rows) / total:>11.2f}"
              + "".join(f"{sum(r[k] * r['paper_count'] for r in rows) / total:>{width}.3f}"
                        for k, width in (("observed", 12), ("predicted", 13),
                                         ("journal", 11))))


def print_calibration(ungated, ref):
    """Observed against adjusted g_i(single), over every scored editor."""
    details = adjusted_details(ungated)
    print("\n=== CALIBRATION OF THE SINGLE HABIT (bins of the habit ratio) ===")
    print("  (obs single = the share of `single` in the paper count of the adjusted "
          "co-authorships;")
    print("   g_i(single) = the model's g(single|j) with its odds times the habit ratio, "
          "journal g = g(single|j) unadjusted;")
    print("   both with the editor left out, as scored; the evidence is not baseline-only)")
    print_calibration_table(details, "all publishers")
    for publisher in sorted(set(ref.publisher_of.values())):
        print_calibration_table([d for d in details
                                 if ref.publisher_of.get(d["journal"]) == publisher],
                                publisher)


def print_no_single_collaborators(ungated):
    """Adjusted co-authors with no single collaborator: their habit rests on the
    pseudo-count alone."""
    zero = [d for d in adjusted_details(ungated) if d["n_single_collaborators"] == 0]
    print("\n=== ADJUSTED CO-AUTHORS WITH NO SINGLE COLLABORATOR (k_A = 0) ===")
    if not zero:
        print("  none")
        return
    habit_ratios = sorted(d["habit_ratio"] for d in zero)
    by_ratio = sorted(zero, key=lambda d: d["habit_ratio"])
    print(f"  {len(zero)} co-authorships, paper count "
          f"{sum(d['paper_count'] for d in zero):.2f}; "
          f"habit ratio {', '.join(f'{r:.3f}' for r in habit_ratios)}; collaborators "
          f"{', '.join(str(d['n_collaborators']) for d in by_ratio)}; "
          f"classes {dict(Counter(d['collab_class'] for d in zero))}")


def print_habit_sweep(data, default_pos, ungated_pos):
    """The remaining editors without the single habit and at other boundaries, against
    the default's (gated and ungated)."""
    traces = list(data["coauthorships"].values())
    print(f"\n=== SINGLE HABIT: ABLATION AND BOUNDARY "
          f"(default: N_min = {FALLBACK_MIN_N:g}) ===")
    variants = [("no single habit", NO_HABIT)] + [
        (f"N_min = {n:g}", n) for n in HABIT_MIN_SWEEP]
    for label, habit_min in variants:
        ungated = rank_corpus(data, inout_gate=False, habit_min=habit_min)
        gated = [r for r in ungated if r["passes_inout_gate"]]
        share = paper_count_share(traces, lambda n: qualifies(n, habit_min))
        report_stability(f"{label}, gate", gated, default_pos,
                         extra=f"adjusted w {share.strip()}")
        report_stability(f"{label}, no gate", ungated, ungated_pos)


# ---------------------------------------------------------------------------
# Sweeps
# ---------------------------------------------------------------------------

def reclassify_corpus(data, repeated_min, outside_reading="any"):
    """A copy of `data` with every co-authorship reclassified and the baselines rebuilt."""
    count = "n_shared_outside_strict" if outside_reading == "strict" else "n_shared_outside"

    def reclassify(traces):
        return {key: {**n, "collab_class": classify(n[count], n["n_shared_inside"],
                                                    repeated_min)}
                for key, n in traces.items()}

    traces = reclassify(data["coauthorships"])
    return {**data, "coauthorships": traces,
            "control_coauthorships": reclassify(data.get("control_coauthorships", {})),
            "journals": baseline_counts(traces)}


def with_traces(data, traces):
    """A copy of `data` scored on `traces` alone, with the baselines and the editor
    index rebuilt."""
    return {**data, "coauthorships": traces, "journals": baseline_counts(traces),
            "editor_index": dict(index_by_editor(traces))}


def print_record_boundary(data, default_pos, ungated_pos):
    """The remaining editors when co-authors with a shorter record are left out at
    other boundaries, against the default's (gated and ungated)."""
    short = {k: n for k, n in data.get("excluded_coauthorships", {}).items()
             if n["exclusion"] == "short_record"}
    candidates = {**data["coauthorships"], **short}
    print(f"\n=== CO-AUTHOR RECORD BOUNDARY (default: at least "
          f"{data['config'].get('coauthor_min_pubs')} publications) ===")
    for min_pubs in COAUTHOR_MIN_PUBS_SWEEP:
        traces = {k: n for k, n in candidates.items() if n["coauthor_pubs"] >= min_pubs}
        ungated = rank_corpus(with_traces(data, traces), inout_gate=False)
        shares, w = class_shares(list(traces.values()))
        report_stability(f">= {min_pubs} publications, gate",
                         [r for r in ungated if r["passes_inout_gate"]], default_pos,
                         extra=f"w {w:.0f} single={shares.get('single', 0):.1%}")
        report_stability(f">= {min_pubs} publications, no gate", ungated, ungated_pos)


def print_recency(data, ungated, default_pos, ungated_pos):
    """The class mix by the year of the first shared publication, where the recent
    co-authorships find their baseline, and the remaining editors at other first years
    of a recent co-authorship, without the split, and with recent ones left out."""
    traces = data["coauthorships"]
    by_year = defaultdict(list)
    for n in traces.values():
        year = n.get("first_year")
        by_year["undated" if year is None else
                f"<{YEARS_PRINT_FROM}" if year < YEARS_PRINT_FROM else str(year)].append(n)
    classes = data["config"]["classes"]
    print(f"\n=== RECENT CO-AUTHORSHIPS (default: recent from {RECENT_FROM}) ===")
    print("  the class mix by the year of the first shared publication")
    print(f"  {'first year':<12}{'w':>9}" + "".join(f"{t:>14}" for t in classes))
    for year in sorted(by_year):
        shares, w = class_shares(by_year[year])
        print(f"  {year:<12}{w:>9.1f}"
              + "".join(f"{shares.get(t, 0.0):>13.1%} " for t in classes))

    recent = [d for r in ungated for d in r["detail"]
              if RECENT_FROM is not None and (d["first_year"] or 0) >= RECENT_FROM]
    levels = Counter()
    for d in recent:
        levels[d["fallback_level"]] += d["paper_count"]
    total = sum(levels.values())
    print("  baseline of the recent co-authorships: "
          + ", ".join(f"{level} {pct(w, total)}" for level, w in levels.most_common()))

    for recent_from in RECENT_FROM_SWEEP:
        label = f"recent from {recent_from}" if recent_from is not None else "no split"
        rows = rank_corpus(data, inout_gate=False, recent_from=recent_from)
        report_stability(f"{label}, gate", [r for r in rows if r["passes_inout_gate"]],
                         default_pos)
        report_stability(f"{label}, no gate", rows, ungated_pos)
    if RECENT_FROM is None:
        return

    def is_recent(n):
        return (n.get("first_year") or 0) >= RECENT_FROM

    for label, keep in (("recent `single` left out", lambda n: not (
                            is_recent(n) and n["collab_class"] == "single")),
                        ("all recent left out", lambda n: not is_recent(n))):
        kept = {k: n for k, n in traces.items() if keep(n)}
        rows = rank_corpus(with_traces(data, kept), inout_gate=False, recent_from=None)
        report_stability(f"{label}, gate", [r for r in rows if r["passes_inout_gate"]],
                         default_pos, extra=f"ranked {sum(r['passes_inout_gate'] for r in rows)}")
        report_stability(f"{label}, no gate", rows, ungated_pos,
                         extra=f"ranked {len(rows)}")


def report_stability(label, rows, default_pos, extra=""):
    """One line: a variant's remaining editors against the default's {editor: rank}."""
    left = remaining(rows)
    pos = {r["ident"]: i for i, r in enumerate(left)}
    common = set(default_pos) & set(pos)
    shifts = sorted(abs(default_pos[i] - pos[i]) for i in common)
    median = shifts[len(shifts) // 2] if shifts else 0
    print(f"  {label:<38} size={len(left):<5} "
          f"in-common={len(common):>4}/{len(default_pos):<4} "
          f"median|Drank|={median:<4} max|Drank|={shifts[-1] if shifts else 0:<4} {extra}")


def print_posterior_sweep(title, header, settings, label_width, sweep, score) -> None:
    """A P(H=1 | E) table: one row per setting, one column per editor."""
    print(f"\n=== {title} ===")
    print(header + "  ".join(f"{r['name'].split()[-1][:11]:>11}" for r in sweep))
    for label, setting in settings:
        print(f"  {label:<{label_width}}"
              + "".join(f"  {fmt_p(score(r, setting)):>11}" for r in sweep))


def print_sweeps(data, rows, remaining_rows, default_pos):
    """Sensitivity of the posterior and the ranking to each setting."""
    sweep = (remaining_rows or rows)[:SWEEP_PRINT_CAP]
    if not sweep:
        return
    if not remaining_rows:
        print(f"\n(no editor is below {REMAIN_THRESHOLD}; the sweeps below run on "
              f"the {len(sweep)} lowest-scoring instead)")

    ref = reference(data)
    boundaries = [("none", NO_HABIT)] + [(n, n) for n in HABIT_MIN_SWEEP]
    refs = {habit_min: reference(data, habit_min) for _, habit_min in boundaries}

    def posterior(row, alpha=ALPHA, prior=PRIOR, manip=MANIP_DIST, r=ref):
        return score_editor(row["traces"], r, alpha, prior, manip=manip)[0]

    print_posterior_sweep(
        f"ALPHA SENSITIVITY  (P(H=1|E), prior={PRIOR}; top {len(sweep)})",
        "  alpha  ", [(a, a) for a in ALPHA_SWEEP], 6, sweep,
        lambda r, a: posterior(r, alpha=a))
    print_posterior_sweep(
        f"PRIOR SENSITIVITY  (P(H=1|E), alpha={ALPHA}; top {len(sweep)})",
        "  pi     ", [(p, p) for p in PRIOR_SWEEP], 6, sweep,
        lambda r, p: posterior(r, prior=p))
    print_posterior_sweep(
        f"SHAPE OF m(t) SENSITIVITY  (P(H=1|E); top {len(sweep)})",
        "  shape             ", list(MANIP_SWEEP.items()), 16, sweep,
        lambda r, m: posterior(r, manip=m))

    print_posterior_sweep(
        f"SINGLE HABIT BOUNDARY N_min  (P(H=1|E); top {len(sweep)})",
        "  N_min  ", boundaries, 6, sweep,
        lambda r, habit_min: posterior(r, r=refs[habit_min]))

    print(f"\n=== m(t) RANKING STABILITY vs default (remaining n={len(remaining_rows)}) ===")
    for name, manip in MANIP_SWEEP.items():
        report_stability(name, rank_corpus(data, manip=manip), default_pos)

    print("\n=== DEFINITION SENSITIVITY: `repeated` threshold and `outside` reading ===")
    print("  (re-derived from the corpus's own counts; the extract's setting is "
          f"repeated_min={data['config']['repeated_min']}, outside=any)")
    for reading in OUTSIDE_READINGS:
        for repeated_min in REPEATED_SWEEP:
            v_rows = rank_corpus(reclassify_corpus(data, repeated_min, reading))
            shares, _ = class_shares([n for r in v_rows for n in r["traces"]])
            report_stability(f"outside={reading}, R>={repeated_min}", v_rows, default_pos,
                             extra=f"single={shares.get('single', 0):.1%} "
                                   f"out1={shares.get('outside_1', 0):.1%}")


def remaining(rows):
    return [r for r in rows if r["p_baseline"] < REMAIN_THRESHOLD]


def at_least(rows, n_min):
    """The rows of editors with at least `n_min` own-journal papers."""
    return [r for r in rows if r["n_own_journal_papers"] >= n_min]


def print_entry_conditions(everyone, default_pos):
    """Who is ranked, not how they are scored: the gate and n_min. `everyone` is the
    ranking with neither."""
    gated = [r for r in everyone if r["passes_inout_gate"]]
    ties = [r for r in everyone if passes_with_ties(r["inout_points"])]
    print(f"\n=== ENTRY CONDITIONS: who is ranked, not how they are scored "
          f"(default: gate x > y, >= {MIN_OWN_JOURNAL_PAPERS} own-journal papers) ===")
    report_stability("gate x > y (default)", at_least(gated, MIN_OWN_JOURNAL_PAPERS),
                     default_pos)
    report_stability("gate x >= y (ties included)", at_least(ties, MIN_OWN_JOURNAL_PAPERS),
                     default_pos)
    report_stability("no gate", at_least(everyone, MIN_OWN_JOURNAL_PAPERS), default_pos)
    for n_min in MIN_RECORD_SWEEP:
        report_stability(f"gate, >= {n_min} own-journal papers", at_least(gated, n_min),
                         default_pos)
        report_stability(f"no gate, >= {n_min} own-journal papers",
                         at_least(everyone, n_min), default_pos)

    left = remaining(at_least(everyone, MIN_OWN_JOURNAL_PAPERS))
    if not left:
        return
    papers = [r["n_own_journal_papers"] for r in left]
    publishers = Counter(p for r in left for p in r["publishers"].split("|") if p)
    print(f"\n  without the gate: {len(left)} below {REMAIN_THRESHOLD}, "
          f"{dict(publishers)}; median {statistics.median(papers)} own-journal papers; "
          f"{sum(r['passes_inout_gate'] for r in left)} pass the gate; "
          f"the gated remaining editors sit at "
          f"{[i + 1 for i, r in enumerate(left) if r['passes_inout_gate']]}")
    print("  the lowest, without names:")
    for i, r in enumerate(left[:LOWEST_PRINT_CAP], 1):
        repeated = sum(n["paper_count"] for n in r["traces"]
                       if n["collab_class"] == "repeated") / r["paper_count"]
        print(f"    {i}. P={fmt_p(r['p_baseline'])} papers={r['n_own_journal_papers']} "
              f"co-authorships={r['n_coauthorships']} single={r['share_single']:.0%} "
              f"repeated={repeated:.0%} outside={r['share_outside']:.0%} "
              f"journals={len(r['journals'].split('|'))} "
              f"x={r['inout_x']} y={r['inout_y']}")


def print_count_ablation(data, ungated):
    """The network against a count: one fixed log LR per class and publisher, from the
    pooled baseline, with no per-journal baseline and no single habit."""
    ref = reference(data)
    classes = ref.classes
    log_lr = {(publisher, t): math.log(trace_lr(t, smooth(merge(stages.values(), classes),
                                                          classes), ALPHA))
              for publisher, stages in ref.pooled.items() for t in classes}
    prior = math.log(PRIOR / (1 - PRIOR))

    def counted(r):
        return prior + sum(n["paper_count"] * log_lr[(ref.publisher_of.get(n["journal"], ""),
                                                      n["collab_class"])] for n in r["traces"])

    def locked_share(journal):
        counts = merge(ref.journals[journal]["baseline_counts"].values(), classes)
        total = sum(counts.values())
        return (counts["single"] + counts["repeated"]) / total if total else None

    def editor_locked(r):
        shares = [s for s in (locked_share(n["journal"]) for n in r["traces"])
                  if s is not None]
        return statistics.fmean(shares) if shares else None

    def median_locked(rows):
        values = [v for v in map(editor_locked, rows) if v is not None]
        return f"{statistics.median(values):.1%}" if values else "-"

    plain = {r["ident"]: r for r in rank_corpus(data, inout_gate=False, habit_min=NO_HABIT)}
    print("\n=== THE NETWORK AGAINST A COUNT (fixed log LR per class and publisher) ===")
    for label, rows in (("gate", [r for r in ungated if r["passes_inout_gate"]]),
                        ("no gate", ungated)):
        net = {r["ident"] for r in remaining(rows)}
        count = {r["ident"] for r in rows if counted(r) < 0}
        no_habit = {r["ident"] for r in rows
                    if plain[r["ident"]]["p_baseline"] < REMAIN_THRESHOLD}
        print(f"  {label:<8} network {len(net)} | count {len(count)}, {len(net & count)} in common"
              f" | network without the single habit {len(no_habit)}, "
              f"{len(net & no_habit)} in common")
        if label == "no gate":
            print(f"  share of venue-locked paper count in the editors' journals (median): "
                  f"all {median_locked(rows)}, count only "
                  f"{median_locked([r for r in rows if r['ident'] in count - net])}, "
                  f"network only {median_locked([r for r in rows if r['ident'] in net - count])}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    in_path = corpus_path_argument("CS2 BBN diagnostics and sensitivity sweeps.")
    data = load_corpus(in_path)
    rows = rank_corpus(data)
    remaining_rows = remaining(rows)
    default_pos = {r["ident"]: i for i, r in enumerate(remaining_rows)}
    print(f"Ranked {len(rows)} editors; {len(remaining_rows)} below threshold "
          f"{REMAIN_THRESHOLD}.")

    everyone = rank_corpus(data, inout_gate=False, min_papers=0)
    ungated = at_least(everyone, MIN_OWN_JOURNAL_PAPERS)
    ungated_pos = {r["ident"]: i for i, r in enumerate(remaining(ungated))}
    print_publishers(rows, remaining_rows)
    print_excluded(data)
    print_gate(everyone)
    print_journals(remaining_rows)
    print_head(rows, ungated)
    print_record_diagnostic(rows, data, default_pos)
    print_board_terms(rows, data)
    print_coverage(data)
    print_typical_habit(reference(data), everyone)
    print_no_single_collaborators(everyone)
    print_calibration(everyone, reference(data))
    print_sweeps(data, rows, remaining_rows, default_pos)
    print_habit_sweep(data, default_pos, ungated_pos)
    print_record_boundary(data, default_pos, ungated_pos)
    print_recency(data, everyone, default_pos, ungated_pos)
    print_entry_conditions(everyone, default_pos)
    print_count_ablation(data, ungated)


if __name__ == "__main__":
    main()
