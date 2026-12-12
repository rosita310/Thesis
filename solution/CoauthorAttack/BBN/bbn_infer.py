"""
Scores every editor in the corpus from bbn_extract.py on P(H=1 | E) and writes, beside
the corpus, bbn_cs2_ranking.csv (one row per ranked editor) and bbn_cs2_scored.json (the
same editors with the evidence per co-authorship).

    W = log10(pi / (1 - pi)) + SUM w_i log10 LR_i, with w_i the paper count and the
    baseline distribution g(t | J, rec_i) adjusted by the single habit h_i.

    python bbn_infer.py [--in bbn/bbn_cs2_corpus.json]
"""

from __future__ import annotations

import argparse
import csv
import json
import math
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from cs2_config import (ALPHA, BBN_DIR, CONDITION_ON_CAREER_STAGE, FALLBACK_MIN_N,
                        INOUT_GATE, MANIP_DIST, MIN_OWN_JOURNAL_PAPERS, PRIOR, PSEUDO_COUNT,
                        RECENT_FROM, REMAIN_THRESHOLD)

DEFAULT_IN = BBN_DIR / "bbn_cs2_corpus.json"

# Console layout only.
REMAINING_PRINT_CAP = 40    # the CSV always holds every editor
BREAKDOWN_PRINT_CAP = 12


# ---------------------------------------------------------------------------
# The corpus and its reference distributions
# ---------------------------------------------------------------------------

def load_corpus(in_path):
    """Read a corpus JSON and check that its classes match the configured model."""
    in_path = Path(in_path)
    if not in_path.exists():
        raise SystemExit(f"Run bbn_extract.py --stage corpus first; {in_path} not found.")
    data = json.loads(in_path.read_text(encoding="utf-8"))
    if set(MANIP_DIST) != set(data["config"]["classes"]):
        raise SystemExit("MANIP_DIST keys must match the corpus classes: "
                         f"{sorted(MANIP_DIST)} vs {sorted(data['config']['classes'])}")
    return data


@dataclass(frozen=True)
class Reference:
    """The baseline distributions of one corpus, as the scoring needs them.

    journals        journal -> {"publisher", "baseline_counts": {career_stage: {class: w}}}
    pooled          publisher -> career_stage -> {class: w}, summed over its journals
    classes         the corpus classes, in the corpus's order
    publisher_of    journal -> publisher
    habit_min       collaborators a co-author needs for the single habit; math.inf: never
    habit_journal   journal -> (sum of w * h, sum of w) over the co-authorships that reach
                    habit_min
    habit_pooled    publisher -> the same, summed over its journals
    recent_from     the first year of a recent co-authorship; None: no split
    recent_journal  journal -> {class: w} of its recent co-authorships
    recent_pooled   publisher -> the same, summed over its journals
    """
    journals: dict
    pooled: dict
    classes: list
    publisher_of: dict
    habit_min: float
    habit_journal: dict
    habit_pooled: dict
    recent_from: int | None = None
    recent_journal: dict | None = None
    recent_pooled: dict | None = None


def period(trace, recent_from):
    """"recent" if the co-authorship's first shared publication is from `recent_from`
    on, else "older"; None when `recent_from` is None."""
    if recent_from is None:
        return None
    return "recent" if (trace.get("first_year") or 0) >= recent_from else "older"


def reference(data, habit_min=FALLBACK_MIN_N, recent_from=RECENT_FROM) -> Reference:
    classes = data["config"]["classes"]
    journals = data["journals"]
    publisher_of = {j: info.get("publisher", "") for j, info in journals.items()}
    pooled = defaultdict(lambda: defaultdict(lambda: defaultdict(float)))
    for journal, info in journals.items():
        for stage, counts in info["baseline_counts"].items():
            for s in classes:
                pooled[publisher_of[journal]][stage][s] += counts.get(s, 0.0)
    traces = data.get("coauthorships", {}).values()
    by_journal, by_publisher = habit_sums(traces, publisher_of, habit_min)
    recent_journal = defaultdict(lambda: defaultdict(float))
    recent_pooled = defaultdict(lambda: defaultdict(float))
    for trace in traces:
        if period(trace, recent_from) == "recent":
            w, t = trace["paper_count"], trace["collab_class"]
            recent_journal[trace["journal"]][t] += w
            recent_pooled[publisher_of.get(trace["journal"], "")][t] += w
    return Reference(journals, pooled, classes, publisher_of, habit_min,
                     by_journal, by_publisher, recent_from, recent_journal, recent_pooled)


# ---------------------------------------------------------------------------
# The baseline distribution g: leave-one-editor-out, smoothing and fallback
# ---------------------------------------------------------------------------

def smooth(counts, classes):
    """Every bin gets the pseudo-count lambda (PSEUDO_COUNT), then normalise."""
    total = sum(counts.get(s, 0.0) for s in classes) + PSEUDO_COUNT * len(classes)
    return {s: (counts.get(s, 0.0) + PSEUDO_COUNT) / total for s in classes}


def merge(count_dicts, keys):
    """Sum several {key: paper_count} dicts into one, over `keys`."""
    total = {k: 0.0 for k in keys}
    for counts in count_dicts:
        for k in keys:
            total[k] += counts.get(k, 0.0)
    return total


def subtract_own(counts, own, classes, match):
    """{class: w} minus the paper count of the editor's own matching co-authorships."""
    out = {s: counts.get(s, 0.0) for s in classes}
    for trace in own:
        if match(trace):
            out[trace["collab_class"]] = out.get(trace["collab_class"], 0.0) - trace["paper_count"]
    return out


def in_period(counts, recent, when, classes):
    """The part of `counts` in period `when`: the recent counts, or the rest."""
    if when == "recent":
        return {s: recent.get(s, 0.0) for s in classes}
    return {s: counts.get(s, 0.0) - recent.get(s, 0.0) for s in classes}


def baseline_dist(ref: Reference, journal, stage, own,
                  condition_on_career_stage=CONDITION_ON_CAREER_STAGE, when=None):
    """g(t | journal), without the `own` co-authorships: (smoothed_dist, fallback_level).

    A level is used when its paper count without `own` reaches N_min; the publisher's
    pool is used regardless. With `when` ("recent" or "older"), the journal and the pool
    are first tried on that period alone.
    """
    classes = ref.classes
    by_stage = ref.journals.get(journal, {}).get("baseline_counts", {})
    publisher = ref.publisher_of.get(journal, "")
    pooled = ref.pooled.get(publisher, {})

    def same_publisher(n):
        return ref.publisher_of.get(n["journal"], "") == publisher

    def level(counts, match, label):
        counts = subtract_own(counts, own, classes, match)
        return (smooth(counts, classes), label) if sum(counts.values()) >= FALLBACK_MIN_N \
            else None

    if condition_on_career_stage and by_stage.get(stage):
        hit = level(by_stage[stage], lambda n: n["journal"] == journal
                    and n["career_stage"] == stage, "journal:career_stage")
        if hit:
            return hit

    in_journal = merge(by_stage.values(), classes)
    if when:
        hit = level(in_period(in_journal, ref.recent_journal.get(journal, {}), when, classes),
                    lambda n: n["journal"] == journal
                    and period(n, ref.recent_from) == when, f"journal:{when}")
        if hit:
            return hit

    hit = level(in_journal, lambda n: n["journal"] == journal, "journal")
    if hit:
        return hit

    if condition_on_career_stage:
        hit = level(pooled.get(stage, {}),
                    lambda n: same_publisher(n) and n["career_stage"] == stage,
                    "pooled:career_stage")
        if hit:
            return hit

    in_pool = merge(pooled.values(), classes)
    if when:
        hit = level(in_period(in_pool, ref.recent_pooled.get(publisher, {}), when, classes),
                    lambda n: same_publisher(n) and period(n, ref.recent_from) == when,
                    f"pooled:{when}")
        if hit:
            return hit

    everything = subtract_own(in_pool, own, classes, same_publisher)
    return smooth(everything, classes), "pooled"


# ---------------------------------------------------------------------------
# The single habit h_i: g(single) scaled by the co-author's own habit
# ---------------------------------------------------------------------------

def single_habit(trace):
    """h_i = (k_A + lambda) / (n_A + 2 lambda)."""
    return ((trace["n_single_collaborators"] + PSEUDO_COUNT)
            / (trace["n_collaborators"] + 2 * PSEUDO_COUNT))


def qualifies(trace, habit_min) -> bool:
    """True if the co-author has at least habit_min collaborators."""
    return trace.get("n_collaborators") is not None and trace["n_collaborators"] >= habit_min


def habit_sums(traces, publisher_of, habit_min) -> tuple[dict, dict]:
    """(sum of w * h, sum of w) over the qualifying co-authorships, per journal and per
    publisher."""
    by_journal = defaultdict(lambda: [0.0, 0.0])
    by_publisher = defaultdict(lambda: [0.0, 0.0])
    for trace in traces:
        if not qualifies(trace, habit_min):
            continue
        weighted = trace["paper_count"] * single_habit(trace)
        for sums in (by_journal[trace["journal"]],
                     by_publisher[publisher_of.get(trace["journal"], "")]):
            sums[0] += weighted
            sums[1] += trace["paper_count"]
    return dict(by_journal), dict(by_publisher)


def without_own(sums, own, match, habit_min) -> tuple[float, float]:
    """(weighted, paper_count) minus the editor's own qualifying co-authorships that
    `match`."""
    weighted, paper_count = sums
    for trace in own:
        if match(trace) and qualifies(trace, habit_min):
            weighted -= trace["paper_count"] * single_habit(trace)
            paper_count -= trace["paper_count"]
    return weighted, paper_count


def typical_habit(ref: Reference, journal, own):
    """The journal's typical habit, without the `own` co-authorships: (habit, "journal"),
    (habit, "pooled") below a paper count of N_min, or (None, "") when the pool is empty."""
    publisher = ref.publisher_of.get(journal, "")
    weighted, paper_count = without_own(ref.habit_journal.get(journal, (0.0, 0.0)), own,
                                        lambda n: n["journal"] == journal, ref.habit_min)
    if paper_count >= FALLBACK_MIN_N:
        return weighted / paper_count, "journal"
    weighted, paper_count = without_own(
        ref.habit_pooled.get(publisher, (0.0, 0.0)), own,
        lambda n: ref.publisher_of.get(n["journal"], "") == publisher, ref.habit_min)
    if paper_count > 1e-9:
        return weighted / paper_count, "pooled"
    return None, ""


def odds_scaled(p, factor):
    """The probability whose odds are `factor` times the odds of `p`."""
    odds = p / (1 - p) * factor
    return odds / (1 + odds)


def adjusted_column(gdist, habit_ratio) -> dict:
    """The adjusted distribution: the odds of `single` times the habit ratio rho_i, the
    other classes rescaled by one common factor."""
    single = odds_scaled(gdist["single"], habit_ratio)
    rest = (1 - single) / (1 - gdist["single"])
    return {s: single if s == "single" else p * rest for s, p in gdist.items()}


def adjusted_dist(ref: Reference, trace, gdist, own):
    """(the adjusted distribution, rho_i, the level of the typical habit); a co-author
    below ref.habit_min keeps the journal's distribution, without rho_i."""
    if not qualifies(trace, ref.habit_min):
        return gdist, None, ""
    typical, level = typical_habit(ref, trace["journal"], own)
    if typical is None:
        return gdist, None, ""
    habit_ratio = single_habit(trace) / typical
    return adjusted_column(gdist, habit_ratio), habit_ratio, level


# ---------------------------------------------------------------------------
# Inference  (LR < 1 counts against the baseline)
# ---------------------------------------------------------------------------

def log_odds_to_p(log_odds):
    """P(H=1 | E) from log-odds, overflow-safe."""
    if log_odds >= 0:
        return 1.0 / (1.0 + math.exp(-log_odds))
    e = math.exp(log_odds)
    return e / (1.0 + e)


def trace_lr(collab_class, gdist, alpha, manip=MANIP_DIST):
    """LR = g(t) / (alpha m(t) + (1 - alpha) g(t)) for one co-authorship of class t."""
    g = gdist[collab_class]
    return g / (alpha * manip[collab_class] + (1 - alpha) * g)


def score_editor(traces, ref: Reference, alpha=ALPHA, prior=PRIOR,
                 manip=MANIP_DIST, condition_on_career_stage=CONDITION_ON_CAREER_STAGE,
                 own=None):
    """(P(H=1 | E), log_odds, one detail record per co-authorship), with
    log_odds = log prior odds + SUM w_i log LR_i.

    `own` are the co-authorships that the baselines leave out; by default `traces`.
    """
    own = traces if own is None else own
    log_odds = math.log(prior / (1 - prior))
    detail = []
    for trace in traces:
        gdist, level = baseline_dist(ref, trace["journal"], trace["career_stage"], own,
                                     condition_on_career_stage=condition_on_career_stage,
                                     when=period(trace, ref.recent_from))
        pdist, habit_ratio, habit_level = adjusted_dist(ref, trace, gdist, own)
        lr = trace_lr(trace["collab_class"], pdist, alpha, manip)
        contribution = trace["paper_count"] * math.log(lr)
        log_odds += contribution
        detail.append(trace_detail(trace, gdist, level, pdist, habit_ratio, habit_level,
                                   lr, contribution))
    return log_odds_to_p(log_odds), log_odds, detail


def trace_detail(trace, gdist, level, pdist, habit_ratio, habit_level, lr,
                 contribution) -> dict:
    """The record of one scored co-authorship."""
    collab_class = trace["collab_class"]
    return {
        "coauthor": trace.get("coauthor_name", trace.get("coauthor_id")),
        "journal": trace["journal"], "collab_class": collab_class,
        "career_stage": trace["career_stage"],
        "first_year": trace.get("first_year"),
        "coauthor_pubs": trace.get("coauthor_pubs"),
        "paper_count": round(trace["paper_count"], 4),
        "n_shared_own_journal": trace.get("n_shared_own_journal"),
        "n_shared_inside": trace.get("n_shared_inside"),
        "n_shared_outside": trace.get("n_shared_outside"),
        "fallback_level": level,
        "journal_baseline_p": round(gdist[collab_class], 6),
        "journal_single_p": round(gdist["single"], 6),
        "n_collaborators": trace.get("n_collaborators"),
        "n_single_collaborators": trace.get("n_single_collaborators"),
        "adjusted": habit_ratio is not None,
        "habit_ratio": round(habit_ratio, 6) if habit_ratio is not None else None,
        "habit_level": habit_level,
        "single_p": round(pdist["single"], 6),
        "baseline_p": round(pdist[collab_class], 6),
        "lr": round(lr, 6), "weighted_log_lr": round(contribution, 6),
    }


def class_shares(traces):
    """({class: share of the paper count}, the paper count) of a set of co-authorships."""
    total = sum(n["paper_count"] for n in traces)
    shares = defaultdict(float)
    for trace in traces:
        shares[trace["collab_class"]] += trace["paper_count"]
    return {s: (v / total if total else 0.0) for s, v in shares.items()}, total


# ---------------------------------------------------------------------------
# The entry gate (Westerbaan's in/out boundary)
# ---------------------------------------------------------------------------

def passes_inout_gate(points) -> bool:
    """At least one year on a board with x > y: more co-authors in the journals the editor
    edits that year than elsewhere."""
    return bool(points) and any(p["x"] > p["y"] for p in points)


def max_surplus_point(points):
    """The year on a board with the largest x - y."""
    return max(points, key=lambda p: p["x"] - p["y"]) if points else None


# ---------------------------------------------------------------------------
# Ranking
# ---------------------------------------------------------------------------

def rank_corpus(data, alpha=ALPHA, prior=PRIOR, manip=MANIP_DIST,
                condition_on_career_stage=CONDITION_ON_CAREER_STAGE,
                inout_gate=INOUT_GATE, habit_min=FALLBACK_MIN_N,
                recent_from=RECENT_FROM,
                min_papers=MIN_OWN_JOURNAL_PAPERS) -> list[dict]:
    """One row per ranked editor, lowest weight of evidence (`woe`) first.

    Every editor is scored; `inout_gate` and `min_papers` (n_min) only decide who is
    ranked. `habit_min`: the collaborators the single habit needs (math.inf: never);
    `recent_from`: the first year of a recent co-authorship (None: no split).
    """
    ref = reference(data, habit_min, recent_from)
    all_traces = data["coauthorships"]
    editors = data.get("editors", {})
    labels = data.get("editor_labels", {})
    controls = data.get("control_coauthorships", {})
    control_index = data.get("control_index", {})

    rows = []
    for ed_id, trace_ids in data["editor_index"].items():
        traces = [all_traces[n] for n in trace_ids if n in all_traces]
        if not traces:
            continue
        post, log_odds, detail = score_editor(
            traces, ref, alpha, prior, manip=manip,
            condition_on_career_stage=condition_on_career_stage)
        info = editors.get(ed_id, {})
        shares, paper_count = class_shares(traces)
        control_traces = [controls[n] for n in control_index.get(ed_id, []) if n in controls]
        control_shares, _ = class_shares(control_traces)
        max_surplus = max_surplus_point(info.get("inout_points"))
        rows.append({
            "ident": ed_id,
            "name": labels.get(ed_id, info.get("name", ed_id)),
            "pid": ed_id if info.get("is_pid") else "",
            "publishers": "|".join(sorted({ref.publisher_of.get(n["journal"], "")
                                           for n in traces} - {""})),
            "p_baseline": post, "woe": log_odds / math.log(10),
            "n_coauthorships": len(traces), "paper_count": paper_count,
            "n_own_journal_papers": info.get("n_own_journal_papers", 0),
            "n_pubs_outside_journal": info.get("n_pubs_outside_journal", 0),
            "inout_points": info.get("inout_points"),
            "inout_year": (max_surplus or {}).get("year", ""),
            "inout_x": (max_surplus or {}).get("x", ""),
            "inout_y": (max_surplus or {}).get("y", ""),
            "passes_inout_gate": passes_inout_gate(info.get("inout_points")),
            "journals": "|".join(info.get("journals", sorted({n["journal"] for n in traces}))),
            "share_single": shares.get("single", 0.0),
            "share_outside": sum(v for k, v in shares.items()
                                 if k.startswith("outside")),
            "share_outside_1": shares.get("outside_1", 0.0),
            "n_control_coauthorships": len(control_traces),
            "control_share_single": control_shares.get("single", 0.0),
            "traces": traces,
            "detail": detail,
        })

    if inout_gate:
        if rows and not any(r["inout_points"] for r in rows):
            raise SystemExit("INOUT_GATE is set but the corpus has no in/out points: "
                             "run `python bbn_extract.py --stage editor_authors`, "
                             "then rebuild the corpus with --stage corpus.")
        rows = [r for r in rows if r["passes_inout_gate"]]
    rows = [r for r in rows if r["n_own_journal_papers"] >= min_papers]
    rows.sort(key=lambda r: r["woe"])
    return rows


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

RANKING_COLUMNS = ["name", "pid", "publishers", "p_baseline", "woe",
                   "n_own_journal_papers", "n_coauthorships", "paper_count",
                   "share_single", "share_outside",
                   "share_outside_1", "n_pubs_outside_journal",
                   "inout_year", "inout_x", "inout_y",
                   "passes_inout_gate", "n_control_coauthorships",
                   "control_share_single", "journals"]


def write_ranking_csv(path, rows) -> None:
    """One summary row per ranked editor, most suspicious first."""
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=RANKING_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for r in rows:
            out = dict(r)
            out["p_baseline"] = f"{r['p_baseline']:.6g}"
            for key in ("woe", "paper_count"):
                out[key] = round(r[key], 3)
            for key in ("share_single", "share_outside", "share_outside_1",
                        "control_share_single"):
                out[key] = round(r[key], 4)
            writer.writerow(out)


def editor_records(rows, threshold=REMAIN_THRESHOLD) -> list[dict]:
    """Every ranked editor with their co-authorships, lowest w_i log LR_i first."""
    return [{
        "name": r["name"], "pid": r["pid"], "publishers": r["publishers"],
        "p_baseline": r["p_baseline"],
        "woe": round(r["woe"], 3),
        "remains": r["p_baseline"] < threshold,
        "n_own_journal_papers": r["n_own_journal_papers"],
        "n_coauthorships": r["n_coauthorships"],
        "paper_count": round(r["paper_count"], 3),
        "journals": r["journals"],
        "n_control_coauthorships": r["n_control_coauthorships"],
        "control_share_single": round(r["control_share_single"], 4),
        "coauthorships": sorted(r["detail"], key=lambda d: d["weighted_log_lr"]),
    } for r in rows]


def fmt_p(p):
    """Never render a non-zero posterior as a misleading 0.000."""
    return f"{p:.4f}" if p >= 1e-4 else f"{p:.2e}"


def print_remaining(remaining, records) -> None:
    print("\n=== REMAINING ON THE OUTLIER LIST (lowest P(H=1 | E) first) ===")
    print("  (W = log10 posterior odds of H=1; w = paper count, the weight of a "
          "co-authorship)")
    for r in remaining[:REMAINING_PRINT_CAP]:
        print(f"  P(H=1|E)={fmt_p(r['p_baseline']):>9}  W={r['woe']:>7.2f}  "
              f"{r['name'][:28]:<28} papers={r['n_own_journal_papers']:<3} "
              f"co-authorships={r['n_coauthorships']:<3} w={r['paper_count']:>5.1f} "
              f"single={r['share_single']:>5.0%}")
    if len(remaining) > REMAINING_PRINT_CAP:
        print(f"  ... (+{len(remaining) - REMAINING_PRINT_CAP} more remaining; "
              f"see the CSV)")
    if not remaining:
        return

    top = records[0]
    print(f"\n=== EVIDENCE BREAKDOWN (lowest-scoring editor: {top['name']!r}) ===")
    print("  (LR < 1 counts against the baseline; the contribution is w * log LR)")
    for d in top["coauthorships"][:BREAKDOWN_PRINT_CAP]:
        habit_ratio = f"{d['habit_ratio']:.2f}" if d["adjusted"] else "-"
        print(f"     {d['collab_class']:<9} w={d['paper_count']:>5.2f} "
              f"{d['coauthor'][:26]:<26} pubs={str(d['coauthor_pubs']):>5} "
              f"[{d['fallback_level']:<14}] journal g={d['journal_baseline_p']:.4f} "
              f"habit ratio={habit_ratio:>5} g={d['baseline_p']:.4f} "
              f"LR={d['lr']:>6.3f} w.logLR={d['weighted_log_lr']:>+7.3f}")
    if len(top["coauthorships"]) > BREAKDOWN_PRINT_CAP:
        print(f"     ... (+{len(top['coauthorships']) - BREAKDOWN_PRINT_CAP} "
              f"more co-authorships)")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def corpus_path_argument(description) -> Path:
    """The one command-line option every reader of the corpus shares: which corpus."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--in", dest="in_path", default=DEFAULT_IN,
                        help="corpus JSON from bbn_extract.py --stage corpus")
    return Path(parser.parse_args().in_path)


def main():
    in_path = corpus_path_argument("CS2 co-authorship BBN inference.")
    data = load_corpus(in_path)
    rows = rank_corpus(data)
    remaining = [r for r in rows if r["p_baseline"] < REMAIN_THRESHOLD]

    print(f"Model: {data['model']} | alpha={ALPHA} | prior P(H=1)={PRIOR} | "
          f"MANIP_DIST={MANIP_DIST}")
    print(f"Single habit: co-authors with >= {FALLBACK_MIN_N:g} collaborators, "
          "odds of g(single) times the habit ratio")
    print(f"Corpus: repeated_min={data['config']['repeated_min']}, "
          f"junior_max_pubs={data['config']['junior_max_pubs']}, "
          f"coauthor_min_pubs={data['config'].get('coauthor_min_pubs')}")
    print(f"Recent co-authorships (first shared publication from {RECENT_FROM} on) "
          "judged against recent ones" if RECENT_FROM is not None
          else "No split into recent and older co-authorships")
    print(f"Ranked {len(rows)} editors ("
          + ("gate: in > out, " if INOUT_GATE else "")
          + f">= {MIN_OWN_JOURNAL_PAPERS} own-journal papers)"
          + f"; {len(remaining)} below threshold {REMAIN_THRESHOLD}.")

    out_dir = in_path.resolve().parent
    rank_path = out_dir / "bbn_cs2_ranking.csv"
    write_ranking_csv(rank_path, rows)
    print(f"Wrote {rank_path}")

    records = editor_records(rows)
    json_path = out_dir / "bbn_cs2_scored.json"
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump({"alpha": ALPHA, "prior": PRIOR,
                   "manip_dist": MANIP_DIST, "inout_gate": INOUT_GATE,
                   "min_own_journal_papers": MIN_OWN_JOURNAL_PAPERS,
                   "habit_min": FALLBACK_MIN_N,
                   "remain_threshold": REMAIN_THRESHOLD,
                   "repeated_min": data["config"]["repeated_min"],
                   "coauthor_min_pubs": data["config"].get("coauthor_min_pubs"),
                   "recent_from": RECENT_FROM,
                   "n_ranked": len(records),
                   "n_remaining": sum(1 for e in records if e["remains"]),
                   "editors": records},
                  f, ensure_ascii=False, indent=2)
    print(f"Wrote {json_path}")

    print_remaining(remaining, records)


if __name__ == "__main__":
    main()
