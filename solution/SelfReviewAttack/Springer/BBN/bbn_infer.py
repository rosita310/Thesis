"""
BBN inference for the self-review case study (SQ1.1): scores every author on the
outlier list (a gap with z < ENTRY_GATE_Z) whose record holds at least n_min gaps on
P(H=1 | E), with LR_i = g(b_i | c_i) / (alpha m(b_i) + (1 - alpha) g(b_i | c_i)) per gap.

The baseline distribution leaves the author's own papers out and falls back
    journal:type+pages  ->  journal:type  ->  pooled:type
below N_min. Above-ceiling papers are gaps like any other.

Writes bbn_baselines/bbn_ranking.csv and bbn_baselines/bbn_scored.json (every scored
author with the evidence per gap, lowest W first).

Run from this directory (BBN/), any venv (stdlib only):
    python bbn_infer.py                  # score the corpus
    python bbn_infer.py --in bbn_baselines/bbn_corpus_10623.json
    python bbn_infer.py --selftest       # synthetic validation, no data file
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import os
import re
import sys
from collections import defaultdict

_ORCID_RE = re.compile(r"^\d{4}-\d{4}-\d{4}-\d{3}[\dX]$")


def _is_orcid(s):
    return bool(_ORCID_RE.match(s or ""))

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------

DEFAULT_IN = os.path.join(os.path.dirname(__file__), "bbn_baselines", "bbn_corpus.json")
OUT_DIR = os.path.join(os.path.dirname(__file__), "bbn_baselines")

ENTRY_GATE_Z = -3.0                      # Westerbaan's outlier cut: a gap with z below this

PRIOR = 0.95                             # pi = P(H=1)
PRIOR_SWEEP = [0.99, 0.98, 0.95, 0.90, 0.80]

ALPHA = 0.50                             # alpha: manipulated share of an attacking author's papers
ALPHA_SWEEP = [0.10, 0.20, 0.30, 0.40, 0.50]

# m(b): the bin distribution of a manipulated paper's gap.
MANIP_DIST = {"typical": 0.0, "mild_fast": 0.10, "extreme": 0.25,
              "very_extreme": 0.40, "ultra_extreme": 0.25}
# Alternative shapes for m(b).
MANIP_SWEEP = {
    "default":   {"typical": 0.0, "mild_fast": 0.10, "extreme": 0.25, "very_extreme": 0.40, "ultra_extreme": 0.25},
    "deep-tail": {"typical": 0.0, "mild_fast": 0.05, "extreme": 0.15, "very_extreme": 0.30, "ultra_extreme": 0.50},
    "uniform":   {"typical": 0.0, "mild_fast": 0.25, "extreme": 0.25, "very_extreme": 0.25, "ultra_extreme": 0.25},
    "shallow":   {"typical": 0.0, "mild_fast": 0.40, "extreme": 0.30, "very_extreme": 0.20, "ultra_extreme": 0.10},
}

PSEUDO_COUNT = 0.5                        # lambda: added to every bin of the baseline distribution

MIN_RECORD = 5                            # n_min: gaps an author needs to be scored

FALLBACK_MIN_N = 30                       # N_min: papers a fallback level needs

REMAIN_THRESHOLD = 0.50                   # P(H=1 | E) below this remains on the outlier list

SWEEP_PRINT_CAP = 12                      # cap printed sensitivity rows

# Percentiles for the mild_fast/typical edge in the sensitivity sweep; 15 is the extract's.
Z_OUTER_PCT_SWEEP = [10, 15, 20, 25]
Z_OUTER_PCT_DEFAULT = 15

# ---------------------------------------------------------------------------
# Planted attacks (bbn_plant.py)
# ---------------------------------------------------------------------------

# A self-reviewed paper: its gap becomes PLANT_DAYS days, or stays if it is shorter already.
PLANT_DAYS = [1, 3, 7, 14, 30]
# Self-reviewed papers per author: a number, or a share of the author's papers, rounded up.
# Only papers of a peer-reviewed article type (normal_type) are planted.
PLANT_PAPERS = [1, 2, 3, "25%", "50%", "100%"]
PLANT_AUTHORS = 500                       # drawn from the scored authors that no variant leaves
PLANT_SEED = 1


# ---------------------------------------------------------------------------
# The baseline distribution g: leave-one-author-out, smoothing and fallback
# ---------------------------------------------------------------------------

def smooth(counts, bins):
    """Pseudo-count smoothing of one context's bin counts."""
    total = sum(counts.get(b, 0) for b in bins) + PSEUDO_COUNT * len(bins)
    return {b: (counts.get(b, 0) + PSEUDO_COUNT) / total for b in bins}


def build_pooled(journals, bins):
    """Pooled (all-journal) type-marginal counts, for the last fallback level."""
    pooled = defaultdict(lambda: defaultdict(int))
    for j in journals.values():
        for context, binc in j["baseline_counts"].items():
            article_type = context.split("|")[0]
            for b in bins:
                pooled[article_type][b] += binc.get(b, 0)
    return pooled


def _subtract(counts, own, match, bins):
    """Return a fresh {bin: count} = counts minus the author's matching papers
    (above-ceiling ones included: they are in the counts too)."""
    out = {b: counts.get(b, 0) for b in bins}
    for p in own:
        if match(p):
            out[p["z_bin"]] = out.get(p["z_bin"], 0) - 1
    assert all(v >= 0 for v in out.values()), f"negative leave-one-author count: {out}"
    return out


def baseline_dist(journals, pooled, bins, jid, article_type, page_class, own):
    """g(b | j, t, s) without the author's `own` papers: (smoothed_dist, fallback_level)."""
    jbase = journals.get(jid, {}).get("baseline_counts", {})

    # level 1: journal-specific type+pages (only if the page class is known)
    if page_class not in ("unknown", None):
        c = jbase.get(f"{article_type}|{page_class}")
        if c:
            c = _subtract(c, own,
                          lambda p: p["journal_id"] == jid and p["article_type"] == article_type
                          and p["page_class"] == page_class, bins)
            if sum(c.values()) >= FALLBACK_MIN_N:
                return smooth(c, bins), "journal:type+pages"

    # level 2: journal type marginal (sum over page classes)
    ctm = defaultdict(int)
    for context, binc in jbase.items():
        if context.split("|")[0] == article_type:
            for b in bins:
                ctm[b] += binc.get(b, 0)
    ctm = _subtract(ctm, own,
                    lambda p: p["journal_id"] == jid and p["article_type"] == article_type, bins)
    if sum(ctm.values()) >= FALLBACK_MIN_N:
        return smooth(ctm, bins), "journal:type"

    # level 3: pooled type marginal (last fallback level, returned regardless of count)
    cp = _subtract(pooled.get(article_type, {}), own,
                   lambda p: p["article_type"] == article_type, bins)
    return smooth(cp, bins), "pooled:type"


# ---------------------------------------------------------------------------
# Inference  (LR < 1 counts against the baseline)
# ---------------------------------------------------------------------------

def gap_lr(z_bin, gdist, alpha, manip=MANIP_DIST):
    """LR_i = g_i / (alpha * m_i + (1 - alpha) * g_i)."""
    g = gdist[z_bin]
    attack = alpha * manip[z_bin] + (1 - alpha) * g
    return g / attack


def score_author(gaps, journals, pooled, bins, alpha, prior, want_detail=False,
                 manip=MANIP_DIST):
    """(P(H=1 | E), log_odds, detail) over the author's usable gaps, with
    log_odds = log prior odds + SUM log LR_i (natural log; W = log_odds / ln 10)."""
    log_odds = math.log(prior / (1 - prior))
    detail = []
    for gap in gaps:
        gdist, fallback_level = baseline_dist(
            journals, pooled, bins, gap["journal_id"], gap["article_type"], gap["page_class"], gaps)
        lr = gap_lr(gap["z_bin"], gdist, alpha, manip)
        log_odds += math.log(lr)
        if want_detail:
            detail.append({
                "doi": gap.get("doi"), "journal_id": gap["journal_id"],
                "z": gap.get("z"), "z_bin": gap["z_bin"],
                "article_type": gap["article_type"], "page_class": gap["page_class"],
                "fallback_level": fallback_level,
                "baseline_p": round(gdist[gap["z_bin"]], 6),
                "lr": round(lr, 6),
                "above_ceiling": gap.get("above_ceiling", False),
            })
    return log_odds_to_p(log_odds), log_odds, detail


def iter_outliers(data, entry_gate_z=ENTRY_GATE_Z, min_record=MIN_RECORD):
    """Yield (identity, label, gaps) for every author on the outlier list (a gap with
    z < entry_gate_z) whose record holds at least `min_record` gaps."""
    papers = data["papers"]
    labels = data.get("author_labels", {})
    for ident, dois in data["author_index"].items():
        gaps = [{**papers[d], "doi": d} for d in dois if d in papers]
        if len(gaps) < min_record:
            continue
        if any(gap["z"] < entry_gate_z for gap in gaps):
            yield ident, labels.get(ident, ident), gaps


def rank_corpus(data, alpha=ALPHA, prior=PRIOR, manip=MANIP_DIST,
                entry_gate_z=ENTRY_GATE_Z, min_record=MIN_RECORD):
    """Rows sorted by W ascending; each row carries its gaps."""
    bins = data["config"]["z_bins"]
    journals = data["journals"]
    pooled = build_pooled(journals, bins)
    rows = []
    for ident, label, gaps in iter_outliers(data, entry_gate_z, min_record):
        post, log_odds, _ = score_author(gaps, journals, pooled, bins, alpha, prior, manip=manip)
        n_non_typical = sum(1 for gap in gaps if gap["z_bin"] != "typical")
        worst = min(gaps, key=lambda gap: gap["z"])
        rows.append({
            "ident": ident,
            "name": label, "orcid": ident if _is_orcid(ident) else "",
            "p_baseline": post, "woe": log_odds / math.log(10),     # W, base-10 log-odds
            "n_gaps": len(gaps), "n_non_typical": n_non_typical,
            "n_journals": len({gap["journal_id"] for gap in gaps}),
            "lowest_z": worst["z"], "lowest_bin": worst["z_bin"], "gaps": gaps,
        })
    rows.sort(key=lambda r: r["woe"])   # weight of evidence: orders even when P underflows
    return rows, journals, pooled, bins


# ---------------------------------------------------------------------------
# Re-binning for the discretization (typical-boundary) sensitivity sweep
# ---------------------------------------------------------------------------

def _edges_for_outer(config, outer_pct):
    """Return [(z_threshold, bin), ...] with the outer (mild_fast/typical) edge at
    `outer_pct`, reading the corpus's own pooled percentiles. The fast-tail cuts
    stay fixed at p0.1/p1/p5 (the extract's PCT_EDGES); only the outer edge moves.
    Raises KeyError if a needed percentile is absent from config.z_percentiles.
    """
    pct = config["z_percentiles"]
    return [(pct["p0.1"], "ultra_extreme"), (pct["p1"], "very_extreme"),
            (pct["p5"], "extreme"), (pct[f"p{outer_pct}"], "mild_fast"),
            (float("inf"), "typical")]


def _bin_of(z, edges):
    """z-bin for a continuous z under `edges` (ascending upper thresholds)."""
    for edge, label in edges:
        if z <= edge:
            return label
    return "typical"


def rebin_corpus(data, outer_pct):
    """A shallow copy of `data` with every paper re-binned under a different outer
    edge and the per-journal baseline counts rebuilt to match.
    """
    edges = _edges_for_outer(data["config"], outer_pct)
    bins = data["config"]["z_bins"]

    new_papers = {}
    for doi, p in data["papers"].items():
        z = p.get("z")
        new_papers[doi] = {**p, "z_bin": _bin_of(z, edges) if z is not None else p.get("z_bin")}

    counts = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))
    for p in new_papers.values():
        if p.get("z_bin") is None:      # above-ceiling papers count, as in the extract
            continue
        counts[p["journal_id"]][f'{p["article_type"]}|{p["page_class"]}'][p["z_bin"]] += 1
    new_journals = {
        jid: {"baseline_counts": {context: {b: binc.get(b, 0) for b in bins}
                                  for context, binc in contexts.items()}}
        for jid, contexts in counts.items()
    }
    return {**data, "papers": new_papers, "journals": new_journals}


# ---------------------------------------------------------------------------
# Result functions for console output
# ---------------------------------------------------------------------------

def tier_of(n_gaps):
    """Confidence tier by record length: low (n<4), medium (4-9), high (n>=10)."""
    if n_gaps < 4:
        return "low"
    return "medium" if n_gaps < 10 else "high"


def print_breakdowns(rows, remaining, min_journal=5, cap=25):
    """The remaining authors per confidence tier, and the journals with the most
    remaining authors (an author counted once per journal)."""
    tiers = ["low", "medium", "high"]
    ranges = {"low": "n<4", "medium": "4<=n<=9", "high": "n>=10"}
    tot = {t: 0 for t in tiers}
    short = {t: 0 for t in tiers}
    for r in rows:
        tot[tier_of(r["n_gaps"])] += 1
    for r in remaining:
        short[tier_of(r["n_gaps"])] += 1

    print("\n=== REMAINING BY CONFIDENCE TIER (n_gaps: low<4, medium=4-9, high>=10) ===")
    print(f"  {'tier':<8}{'range':<10}{'authors':>9}{'remaining':>13}{'pct':>9}")
    for t in tiers:
        pct = 100 * short[t] / tot[t] if tot[t] else 0.0
        print(f"  {t:<8}{ranges[t]:<10}{tot[t]:>9}{short[t]:>13}{pct:>8.2f}%")
    gt, gs = sum(tot.values()), sum(short.values())
    print(f"  {'total':<8}{'':<10}{gt:>9}{gs:>13}{100*gs/max(gt,1):>8.2f}%")

    jcount = defaultdict(int)
    for r in remaining:
        for jid in {gap["journal_id"] for gap in r["gaps"]}:
            jcount[jid] += 1
    ranked = sorted(jcount.items(), key=lambda kv: (-kv[1], str(kv[0])))
    print(f"\n=== JOURNALS BY #REMAINING AUTHORS (>= {min_journal}; counted per journal) ===")
    print(f"  {'journal_id':<12}{'remaining':>12}")
    for jid, c in ranked[:cap]:
        if c < min_journal:
            break
        print(f"  {str(jid):<12}{c:>12}")

def log_odds_to_p(log_odds):
    """P(H=1 | E) from log-odds, overflow-safe; below ~1e-308 only W stays ordered."""
    if log_odds >= 0:
        return 1.0 / (1.0 + math.exp(-log_odds))
    e = math.exp(log_odds)
    return e / (1.0 + e)


def fmt_p(p):
    """Never render a non-zero posterior as a misleading 0.000."""
    return f"{p:.4f}" if p >= 1e-4 else f"{p:.2e}"


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="BBN author-centric inference.")
    parser.add_argument("--in", dest="in_path", default=DEFAULT_IN, help="corpus JSON from extract")
    parser.add_argument("--threshold", type=float, default=REMAIN_THRESHOLD,
                        help="P(H=1 | E) below which an author remains on the outlier list")
    parser.add_argument("--entry-gate-z", type=float, default=ENTRY_GATE_Z,
                        help="entry gate: on the outlier list with a gap whose z is below this")
    parser.add_argument("--min-record", type=int, default=MIN_RECORD,
                        help="minimum record n_min: gaps an author needs to be scored")
    parser.add_argument("--selftest", action="store_true", help="run synthetic validation and exit")
    args = parser.parse_args()

    if args.selftest:
        return selftest()

    if not os.path.exists(args.in_path):
        raise SystemExit(f"Run bbn_extract.py first; {args.in_path} not found.")
    with open(args.in_path, encoding="utf-8") as f:
        data = json.load(f)

    assert set(MANIP_DIST) == set(data["config"]["z_bins"]), "MANIP_DIST keys must match z_bins"

    rows, journals, pooled, bins = rank_corpus(data, ALPHA, PRIOR,
                                               entry_gate_z=args.entry_gate_z,
                                               min_record=args.min_record)
    remaining = [r for r in rows if r["p_baseline"] < args.threshold]

    print(f"Model: {data['model']} | entry_gate_z={args.entry_gate_z} | "
          f"min_record={args.min_record} | alpha={ALPHA} | "
          f"prior P(H=1)={PRIOR} | MANIP_DIST={MANIP_DIST}")
    print(f"Scored {len(rows)} authors (>=1 gap with z < {args.entry_gate_z}); "
          f"{len(remaining)} below threshold {args.threshold}.")

    # --- ranking CSV (all scored authors) ---------------------------------
    rank_path = os.path.join(OUT_DIR, "bbn_ranking.csv")
    cols = ["name", "orcid", "p_baseline", "woe", "n_gaps", "n_non_typical", "n_journals",
            "lowest_z", "lowest_bin"]
    with open(rank_path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            out = dict(r)
            out["p_baseline"] = f"{r['p_baseline']:.6g}"
            out["woe"] = round(r["woe"], 3)
            w.writerow({c: out[c] for c in cols})
    print(f"Wrote {rank_path}")

    # --- results JSON (all scored authors, evidence per gap) ---------------
    authors_out = []
    for r in rows:
        _, _, detail = score_author(r["gaps"], journals, pooled, bins, ALPHA, PRIOR, True)
        detail.sort(key=lambda d: d["lr"])
        authors_out.append({
            "name": r["name"], "orcid": r["orcid"], "p_baseline": r["p_baseline"],
            "woe": round(r["woe"], 3),
            "remains": r["p_baseline"] < args.threshold,
            "n_gaps": r["n_gaps"], "n_non_typical": r["n_non_typical"],
            "n_journals": r["n_journals"],
            "gaps": detail,
        })
    json_path = os.path.join(OUT_DIR, "bbn_scored.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump({"entry_gate_z": args.entry_gate_z, "alpha": ALPHA, "prior": PRIOR,
                   "remain_threshold": args.threshold, "manip_dist": MANIP_DIST,
                   "n_scored": len(authors_out),
                   "n_remaining": sum(1 for a in authors_out if a["remains"]),
                   "authors": authors_out},
                  f, ensure_ascii=False, indent=2)
    print(f"Wrote {json_path}")

    # --- console: the remaining authors and the evidence of the first ------
    print("\n=== REMAINING ON THE OUTLIER LIST (lowest P(H=1 | E) first) ===")
    print("  (W = log10 posterior odds of H=1; P can underflow, W stays ordered)")
    for r in remaining:
        tag = f" {r['orcid']}" if r["orcid"] else ""
        print(f"  P(H=1|E)={fmt_p(r['p_baseline']):>9}  W={r['woe']:>7.2f}  {r['name']:<28} "
              f"n_gaps={r['n_gaps']:<3} non-typ={r['n_non_typical']:<3} "
              f"j={r['n_journals']:<2} worst_z={r['lowest_z']:>7} [{r['lowest_bin']}]{tag}")

    if remaining:
        top = authors_out[0]
        print(f"\n=== EVIDENCE BREAKDOWN (lowest-scoring author: {top['name']!r}) ===")
        print("  (LR < 1 counts against the baseline)")
        for d in top["gaps"][:10]:
            print(f"     z={d['z']:>7} {d['z_bin']:<12} j={d['journal_id']:<7} "
                  f"g={d['baseline_p']:.4f} [{d['fallback_level']:<17}] LR={d['lr']:>7.3f}")
        if len(top["gaps"]) > 10:
            print(f"     ... (+{len(top['gaps']) - 10} more gaps)")

    # --- result breakdowns for the thesis tables --------------------------
    print_breakdowns(rows, remaining)

    # --- sensitivity sweeps on the remaining ------------------------------
    if remaining:
        sweep = remaining[:SWEEP_PRINT_CAP]
        labels = [r["name"].split()[-1][:11] for r in sweep]
        print(f"\n=== ALPHA SENSITIVITY  (P(H=1|E), prior={PRIOR}; top {len(sweep)} remaining) ===")
        print("  alpha  " + "  ".join(f"{l:>11}" for l in labels))
        for a in ALPHA_SWEEP:
            line = f"  {a:<6}"
            for r in sweep:
                p = score_author(r["gaps"], journals, pooled, bins, a, PRIOR)[0]
                line += f"  {fmt_p(p):>11}"
            print(line)

        print(f"\n=== PRIOR SENSITIVITY  (P(H=1|E), alpha={ALPHA}; top {len(sweep)} remaining) ===")
        print("  prior   " + "  ".join(f"{l:>11}" for l in labels))
        for pr in PRIOR_SWEEP:
            line = f"  {pr:<6}"
            for r in sweep:
                p = score_author(r["gaps"], journals, pooled, bins, ALPHA, pr)[0]
                line += f"  {fmt_p(p):>11}"
            print(line)

        # --- the shape of m(b) ---------------------------------------------
        print(f"\n=== SHAPE OF m(b) SENSITIVITY  (P(H=1|E), alpha={ALPHA}, prior={PRIOR}; "
              f"top {len(sweep)}) ===")
        print("  shape       " + "  ".join(f"{l:>11}" for l in labels))
        for sname, mdist in MANIP_SWEEP.items():
            line = f"  {sname:<11}"
            for r in sweep:
                p = score_author(r["gaps"], journals, pooled, bins, ALPHA, PRIOR, manip=mdist)[0]
                line += f"  {fmt_p(p):>11}"
            print(line)

        default_pos = {r["ident"]: i for i, r in enumerate(remaining)}
        default_set = set(default_pos)
        print(f"\n=== m(b) RANKING STABILITY vs default (default remaining n={len(remaining)}) ===")
        print("  (in-common = authors remaining under both; |Drank| = shift in rank among the "
              "remaining)")
        for sname, mdist in MANIP_SWEEP.items():
            rows_s, *_ = rank_corpus(data, ALPHA, PRIOR, manip=mdist,
                                     entry_gate_z=args.entry_gate_z, min_record=args.min_record)
            sl_s = [r for r in rows_s if r["p_baseline"] < args.threshold]
            pos_s = {r["ident"]: i for i, r in enumerate(sl_s)}
            common = default_set & set(pos_s)
            shifts = sorted(abs(default_pos[i] - pos_s[i]) for i in common)
            med = shifts[len(shifts) // 2] if shifts else 0
            print(f"  {sname:<11} size={len(sl_s):<5} in-common={len(common):>4}/{len(default_set):<4} "
                  f"median|Drank|={med:<4} max|Drank|={shifts[-1] if shifts else 0}")

        # --- the mild_fast/typical edge; the other edges and the outlier list stay ---
        pcts = data.get("config", {}).get("z_percentiles", {})
        needed = [px for px in Z_OUTER_PCT_SWEEP if f"p{px}" in pcts]
        if f"p{Z_OUTER_PCT_DEFAULT}" in pcts and len(needed) >= 2:
            reb_rows = {px: rank_corpus(rebin_corpus(data, px), ALPHA, PRIOR,
                                        entry_gate_z=args.entry_gate_z,
                                        min_record=args.min_record)[0] for px in needed}
            reb_def = rebin_corpus(data, Z_OUTER_PCT_DEFAULT)["papers"]
            drift = sum(1 for d, p in reb_def.items()
                        if p.get("z_bin") != data["papers"][d].get("z_bin"))
            print(f"\n=== Z-EDGE (typical boundary p_x) SENSITIVITY  (P(H=1|E), alpha={ALPHA}, "
                  f"prior={PRIOR}; top {len(sweep)}) ===")
            print(f"  (only the mild_fast/typical edge moves; outlier list fixed by z<{args.entry_gate_z}. "
                  f"rebuilt-p{Z_OUTER_PCT_DEFAULT} vs stored z_bin: {drift} papers differ.)")
            print("  p_x    " + "  ".join(f"{l:>11}" for l in labels))
            for px in needed:
                by_ident = {r["ident"]: r for r in reb_rows[px]}
                line = f"  p{px:<5}"
                for r in sweep:
                    rr = by_ident.get(r["ident"])
                    line += f"  {(fmt_p(rr['p_baseline']) if rr else '--'):>11}"
                print(line)

            ref_sl = [r for r in reb_rows[Z_OUTER_PCT_DEFAULT] if r["p_baseline"] < args.threshold]
            ref_pos = {r["ident"]: i for i, r in enumerate(ref_sl)}
            ref_set = set(ref_pos)
            print(f"\n=== Z-EDGE RANKING STABILITY vs p{Z_OUTER_PCT_DEFAULT}  "
                  f"(p{Z_OUTER_PCT_DEFAULT} remaining n={len(ref_set)}) ===")
            print("  (in-common = authors remaining under both; |Drank| = shift in rank among the "
                  "remaining)")
            for px in needed:
                sl_s = [r for r in reb_rows[px] if r["p_baseline"] < args.threshold]
                pos_s = {r["ident"]: i for i, r in enumerate(sl_s)}
                common = ref_set & set(pos_s)
                shifts = sorted(abs(ref_pos[i] - pos_s[i]) for i in common)
                med = shifts[len(shifts) // 2] if shifts else 0
                print(f"  p{px:<5} size={len(sl_s):<5} in-common={len(common):>4}/{len(ref_set):<4} "
                      f"median|Drank|={med:<4} max|Drank|={shifts[-1] if shifts else 0}")
        else:
            print("\n=== Z-EDGE SENSITIVITY skipped: corpus lacks config.z_percentiles "
                  f"for p{Z_OUTER_PCT_DEFAULT} and neighbours ===")


# ---------------------------------------------------------------------------
# Self-test (synthetic corpus; no DB / data file needed)
# ---------------------------------------------------------------------------

def _approx(a, b, tol=1e-4):
    return abs(a - b) <= tol


def selftest():
    bins = ["typical", "mild_fast", "extreme", "very_extreme", "ultra_extreme"]
    # Journal J1: author papers are INCLUDED in the baseline (as extract emits them);
    # leave-one-author exclusion subtracts them back out at scoring time.
    journals = {
        "J1": {"baseline_counts": {
            "normal_type|normal": {"typical": 80, "mild_fast": 10, "extreme": 6,
                                   "very_extreme": 3, "ultra_extreme": 1},
            "fast_type|short":    {"typical": 18, "mild_fast": 5, "extreme": 3,
                                   "very_extreme": 2, "ultra_extreme": 2},
        }},
    }
    pooled = build_pooled(journals, bins)
    # A fixed operating point, so the selftest checks the math, not the defaults.
    A_T = 0.10
    M_T = {"typical": 0.0, "mild_fast": 0.15, "extreme": 0.20,
           "very_extreme": 0.25, "ultra_extreme": 0.40}
    P = lambda gaps, a=A_T, pr=PRIOR: score_author(gaps, journals, pooled, bins, a, pr, manip=M_T)[0]

    def gap(zb, z, doi, t="normal_type", p="normal"):
        return {"journal_id": "J1", "article_type": t, "page_class": p, "z_bin": zb, "z": z, "doi": doi}

    A = [gap("very_extreme", -5.0, "A1")]
    C = [gap("typical", 0.2, "C1")]
    # z=-3.5 (not -3.0) so this gap is unambiguously past the ENTRY_GATE_Z
    # boundary and stays on the outlier list; the label "extreme" here is just a
    # synthetic bin tag for exercising the fallback, unrelated to the real corpus's
    # percentile-derived bin edges.
    D = [gap("extreme", -3.5, "D1", t="fast_type", p="short")]
    E = [gap("ultra_extreme", -9.0, "E1")]

    ok = True
    def check(name, cond):
        nonlocal ok
        print(f"  [{'PASS' if cond else 'FAIL'}] {name}")
        ok = ok and cond

    # 1. leave-one-author posterior for a single very_extreme paper (hand-computed,
    #    5 bins, MANIP very_extreme=0.25). LOO: ve 3->2, total 99>=30 -> level1;
    #    smooth denom 99+0.5*5=101.5; g=(2+.5)/101.5=.0246305;
    #    att=.1*.25+.9*g=.0471675; LR=.522197; odds=19*LR=9.92174; P=.908438
    pA = P(A)
    check(f"LOO very_extreme posterior == 0.9084  (got {pA:.6f})", _approx(pA, 0.908438))

    # 2. without exclusion the same author gets a HIGHER P(H=1 | E)
    #    g=(3+.5)/(100+2.5)=.0341463; att=.025+.9*g=.0557317; LR=.612691; P=.920895
    g0, _ = baseline_dist(journals, pooled, bins, "J1", "normal_type", "normal", [])
    lr0 = gap_lr("very_extreme", g0, A_T, M_T)
    odds0 = (PRIOR / (1 - PRIOR)) * lr0
    p_noloo = odds0 / (1 + odds0)
    check(f"no-exclusion posterior == 0.9209  (got {p_noloo:.6f})", _approx(p_noloo, 0.920895))
    check("leave-one-author LOWERS P(H=1 | E) for the anomaly", pA < p_noloo)

    # 3. an ultra_extreme gap counts more against the baseline than a very_extreme one
    #    in the same context.
    g_ve, _ = baseline_dist(journals, pooled, bins, "J1", "normal_type", "normal", A)
    g_ue, _ = baseline_dist(journals, pooled, bins, "J1", "normal_type", "normal", E)
    lr_ve = gap_lr("very_extreme", g_ve, A_T, M_T)
    lr_ue = gap_lr("ultra_extreme", g_ue, A_T, M_T)
    check(f"LR_ultra ({lr_ue:.3f}) < LR_very_extreme ({lr_ve:.3f})", lr_ue < lr_ve)
    check(f"ultra_extreme author scored lower than very_extreme  "
          f"(P {P(E):.3f} < {P(A):.3f})", P(E) < P(A))

    # 4. LR_typical == 1/(1-alpha) exactly, independent of counts/fallback
    gt, _ = baseline_dist(journals, pooled, bins, "J1", "normal_type", "normal", C)
    lrt = gap_lr("typical", gt, A_T, M_T)
    check(f"LR_typical == 1/(1-alpha)=1.11111  (got {lrt:.8f})", _approx(lrt, 1 / (1 - A_T), 1e-9))

    # 5. a typical-only author, and an author whose worst gap doesn't pass the
    #    z<-3 entry gate, are NOT on the outlier list; those with a gap past it are.
    data = {"papers": {"A1": A[0], "C1": C[0], "D1": D[0], "E1": E[0]},
            "author_index": {"AuthA": ["A1"], "AuthC": ["C1"], "AuthD": ["D1"], "AuthE": ["E1"]}}
    # One paper each, so these checks pin min_record=1; 5c tests MIN_RECORD.
    cand = {ident for ident, _, _ in iter_outliers(data, min_record=1)}
    check("outlier list = {AuthA, AuthD, AuthE} (typical-only AuthC excluded)",
          cand == {"AuthA", "AuthD", "AuthE"})

    # 5b. an author whose single gap sits AT the boundary (z == threshold) is
    #     excluded: the cut is strictly "<", matching Westerbaan's "<-3" wording.
    boundary_data = {"papers": {"B1": gap("very_extreme", ENTRY_GATE_Z, "B1")},
                     "author_index": {"AuthB": ["B1"]}}
    cand_boundary = {ident for ident, _, _ in iter_outliers(boundary_data, min_record=1)}
    check("author with z exactly at the threshold is NOT on the outlier list (strict <)",
          cand_boundary == set())

    # 5c. min_record gates on record length only, and is a no-op at 1.
    #     AuthA/AuthC/AuthD/AuthE each hold a single paper, so any min_record > 1
    #     empties the outlier list; a 2-paper author survives min_record=2.
    check("min_record=1 is a no-op on the outlier list",
          {i for i, _, _ in iter_outliers(data, min_record=1)} == cand)
    check(f"MIN_RECORD default ({MIN_RECORD}) is applied when min_record is omitted",
          {i for i, _, _ in iter_outliers(data)}
          == (cand if MIN_RECORD <= 1 else set()))
    check("min_record=2 drops every single-paper author",
          {i for i, _, _ in iter_outliers(data, min_record=2)} == set())
    two_paper = {"papers": {"A1": A[0], "T1": C[0]},
                 "author_index": {"AuthLong": ["A1", "T1"]}}
    check("min_record=2 keeps a 2-paper author whose worst gap passes z<-3",
          {i for i, _, _ in iter_outliers(two_paper, min_record=2)} == {"AuthLong"})
    check("min_record=3 drops that same 2-paper author",
          {i for i, _, _ in iter_outliers(two_paper, min_record=3)} == set())

    # ORCID identity -> display label resolved, orcid column populated
    odata = {"config": {"z_bins": bins}, "journals": journals,
             "papers": {"P1": A[0]},
             "author_index": {"0000-0001-2345-6789": ["P1"]},
             "author_labels": {"0000-0001-2345-6789": "Jane Doe"}}
    orows = rank_corpus(odata, min_record=1)[0]
    check("ORCID identity -> name=label and orcid column set",
          orows[0]["name"] == "Jane Doe" and orows[0]["orcid"] == "0000-0001-2345-6789")

    # 6. full fallback chain with post-exclusion FALLBACK_MIN_N:
    #    D's fast_type|short has 30; minus D's paper -> 29 < 30 -> journal:type (29) < 30
    #    -> pooled:type (last fallback level)
    _, lvlD = baseline_dist(journals, pooled, bins, "J1", "fast_type", "short", D)
    check(f"fallback falls through to pooled:type  (got {lvlD})", lvlD == "pooled:type")

    # 7. ranking orders ascending by P(H=1 | E) (= ascending W)
    rows, *_ = rank_corpus({"config": {"z_bins": bins}, "journals": journals,
                            "papers": data["papers"], "author_index": data["author_index"]},
                           min_record=1)
    ps = [r["p_baseline"] for r in rows]
    check("ranking is sorted ascending by P(H=1 | E)", ps == sorted(ps))

    # 8. re-binning for the z-edge sweep. A tiny corpus with known percentiles and
    #    one paper (z=-0.7) parked between p15 and p25: it must be `typical` under
    #    the p15 edge and `mild_fast` under a tighter p25 edge, and the rebuilt
    #    baseline must move exactly one count between those bins.
    edge_cfg = {"z_bins": bins,
                "z_percentiles": {"p0.1": -6.0, "p1": -2.9, "p5": -1.6, "p10": -1.1,
                                  "p15": -0.9, "p20": -0.6, "p25": -0.4, "p50": 0.0}}
    edge_papers = {
        "Q1": {"journal_id": "J9", "z": -0.70, "z_bin": "typical",
               "article_type": "normal_type", "page_class": "normal"},
        "Q2": {"journal_id": "J9", "z": -4.00, "z_bin": "very_extreme",
               "article_type": "normal_type", "page_class": "normal"},
    }
    edge_data = {"config": edge_cfg, "papers": edge_papers,
                 "author_index": {"AuthQ": ["Q1", "Q2"]}}
    reb15 = rebin_corpus(edge_data, 15)
    reb25 = rebin_corpus(edge_data, 25)
    check("z=-0.7 is `typical` under the p15 outer edge",
          reb15["papers"]["Q1"]["z_bin"] == "typical")
    check("z=-0.7 becomes `mild_fast` under the tighter p25 outer edge",
          reb25["papers"]["Q1"]["z_bin"] == "mild_fast")
    check("z=-4.0 stays `very_extreme` (inner cuts fixed) under both edges",
          reb15["papers"]["Q2"]["z_bin"] == "very_extreme"
          and reb25["papers"]["Q2"]["z_bin"] == "very_extreme")
    c15 = reb15["journals"]["J9"]["baseline_counts"]["normal_type|normal"]
    c25 = reb25["journals"]["J9"]["baseline_counts"]["normal_type|normal"]
    check("rebuilt baseline moves exactly one count typical->mild_fast at p25",
          c15["typical"] == 1 and c15["mild_fast"] == 0
          and c25["typical"] == 0 and c25["mild_fast"] == 1)
    check("outlier list is edge-invariant (z<-3 entry gate is on continuous z)",
          {i for i, _, _ in iter_outliers(reb15, min_record=1)}
          == {i for i, _, _ in iter_outliers(reb25, min_record=1)})

    # 9. above-ceiling papers: in the author's record AND in the baseline counts (they
    #    only stay out of mu_j/sigma_j and the edges; see bbn_extract.py --selftest).
    #    H1 is a typical above-ceiling paper in A1's J1 context, so it is one of J1's
    #    80 typical counts and leave-one-author must take it out like any own paper.
    H = [dict(gap("typical", 2.5, "H1"), above_ceiling=True)]
    g_a, _ = baseline_dist(journals, pooled, bins, "J1", "normal_type", "normal", A)
    g_ah, lvl_ah = baseline_dist(journals, pooled, bins, "J1", "normal_type", "normal", A + H)
    #    typical 80 -> 79, total 100 -> 98: g = (79 + .5) / (98 + 2.5)
    check(f"subtracting A's above-ceiling paper changes A's baseline distribution "
          f"(typical {g_a['typical']:.6f} -> {g_ah['typical']:.6f} == 0.791045)",
          g_ah != g_a and lvl_ah == "journal:type+pages"
          and _approx(g_ah["typical"], 79.5 / 100.5, 1e-12))
    lr_h = gap_lr("typical", g_ah, A_T, M_T)
    check(f"above-ceiling typical paper gets LR = 1/(1-alpha)  (got {lr_h:.8f})",
          _approx(lr_h, 1 / (1 - A_T), 1e-9))
    odds_ah = (PRIOR / (1 - PRIOR)) * gap_lr("very_extreme", g_ah, A_T, M_T) * lr_h
    check(f"it counts in the author's favour: P(A+H) == {odds_ah / (1 + odds_ah):.6f} > P(A)",
          _approx(P(A + H), odds_ah / (1 + odds_ah), 1e-12) and P(A + H) > P(A))
    #    Consistent data: the above-ceiling paper is J3's only typical count, so
    #    subtracting it gives 0. Inconsistent data (a count it is not in) trips the
    #    no-negative assert instead of silently going to -1.
    def j3(typical):
        return {"J3": {"baseline_counts": {"normal_type|normal": {
            "typical": typical, "mild_fast": 30, "extreme": 0, "very_extreme": 0,
            "ultra_extreme": 0}}}}
    H3 = [dict(gap("typical", 2.5, "H3"), journal_id="J3", above_ceiling=True)]
    g3, lvl3 = baseline_dist(j3(1), build_pooled(j3(1), bins), bins, "J3",
                              "normal_type", "normal", H3)
    check("leave-one-author takes the above-ceiling paper out (typical 1 -> 0)",
          lvl3 == "journal:type+pages" and _approx(g3["typical"], 0.5 / 32.5, 1e-12))
    try:
        baseline_dist(j3(0), build_pooled(j3(0), bins), bins, "J3", "normal_type", "normal", H3)
        tripped = False
    except AssertionError:
        tripped = True
    check("a count that would go negative trips the assert (never silently -1)", tripped)
    #    record length counts it; the entry gate does not depend on it
    rec = {"papers": {"A1": A[0], "H1": H[0]}, "author_index": {"AuthAH": ["A1", "H1"]}}
    check("above-ceiling paper counts toward min_record (A1+H1 scored at min_record=2)",
          {i for i, _, _ in iter_outliers(rec, min_record=2)} == {"AuthAH"})
    only_h = {"papers": {"H1": H[0]}, "author_index": {"AuthH": ["H1"]}}
    check("an above-ceiling paper alone never passes the entry gate",
          {i for i, _, _ in iter_outliers(only_h, min_record=1)} == set())
    #    rebin_corpus matches the extract: the above-ceiling paper is counted, and the
    #    edges still come from config.z_percentiles (the extract's <= tau sample)
    reb_h = rebin_corpus({**edge_data, "papers": {**edge_papers, "Q3": {
        "journal_id": "J9", "z": 2.5, "z_bin": "typical", "article_type": "normal_type",
        "page_class": "normal", "above_ceiling": True}}}, 15)
    check("rebin_corpus counts above-ceiling papers in the rebuilt baseline (typical 1 -> 2)",
          reb_h["journals"]["J9"]["baseline_counts"]["normal_type|normal"]
          == {**c15, "typical": c15["typical"] + 1})
    check("rebin_corpus edges ignore the above-ceiling paper (Q1, Q2 bins unchanged)",
          all(reb_h["papers"][q]["z_bin"] == reb15["papers"][q]["z_bin"] for q in ("Q1", "Q2")))

    print("\nSELFTEST:", "ALL PASS" if ok else "FAILURES PRESENT")
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    if isinstance(sys.stdout, io.TextIOWrapper):
        sys.stdout.reconfigure(encoding="utf-8")    # author names do not fit the Windows console codepage
    main()