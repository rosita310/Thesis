"""
Sensitivity analysis of the PC member citation BBN: the remaining members under every
variant of SENSITIVITY_VARIANTS, one setting changed at a time, against those of the default
settings.

The remaining members are the gated members with P(H=1 | E) below REMAIN_THRESHOLD, as in
bbn_infer.py. Per variant: the members scored and gated, how many remain, how many of these
also remain under the default settings (kept) and how many not (new), and the rank of the
default's first members.

    python bbn_report.py [--in bbn/bbn_cs3_corpus.json]
"""

from __future__ import annotations

from bbn_infer import corpus_path_argument, load_corpus, rank_corpus
from cs3_config import REMAIN_THRESHOLD, SENSITIVITY_VARIANTS

TRACKED = 3          # the default's first members, whose rank is printed per variant


def remaining(rows, threshold=REMAIN_THRESHOLD) -> list[str]:
    """The pids of the gated members below the threshold, in ranking order."""
    return [r["pid"] for r in rows if r["passes_gate"] and r["p_baseline"] < threshold]


def compare(rows, default: list[str], tracked: list[str]) -> dict:
    """A variant's ranking against the remaining members `default` of the default settings."""
    left = remaining(rows)
    kept = sum(pid in set(default) for pid in left)
    return {"scored": len(rows), "gated": sum(r["passes_gate"] for r in rows),
            "size": len(left), "kept": kept, "new": len(left) - kept,
            "ranks": [left.index(pid) + 1 if pid in left else None for pid in tracked],
            "remaining": left}


def run_variants(data, variants=SENSITIVITY_VARIANTS) -> tuple[dict, list[dict]]:
    """The default settings and every variant, each compared with the default."""
    default_rows = rank_corpus(data)
    default = remaining(default_rows)
    tracked = default[:TRACKED]
    run = {"group": "default", "label": "default", **compare(default_rows, default, tracked)}
    results = [{"group": group, "label": label,
                **compare(rank_corpus(data, **kwargs), default, tracked)}
               for group, entries in variants.items() for label, kwargs in entries]
    return run, results


def always_remaining(run: dict, results: list[dict]) -> list[str]:
    """The default's remaining members that remain under every variant too."""
    common = set(run["remaining"])
    for result in results:
        common &= set(result["remaining"])
    return [pid for pid in run["remaining"] if pid in common]


def print_results(run: dict, results: list[dict]) -> None:
    print(f"=== STABILITY OF THE REMAINING MEMBERS: one setting changed at a time "
          f"(default: {run['size']} remaining of {run['gated']} gated, "
          f"{run['scored']} scored) ===")
    print("  kept: also remaining under the default; ranks: of the default's first "
          f"{len(run['ranks'])} among the variant's remaining members (-: not among them)")
    print(f"  {'variant':<30}{'scored':>8}{'gated':>7}{'size':>6}{'kept':>6}{'new':>5}  ranks")
    group = None
    for r in [run] + results:
        if r["group"] != group:
            group = r["group"]
            print()
        ranks = ", ".join("-" if k is None else str(k) for k in r["ranks"])
        print(f"  {r['label']:<30}{r['scored']:>8}{r['gated']:>7}{r['size']:>6}"
              f"{r['kept']:>6}{r['new']:>5}  {ranks}")
    common = always_remaining(run, results)
    print(f"\n  remaining under every variant: {len(common)} of {run['size']}")


def main():
    in_path = corpus_path_argument("CS3 sensitivity analysis of the PC member citation BBN.")
    run, results = run_variants(load_corpus(in_path))
    print_results(run, results)


if __name__ == "__main__":
    main()
