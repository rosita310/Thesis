"""
Plants coerced citations in the seats of members that no variant of the model leaves, and
counts how many of them each variant leaves then. Writes bbn_cs3_planted.csv beside the
corpus.

In a coerced seat each of the k reviewed papers (review_load) cites x (`extra`) more of the
member's works, and an explainable share of these does not count. Also prints, per surplus
bin, how often the surplus of a real seat fits in its k most citing papers.

    python bbn_plant.py [--in bbn/bbn_cs3_corpus.json]
"""

from __future__ import annotations

import csv
import math
import random
import statistics
from collections import defaultdict

from bbn_infer import (classify, corpus_path_argument, load_corpus, manip_dist, passes_gate,
                       rank_corpus, score_member, state_counts, surplus_bin)
from cs3_config import (DEEP_SHARE, DEPTH_EDGE, MANIP_DIST, PLANT_ALONE, PLANT_EXPLAINABLE,
                        PLANT_EXTRA, PLANT_MEMBERS, PLANT_SEATS, PLANT_SEED, REMAIN_THRESHOLD,
                        REVIEWS_PER_PAPER, STATES, SURPLUS_EDGES)

VARIANTS = {"depth": {}, "no depth": {"depth_edge": math.inf, "deep_share": 0.0}}

COLUMNS = ["variant", "explainable", "extra", "seats", "members", "remaining",
           "remaining_ungated", "others_remaining", "median_planted"]


def review_load(seat, reviews=REVIEWS_PER_PAPER) -> int:
    """k = reviews * papers / pc_size, rounded up, at most papers."""
    return min(seat["papers"], math.ceil(reviews * seat["papers"] / seat["pc_size"]))


def coerce(seat, extra, reviews=REVIEWS_PER_PAPER, explainable=0.0) -> dict:
    k = review_load(seat, reviews)
    new_citing = round(k * (1 - explainable ** extra) * (1 - seat["citing_papers"] / seat["papers"]))
    return {**seat, "citations": seat["citations"] + round(k * extra * (1 - explainable)),
            "citing_papers": seat["citing_papers"] + new_citing,
            "gate_references": seat["gate_references"] + k * extra}


def coerced_seats(n_seats, n) -> int:
    """How many of a member's n seats are coerced: `n_seats`, or a share of the n such as
    '50%', rounded up."""
    if isinstance(n_seats, str):
        return math.ceil(int(n_seats.rstrip("%")) * n / 100)
    return n_seats


def plant(data, order, extra, n_seats, reviews=REVIEWS_PER_PAPER, explainable=0.0) -> dict:
    """The corpus with the first `n_seats` seats (a number, or a share such as '50%') in
    `order` (pid -> seat indexes) of every member in it coerced."""
    members = dict(data["members"])
    for pid, indexes in order.items():
        member = members[pid]
        seats = list(member["seats"])
        for i in indexes[:coerced_seats(n_seats, len(indexes))]:
            seats[i] = coerce(seats[i], extra, reviews, explainable)
        members[pid] = {**member, "seats": seats, "gate_references_max": max(
            member["gate_references_max"], *(s["gate_references"] for s in seats))}
    return {**data, "members": members}


def rank_alone(data, order, extra, n_seats, reviews=REVIEWS_PER_PAPER, explainable=0.0,
               depth_edge=DEPTH_EDGE, deep_share=DEEP_SHARE) -> list[dict]:
    """For each member in `order`, their row of rank_corpus (pid, p_baseline, passes_gate) on
    the corpus with only them coerced. Their own seats never count in their baseline, so the
    baseline is that of `data` with their seats swapped for the coerced ones."""
    def states(seats):
        return state_counts(classify(s, depth_edge=depth_edge) for s in seats)
    counts = states(s for member in data["members"].values() for s in member["seats"])
    manip = manip_dist(MANIP_DIST, deep_share)
    rows = []
    for pid, indexes in order.items():
        member = plant({"members": {pid: data["members"][pid]}}, {pid: indexes}, extra,
                       n_seats, reviews, explainable)["members"][pid]
        seats = [classify(s, depth_edge=depth_edge) for s in member["seats"]]
        old, new = states(data["members"][pid]["seats"]), state_counts(seats)
        swapped = {cell: counts[cell] - old[cell] + new[cell] for cell in new}
        rows.append({"pid": pid, "p_baseline": score_member(seats, swapped, manip=manip)[0],
                     "passes_gate": passes_gate(member)})
    return rows


def fits_review_load(data, reviews=REVIEWS_PER_PAPER,
                     edges=SURPLUS_EDGES) -> dict[str, tuple[int, float]]:
    """surplus bin -> (seats, the share whose surplus the review_load papers that cite the
    member most can hold)."""
    fits = defaultdict(list)
    for member in data["members"].values():
        for seat in member["seats"]:
            fits[surplus_bin(seat["citations"] - seat["expected"], edges)].append(
                seat["fit_papers"] <= review_load(seat, reviews))
    return {state: (len(fits[state]), sum(fits[state]) / len(fits[state]))
            for state in STATES[1:] if fits[state]}


def remaining(rows, gated=True, threshold=REMAIN_THRESHOLD) -> set[str]:
    return {r["pid"] for r in rows
            if r["p_baseline"] < threshold and (r["passes_gate"] or not gated)}


def draw(rows_of, seats_of, n_members=PLANT_MEMBERS, seed=PLANT_SEED) -> dict:
    """pid -> a random order of their seats, for `n_members` members scored by every variant
    and left, gated or not, by none."""
    rng = random.Random(seed)
    flagged = set().union(*(remaining(rows, gated=False) for rows in rows_of.values()))
    pool = sorted(set.intersection(*({r["pid"] for r in rows} for rows in rows_of.values()))
                  - flagged)
    return {pid: rng.sample(range(len(seats_of[pid])), len(seats_of[pid]))
            for pid in rng.sample(pool, min(n_members, len(pool)))}


def run(data, variants=VARIANTS, extras=PLANT_EXTRA, seat_counts=PLANT_SEATS,
        n_members=PLANT_MEMBERS, seed=PLANT_SEED, reviews=REVIEWS_PER_PAPER,
        explainable_shares=PLANT_EXPLAINABLE, alone=PLANT_ALONE):
    """(the remaining members of every variant without planting, one result row per
    explainable share, extra, number of coerced seats and variant). `alone` plants one member
    at a time and leaves others_remaining empty."""
    default = {name: rank_corpus(data, **kwargs) for name, kwargs in variants.items()}
    order = draw(default, {pid: m["seats"] for pid, m in data["members"].items()}, n_members,
                 seed)
    loads = [review_load(data["members"][pid]["seats"][indexes[0]], reviews)
             for pid, indexes in order.items()]
    results = []
    for explainable in explainable_shares:
        for extra in extras:
            for n_seats in seat_counts:
                planted = None if alone else plant(data, order, extra, n_seats, reviews,
                                                   explainable)
                for name, kwargs in variants.items():
                    rows = (rank_alone(data, order, extra, n_seats, reviews, explainable,
                                       **kwargs)
                            if alone else rank_corpus(planted, **kwargs))
                    gated, ungated = remaining(rows), remaining(rows, gated=False)
                    results.append({
                        "variant": name, "explainable": explainable, "extra": extra,
                        "seats": n_seats, "members": len(order),
                        "remaining": len(gated & order.keys()),
                        "remaining_ungated": len(ungated & order.keys()),
                        "others_remaining": "" if alone else len(gated - order.keys()),
                        "median_planted": (round(statistics.median(loads) * extra
                                                 * (1 - explainable), 1) if loads else 0),
                    })
    return {name: remaining(rows) for name, rows in default.items()}, results


def print_results(default, results) -> None:
    for name, members in default.items():
        print(f"{name}: {len(members)} remaining without planting")
    print(f"\n{'variant':<9} {'explainable':>11} {'extra':>5} {'seats':>5} {'planted':>8} "
          f"{'remaining':>16} {'ungated':>16} {'others':>6}")
    for r in results:
        n = r["members"]
        print(f"{r['variant']:<9} {r['explainable']:>11g} {r['extra']:>5} {r['seats']:>5} "
              f"{r['median_planted']:>8g} "
              f"{r['remaining']:>5} ({r['remaining'] / n:>6.1%}) "
              f"{r['remaining_ungated']:>5} ({r['remaining_ungated'] / n:>6.1%}) "
              f"{r['others_remaining']:>6}")


def main():
    in_path = corpus_path_argument("CS3 planted attacks on the PC member citation BBN.")
    data = load_corpus(in_path)
    default, results = run(data)
    print(f"{PLANT_MEMBERS} members, seed {PLANT_SEED}, {REVIEWS_PER_PAPER} reviews per "
          f"paper; planted: the median planted citations that count in a coerced seat"
          + ("; planted one member at a time" if PLANT_ALONE else ""))
    print_results(default, results)
    loads = [review_load(seat) for member in data["members"].values() for seat in member["seats"]]
    print(f"\nreview load: median {statistics.median(loads):g}, "
          f"{sum(k == 1 for k in loads) / len(loads):.1%} of the seats 1")
    print("seats whose surplus fits in the review load (the papers that cite the member most):")
    for state, (n, share) in fits_review_load(data).items():
        print(f"  {state:<8} {n:>7} seats  {share:6.1%}")
    out_path = in_path.resolve().parent / "bbn_cs3_planted.csv"
    with open(out_path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(results)
    print(f"\nWrote {out_path}")


if __name__ == "__main__":
    main()
