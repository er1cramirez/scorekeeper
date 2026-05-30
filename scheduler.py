"""
scheduler.py — Qualification match generator.

Algorithm:
  - Each team must play at least `min_matches` games.
  - Total matches = ceil(N * min_matches / 4).
  - Teams are sampled with probability inversely proportional to how
    many times they've already been scheduled (fewer appearances = higher weight).
  - For each candidate set of 4 teams, all three 2v2 splits are evaluated;
    the one that minimizes repeated partnerships and red/blue imbalance is chosen.
  - If any team still falls below the minimum after the main loop, extra matches
    are appended until the constraint is satisfied.

Substitute rule:
  - If a team already has >= min_matches appearances when it gets assigned to a match,
    it is marked as a "substitute" for that match.
  - Substitute results do NOT count toward ranking points, wins, losses, or ties.
  - This is returned as a parallel list of sets: substitutes[i] = set of substitute
    team IDs in matches[i].
"""

import math
import random
from itertools import combinations


def generate_schedule(
    team_ids: list[int],
    min_matches: int = 5,
    seed: int | None = None,
) -> tuple[list[tuple[int, int, int, int]], list[set[int]], int]:
    """
    Generate qualification matches.

    Args:
        team_ids:    List of team primary-key IDs.
        min_matches: Minimum times each team must appear.
        seed:        Optional random seed (for reproducibility).

    Returns:
        (matches, substitutes, seed_used)
        matches      — list of (red1_id, red2_id, blue1_id, blue2_id) tuples.
        substitutes  — parallel list; substitutes[i] is the set of team IDs that
                       are playing as substitutes in matches[i] (already at min).
    """
    if len(team_ids) < 4:
        raise ValueError("Need at least 4 teams to generate a schedule.")

    if seed is None:
        seed = random.randint(0, 2 ** 31 - 1)
    rng = random.Random(seed)

    teams = list(team_ids)
    n = len(teams)
    total_matches = math.ceil(n * min_matches / 4)

    # Counters
    appearances  = {t: 0 for t in teams}
    red_count    = {t: 0 for t in teams}
    partner_hits = {}        # (min_id, max_id) -> times played together

    def pk(a, b):
        return (min(a, b), max(a, b))

    matches:     list[tuple[int, int, int, int]] = []
    substitutes: list[set[int]] = []

    def _record(r1, r2, b1, b2):
        """Append match, compute substitutes, update counters."""
        # Any team already at or above minimum is a substitute in this match
        subs = {t for t in (r1, r2, b1, b2) if appearances[t] >= min_matches}
        matches.append((r1, r2, b1, b2))
        substitutes.append(subs)
        for t in (r1, r2, b1, b2):
            appearances[t] += 1
        red_count[r1] += 1
        red_count[r2] += 1
        partner_hits[pk(r1, r2)] = partner_hits.get(pk(r1, r2), 0) + 1
        partner_hits[pk(b1, b2)] = partner_hits.get(pk(b1, b2), 0) + 1

    for _ in range(total_matches):
        best_match: tuple[int, int, int, int] | None = None
        best_penalty = float("inf")

        for _attempt in range(150):
            # Sample 4 distinct teams biased toward fewer appearances
            weights = [1.0 / (appearances[t] + 1) for t in teams]
            chosen = rng.choices(teams, weights=weights, k=min(12, n))
            # Deduplicate while preserving order
            seen = set()
            unique = []
            for t in chosen:
                if t not in seen:
                    seen.add(t)
                    unique.append(t)
                if len(unique) == 4:
                    break
            if len(unique) < 4:
                continue

            # Evaluate all three 2+2 splits
            for (i0, i1) in combinations(range(4), 2):
                i2, i3 = [i for i in range(4) if i not in (i0, i1)]
                r1, r2 = unique[i0], unique[i1]
                b1, b2 = unique[i2], unique[i3]

                # Penalty: how often these pairs have been partners before
                partner_penalty = (partner_hits.get(pk(r1, r2), 0) +
                                   partner_hits.get(pk(b1, b2), 0))

                # Penalty: red/blue imbalance per team
                imbalance = (abs(red_count[r1] - appearances[r1] // 2) +
                             abs(red_count[r2] - appearances[r2] // 2))

                total_penalty = partner_penalty * 8 + imbalance

                if total_penalty < best_penalty:
                    best_penalty = total_penalty
                    best_match = (r1, r2, b1, b2)

        if best_match:
            _record(*best_match)

    # ── Guarantee minimum appearances ───────────────────────��────
    for team in teams:
        while appearances[team] < min_matches:
            others = [t for t in teams if t != team]
            rng.shuffle(others)
            # `team` is the primary participant; the 3 fillers may be substitutes
            _record(team, others[0], others[1], others[2])

    return matches, substitutes, seed


def schedule_stats(matches: list[tuple], team_ids: list[int]) -> dict:
    """Return diagnostic statistics for a generated schedule."""
    appearances  = {t: 0 for t in team_ids}
    red_count    = {t: 0 for t in team_ids}
    partner_hits: dict = {}

    def pk(a, b):
        return (min(a, b), max(a, b))

    for r1, r2, b1, b2 in matches:
        for t in (r1, r2, b1, b2):
            if t in appearances:
                appearances[t] += 1
        for t in (r1, r2):
            if t in red_count:
                red_count[t] += 1
        for pair in [pk(r1, r2), pk(b1, b2)]:
            partner_hits[pair] = partner_hits.get(pair, 0) + 1

    max_partner_repeats = max(partner_hits.values(), default=0)
    min_app = min(appearances.values(), default=0)
    max_app = max(appearances.values(), default=0)

    return {
        "total_matches": len(matches),
        "min_appearances": min_app,
        "max_appearances": max_app,
        "max_partner_repeats": max_partner_repeats,
        "appearances_per_team": appearances,
    }
