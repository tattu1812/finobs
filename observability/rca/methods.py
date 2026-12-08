"""Rank measured lineage nodes. Equal scores share a competition rank."""
from collections import defaultdict
from math import isfinite

from observability.detectors.cross_source import base_asset
from observability.rca import baro, rcd
from observability.rca.heuristic import rank_candidates


def ranking(scores):
    rows = sorted(scores.items(), key=lambda item: -item[1][0])
    ranked = []
    for index, (node, (score, evidence)) in enumerate(rows):
        rank = ranked[-1]["rank"] if index and rows[index-1][1][0] == score else index + 1
        ranked.append(dict(candidate_node=node, score=score, evidence=evidence, rank=rank))
    return ranked


def hit_at(ranked, truth, k):
    for row in ranked:
        if row["candidate_node"] == truth:
            rank = row["rank"]
            tied = sum(other["rank"] == rank for other in ranked)
            return max(0.0, min(1.0, (k-rank+1)/tied))
    return 0.0


def diagnose(observations, pivot, edges, anomalies):
    neighbors = defaultdict(set)
    parents = defaultdict(set)
    for src, dst in edges:
        neighbors[src].add(dst)
        neighbors[dst].add(src)
        parents[dst].add(src)
    for peers in parents.values():
        for node in peers:
            neighbors[node].update(peers - {node})
    series = defaultdict(dict)
    for o in observations:
        value = o.get("value")
        if isinstance(value, (float, int)) and isfinite(value) and o["asset"] in neighbors:
            series[o["asset"], o["metric"], base_asset(o.get("symbol", ""))][o["ts"]] = value
    scores = {"baro": {}, "rcd": {}}
    for (node, metric, symbol), points in series.items():
        peers = [series[n, metric, symbol] for n in neighbors[node] if (n, metric, symbol) in series]
        for method, value in (("baro", baro.score(points, pivot)), ("rcd", rcd.score(points, pivot, peers))):
            if value is None:
                continue
            if node not in scores[method] or value > scores[method][node][0]:
                scores[method][node] = (round(value, 9), [f"{metric} {symbol}, split={pivot}, n={len(points)}"])
    ranks = {name: ranking(items) for name, items in scores.items()}
    heuristic = rank_candidates(edges, anomalies, k=len(anomalies), shared_ranks=True)
    fusion = defaultdict(list)
    for method, ranked in {**ranks, "heuristic": heuristic}.items():
        for row in ranked:
            fusion[row["candidate_node"]].append((method, row["rank"]))
    ranks["hybrid"] = ranking({node: (round(sum(1/(60+r) for _, r in items), 12),
                                    [f"{method} rank={r}" for method, r in items])
                               for node, items in fusion.items()})
    return ranks

