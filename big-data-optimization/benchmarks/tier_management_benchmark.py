from __future__ import annotations

import json
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Dict, List

DEFAULT_TIERS = [
    {
        "name": "hot",
        "storage_cost_per_gb": 0.12,
        "access_latency_ms": 25,
        "migration_cost_per_gb": 0.02,
    },
    {
        "name": "warm",
        "storage_cost_per_gb": 0.045,
        "access_latency_ms": 80,
        "migration_cost_per_gb": 0.015,
    },
    {
        "name": "cold",
        "storage_cost_per_gb": 0.012,
        "access_latency_ms": 220,
        "migration_cost_per_gb": 0.03,
    },
]


@dataclass
class TierBenchmark:
    tier: str
    storage_cost_usd: float
    monthly_cost_usd: float
    expected_latency_ms: float
    migration_to_hot_usd: float
    migration_to_cold_usd: float

    def to_dict(self) -> Dict[str, object]:
        payload = asdict(self)
        return {k: round(v, 4) if isinstance(v, float) else v for k, v in payload.items()}


def _monthly_cost(cost_per_gb: float, size_gb: float) -> float:
    return cost_per_gb * size_gb


def _migration_cost(volume_gb: float, cost_per_gb: float) -> float:
    return volume_gb * cost_per_gb


def benchmark_tiers(
    data_size_gb: float,
    migration_volume_gb: float,
    tiers: List[Dict[str, float]] | None = None,
) -> List[TierBenchmark]:
    tiers = tiers or DEFAULT_TIERS
    results: List[TierBenchmark] = []

    for tier in tiers:
        monthly_cost = _monthly_cost(tier["storage_cost_per_gb"], data_size_gb)
        migration_to_hot = _migration_cost(migration_volume_gb, tier["migration_cost_per_gb"])
        migration_to_cold = _migration_cost(migration_volume_gb, tiers[-1]["migration_cost_per_gb"])

        results.append(
            TierBenchmark(
                tier=tier["name"],
                storage_cost_usd=monthly_cost,
                monthly_cost_usd=monthly_cost * 12,
                expected_latency_ms=tier["access_latency_ms"],
                migration_to_hot_usd=migration_to_hot if tier["name"] != "hot" else 0.0,
                migration_to_cold_usd=migration_to_cold if tier["name"] != "cold" else 0.0,
            )
        )

    return results


def recommend_tier(results: List[TierBenchmark], access_per_day: float) -> str:
    if access_per_day > 10:
        return "hot"
    if 1 <= access_per_day <= 10:
        return "warm"
    return "cold"


def run(
    data_size_gb: float,
    access_per_day: float,
    migration_volume_gb: float,
    output_dir: str,
) -> Dict[str, object]:
    benchmarks = benchmark_tiers(data_size_gb, migration_volume_gb)
    recommendation = recommend_tier(benchmarks, access_per_day)

    payload = {
        "input": {
            "data_size_gb": data_size_gb,
            "access_per_day": access_per_day,
            "migration_volume_gb": migration_volume_gb,
        },
        "results": [record.to_dict() for record in benchmarks],
        "recommended_tier": recommendation,
    }

    path = Path(output_dir)
    path.mkdir(parents=True, exist_ok=True)
    (path / "tier_management_results.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")

    return payload



