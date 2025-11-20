"""
Explore partitioning strategies based on access metadata and recommend
layouts for different temperature tiers.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col


@dataclass
class PartitionStrategy:
    columns: List[str]
    target_tier: str

    def to_dict(self) -> Dict[str, object]:
        return {"columns": self.columns, "tier": self.target_tier}


DEFAULT_STRATEGIES = [
    PartitionStrategy(columns=["event_date"], target_tier="hot"),
    PartitionStrategy(columns=["event_date", "country"], target_tier="warm"),
    PartitionStrategy(columns=["event_month"], target_tier="cold"),
]


def build_spark(app_name: str = "partitioning-optimizer") -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def apply_strategy(df: DataFrame, strategy: PartitionStrategy, output_root: str) -> str:
    partition_cols = [c for c in strategy.columns if c in df.columns]
    output_path = f"{output_root}/{strategy.target_tier}"
    writer = df.write.mode("overwrite")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.parquet(output_path)
    return output_path


def run(source_path: str, output_root: str, strategies: List[PartitionStrategy] = DEFAULT_STRATEGIES) -> dict:
    spark = build_spark()
    df = spark.read.parquet(source_path)
    outputs = []
    for strategy in strategies:
        path = apply_strategy(df, strategy, output_root)
        outputs.append({"strategy": strategy.to_dict(), "output_path": path})

    summary = {"source": source_path, "outputs": outputs}
    Path("/opt/spark/jobs/output").mkdir(parents=True, exist_ok=True)
    Path("/opt/spark/jobs/output/partitioning_results.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )
    spark.stop()
    return summary

