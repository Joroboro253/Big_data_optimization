"""
Evaluate compression strategies on representative datasets and persist metrics
for downstream visualization.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum

COMPRESSION_CODECS: List[str] = ["none", "snappy", "gzip", "zstd", "lz4"]


@dataclass
class CompressionResult:
    codec: str
    output_path: str
    rows: int
    size_mb: float

    def to_dict(self) -> dict:
        return {
            "codec": self.codec,
            "output_path": self.output_path,
            "rows": self.rows,
            "size_mb": self.size_mb,
        }


def build_spark(app_name: str = "compression-optimizer") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def collect_file_size(spark: SparkSession, path: str) -> float:
    status = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jsc.hadoopConfiguration()
    ).listStatus(spark._jvm.org.apache.hadoop.fs.Path(path))
    size = 0
    for file_status in status:
        if file_status.isFile():
            size += file_status.getLen()
    return round(size / (1024 * 1024), 3)


def run_benchmark(df: DataFrame, base_output: str, codecs: Iterable[str]) -> Iterable[CompressionResult]:
    spark = df.sparkSession
    for codec in codecs:
        output_path = f"{base_output}/{codec}"
        df.write.mode("overwrite").option("compression", codec).parquet(output_path)
        yield CompressionResult(
            codec=codec,
            output_path=output_path,
            rows=df.agg(count("*")).first()[0],
            size_mb=collect_file_size(spark, output_path),
        )


def select_best(results: Iterable[CompressionResult]) -> CompressionResult:
    return min(results, key=lambda r: r.size_mb)


def run(source_path: str, output_root: str) -> dict:
    spark = build_spark()
    df = spark.read.parquet(source_path)
    results = list(run_benchmark(df, output_root, COMPRESSION_CODECS))
    best = select_best(results)

    metrics = {
        "best_codec": best.codec,
        "results": [r.to_dict() for r in results],
        "total_rows": df.agg(spark_sum(col("*"))).first()[0] if df.columns else df.count(),
    }

    Path("/opt/spark/jobs/output").mkdir(parents=True, exist_ok=True)
    Path("/opt/spark/jobs/output/compression_results.json").write_text(
        json.dumps(metrics, indent=2), encoding="utf-8"
    )

    spark.stop()
    return metrics

