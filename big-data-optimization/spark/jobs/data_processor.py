"""
Data Processor job for Spark.

Reads raw inputs, applies partitioning, converts to columnar format with compression
and writes optimized dataset for downstream analytics.
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, countDistinct

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("data-processor")


def _infer_format(path: str) -> str:
    lower = path.lower()
    if lower.endswith(".parquet"):
        return "parquet"
    if lower.endswith(".orc"):
        return "orc"
    if lower.endswith(".csv"):
        return "csv"
    if lower.endswith(".json"):
        return "json"
    return "parquet"


def _read_raw(spark: SparkSession, path: str) -> DataFrame:
    file_format = _infer_format(path)
    reader = spark.read
    if file_format == "csv":
        reader = reader.option("header", "true").option("inferSchema", "true")
    elif file_format == "json":
        reader = reader.option("inferSchema", "true")
    df = reader.format(file_format).load(path)
    logger.info("Loaded raw dataset %s with %d rows", path, df.count())
    return df


def _apply_partitioning(df: DataFrame, partitions: List[str]) -> DataFrame:
    valid_cols = [c for c in partitions if c in df.columns]
    if not valid_cols:
        logger.info("No valid partition columns found. Skipping repartition.")
        return df
    logger.info("Repartitioning dataset by columns: %s", ", ".join(valid_cols))
    return df.repartition(*[col(c) for c in valid_cols])


def _write_optimized(df: DataFrame, output_path: str, compression: str) -> Dict[str, object]:
    file_format = _infer_format(output_path)
    writer = (
        df.write.mode("overwrite")
        .format(file_format if file_format in {"parquet", "orc"} else "parquet")
        .option("compression", compression)
    )

    if file_format == "orc":
        writer.option("orc.compress", compression)

    writer.save(output_path)
    logger.info("Optimized dataset written to %s (format=%s, compression=%s)", output_path, file_format, compression)

    metrics = {
        "rows": df.count(),
        "columns": len(df.columns),
        "compression": compression,
        "format": "orc" if file_format == "orc" else "parquet",
    }
    return metrics


def _profile_columns(df: DataFrame) -> Dict[str, Dict[str, int]]:
    stats = {}
    for column in df.columns:
        stats[column] = {"distinct": df.select(countDistinct(col(column)).alias("count")).first()["count"]}
    return stats


def process_and_optimize(
    input_path: str,
    output_path: str,
    compression: str,
    partitions: Optional[List[str]] = None,
) -> Dict[str, object]:
    """
    1. Читає raw дані
    2. Застосовує партиціювання
    3. Конвертує в Parquet/ORC з compression
    4. Зберігає та повертає метрики оптимізації
    """
    spark = (
        SparkSession.builder.appName("DataOptimizer")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    try:
        df = _read_raw(spark, input_path)
        if partitions:
            df = _apply_partitioning(df, partitions)

        write_metrics = _write_optimized(df, output_path, compression)
        column_profile = _profile_columns(df.limit(1_000_000))

        result = {
            "input": input_path,
            "output": output_path,
            "metrics": write_metrics,
            "columns": column_profile,
        }

        artifacts_dir = Path("/opt/spark/jobs/output")
        artifacts_dir.mkdir(parents=True, exist_ok=True)
        (artifacts_dir / "data_processor_metrics.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        logger.info("Processing finished: %s", result)
        return result
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Process and optimize raw datasets.")
    parser.add_argument("--input", required=True, help="Path to raw dataset (CSV, JSON, Parquet, ORC).")
    parser.add_argument("--output", required=True, help="Destination path for optimized dataset.")
    parser.add_argument("--compression", default="snappy", help="Compression codec to use.")
    parser.add_argument(
        "--partitions",
        nargs="*",
        default=[],
        help="Columns to partition by.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    process_and_optimize(
        input_path=args.input,
        output_path=args.output,
        compression=args.compression,
        partitions=list(args.partitions or []),
    )

