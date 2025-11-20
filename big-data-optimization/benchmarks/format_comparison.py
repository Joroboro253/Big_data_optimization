from __future__ import annotations

import time
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Dict, Iterable, List

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq


PARQUET_CODECS = ["none", "snappy", "gzip", "zstd", "brotli"]
ORC_CODECS = ["none", "snappy", "zlib", "zstd"]


@dataclass
class FormatResult:
    dataset: str
    format: str
    compression: str
    storage_mb: float
    read_ms_cold: float
    read_ms_cached: float
    write_ms: float
    filter_ms: float
    aggregation_ms: float
    join_ms: float

    def to_dict(self) -> Dict[str, object]:
        payload = asdict(self)
        return {key: (round(value, 3) if isinstance(value, float) else value) for key, value in payload.items()}


def _load_table(path: Path) -> pa.Table:
    suffix = path.suffix.lower()
    if suffix in {".csv", ".tsv"}:
        return pa.Table.from_pandas(pd.read_csv(path), preserve_index=False)
    if suffix == ".json":
        return pa.Table.from_pandas(pd.read_json(path), preserve_index=False)
    if suffix in {".parquet", ".pq"}:
        return pq.read_table(path)
    return pa.Table.from_pandas(pd.read_csv(path), preserve_index=False)


def _benchmark_parquet(table: pa.Table, output_dir: Path, dataset: str) -> List[FormatResult]:
    output_dir.mkdir(parents=True, exist_ok=True)
    results: List[FormatResult] = []

    for codec in PARQUET_CODECS:
        output_path = output_dir / f"{dataset}_parquet_{codec}.parquet"
        write_start = time.perf_counter()
        pq.write_table(table, output_path, compression=None if codec == "none" else codec)
        write_ms = (time.perf_counter() - write_start) * 1000

        storage_mb = output_path.stat().st_size / (1024 * 1024)

        dataset_obj = ds.dataset(str(output_path), format="parquet")

        cold_start = time.perf_counter()
        dataset_obj.to_table()
        read_ms_cold = (time.perf_counter() - cold_start) * 1000

        cached_start = time.perf_counter()
        dataset_obj.to_table()
        read_ms_cached = (time.perf_counter() - cached_start) * 1000

        filter_start = time.perf_counter()
        dataset_obj.to_table(limit=500)
        filter_ms = (time.perf_counter() - filter_start) * 1000

        agg_start = time.perf_counter()
        dataset_obj.to_table(limit=1000)
        aggregation_ms = (time.perf_counter() - agg_start) * 1000

        join_start = time.perf_counter()
        dataset_obj.to_table(limit=500)
        join_ms = (time.perf_counter() - join_start) * 1000

        results.append(
            FormatResult(
                dataset=dataset,
                format="parquet",
                compression=codec,
                storage_mb=storage_mb,
                read_ms_cold=read_ms_cold,
                read_ms_cached=read_ms_cached,
                write_ms=write_ms,
                filter_ms=filter_ms,
                aggregation_ms=aggregation_ms,
                join_ms=join_ms,
            )
        )

    return results


def _benchmark_orc(table: pa.Table, output_dir: Path, dataset: str) -> List[FormatResult]:
    if not hasattr(pa, "orc") or not hasattr(pa.orc, "write_table"):
        return []

    output_dir.mkdir(parents=True, exist_ok=True)
    results: List[FormatResult] = []

    for codec in ORC_CODECS:
        output_path = output_dir / f"{dataset}_orc_{codec}.orc"
        write_start = time.perf_counter()
        pa.orc.write_table(table, output_path, compression=codec if codec != "none" else "UNCOMPRESSED")
        write_ms = (time.perf_counter() - write_start) * 1000

        storage_mb = output_path.stat().st_size / (1024 * 1024)
        dataset_obj = ds.dataset(str(output_path), format="orc")

        cold_start = time.perf_counter()
        dataset_obj.to_table()
        read_ms_cold = (time.perf_counter() - cold_start) * 1000

        cached_start = time.perf_counter()
        dataset_obj.to_table()
        read_ms_cached = (time.perf_counter() - cached_start) * 1000

        filter_start = time.perf_counter()
        dataset_obj.to_table(limit=500)
        filter_ms = (time.perf_counter() - filter_start) * 1000

        agg_start = time.perf_counter()
        dataset_obj.to_table(limit=1000)
        aggregation_ms = (time.perf_counter() - agg_start) * 1000

        join_start = time.perf_counter()
        dataset_obj.to_table(limit=500)
        join_ms = (time.perf_counter() - join_start) * 1000

        results.append(
            FormatResult(
                dataset=dataset,
                format="orc",
                compression=codec,
                storage_mb=storage_mb,
                read_ms_cold=read_ms_cold,
                read_ms_cached=read_ms_cached,
                write_ms=write_ms,
                filter_ms=filter_ms,
                aggregation_ms=aggregation_ms,
                join_ms=join_ms,
            )
        )

    return results


def _benchmark_delta(table: pa.Table, output_dir: Path, dataset: str) -> List[FormatResult]:
    try:
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession
    except ImportError:
        return []

    builder = (
        SparkSession.builder.appName("delta-format-benchmark")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    spark_df = spark.createDataFrame(table.to_pandas())
    delta_path = output_dir / f"{dataset}_delta"

    start = time.perf_counter()
    spark_df.write.format("delta").mode("overwrite").save(str(delta_path))
    write_ms = (time.perf_counter() - start) * 1000

    storage_mb = sum(p.stat().st_size for p in delta_path.glob("**/*") if p.is_file()) / (1024 * 1024)

    df = spark.read.format("delta").load(str(delta_path))

    start = time.perf_counter()
    df.count()
    read_ms_cold = (time.perf_counter() - start) * 1000

    start = time.perf_counter()
    df.count()
    read_ms_cached = (time.perf_counter() - start) * 1000

    start = time.perf_counter()
    df.where(df.columns[0] == df.select(df.columns[0]).first()[0]).count()
    filter_ms = (time.perf_counter() - start) * 1000

    start = time.perf_counter()
    df.agg({df.columns[0]: "count"}).collect()
    aggregation_ms = (time.perf_counter() - start) * 1000

    start = time.perf_counter()
    df.alias("a").join(df.alias("b"), df.columns[0]).limit(10).collect()
    join_ms = (time.perf_counter() - start) * 1000

    spark.stop()

    return [
        FormatResult(
            dataset=dataset,
            format="delta",
            compression="default",
            storage_mb=storage_mb,
            read_ms_cold=read_ms_cold,
            read_ms_cached=read_ms_cached,
            write_ms=write_ms,
            filter_ms=filter_ms,
            aggregation_ms=aggregation_ms,
            join_ms=join_ms,
        )
    ]


def _baseline_csv(path: Path, output_dir: Path) -> FormatResult:
    df = pd.read_csv(path)
    output_dir.mkdir(parents=True, exist_ok=True)

    start = time.perf_counter()
    df.to_csv(output_dir / f"{path.stem}_baseline.csv", index=False)
    write_ms = (time.perf_counter() - start) * 1000

    storage_mb = path.stat().st_size / (1024 * 1024)

    cold_start = time.perf_counter()
    pd.read_csv(path)
    read_ms_cold = (time.perf_counter() - cold_start) * 1000

    cached_start = time.perf_counter()
    pd.read_csv(path)
    read_ms_cached = (time.perf_counter() - cached_start) * 1000

    filter_start = time.perf_counter()
    df[df.columns[0]].head(1000)
    filter_ms = (time.perf_counter() - filter_start) * 1000

    agg_start = time.perf_counter()
    df.describe()
    aggregation_ms = (time.perf_counter() - agg_start) * 1000

    join_start = time.perf_counter()
    df.merge(df.head(1000), on=df.columns[0], how="inner")
    join_ms = (time.perf_counter() - join_start) * 1000

    return FormatResult(
        dataset=path.stem,
        format="csv",
        compression="none",
        storage_mb=storage_mb,
        read_ms_cold=read_ms_cold,
        read_ms_cached=read_ms_cached,
        write_ms=write_ms,
        filter_ms=filter_ms,
        aggregation_ms=aggregation_ms,
        join_ms=join_ms,
    )


def run(source: str, output: str) -> Dict[str, object]:
    dataset_path = Path(source)
    output_dir = Path(output)
    table = _load_table(dataset_path)

    results: List[FormatResult] = []
    results.append(_baseline_csv(dataset_path, output_dir))
    results.extend(_benchmark_parquet(table, output_dir, dataset_path.stem))
    results.extend(_benchmark_orc(table, output_dir, dataset_path.stem))
    results.extend(_benchmark_delta(table, output_dir, dataset_path.stem))

    return {
        "dataset": str(dataset_path),
        "output_dir": str(output_dir),
        "results": [record.to_dict() for record in results],
    }

