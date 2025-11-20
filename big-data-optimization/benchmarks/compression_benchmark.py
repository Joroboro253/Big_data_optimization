from __future__ import annotations

import os
import time
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import Column, DateTime, Float, Integer, MetaData, String, Table, create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.sql import func


ALGORITHMS = ["snappy", "gzip", "lz4", "zstd", "brotli"]


@dataclass
class BenchmarkRecord:
    dataset: str
    dataset_path: str
    algorithm: str
    compression_ratio: float
    compression_time_ms: float
    decompression_time_ms: float
    compressed_size_mb: float
    uncompressed_size_mb: float

    def to_dict(self) -> Dict[str, object]:
        payload = asdict(self)
        payload["compression_ratio"] = round(self.compression_ratio, 4)
        payload["compression_time_ms"] = round(self.compression_time_ms, 2)
        payload["decompression_time_ms"] = round(self.decompression_time_ms, 2)
        payload["compressed_size_mb"] = round(self.compressed_size_mb, 3)
        payload["uncompressed_size_mb"] = round(self.uncompressed_size_mb, 3)
        return payload


def _detect_format(path: Path) -> str:
    suffix = path.suffix.lower()
    if suffix in {".parquet", ".pq"}:
        return "parquet"
    if suffix == ".orc":
        return "orc"
    if suffix == ".json":
        return "json"
    if suffix in {".csv", ".tsv"}:
        return "csv"
    return "parquet"


def _load_dataset(path: Path) -> pa.Table:
    fmt = _detect_format(path)
    if fmt == "parquet":
        return pq.read_table(path)
    if fmt == "json":
        df = pd.read_json(path)
    else:
        df = pd.read_csv(path)
    return pa.Table.from_pandas(df, preserve_index=False)


def _write_with_compression(table: pa.Table, output_dir: Path, name: str, algorithm: str) -> Tuple[Path, float]:
    output_path = output_dir / f"{name}_{algorithm}.parquet"
    start = time.perf_counter()
    pq.write_table(table, output_path, compression=algorithm)
    compression_time_ms = (time.perf_counter() - start) * 1000
    compressed_size_mb = output_path.stat().st_size / (1024 * 1024)
    return output_path, compression_time_ms, compressed_size_mb


def _read_for_benchmark(path: Path) -> float:
    start = time.perf_counter()
    pq.read_table(path)
    return (time.perf_counter() - start) * 1000


def _ensure_table(engine: Engine) -> Table:
    metadata = MetaData()
    table = Table(
        "compression_benchmarks",
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("dataset", String(255), nullable=False),
        Column("dataset_path", String(1024), nullable=False),
        Column("algorithm", String(50), nullable=False),
        Column("compression_ratio", Float, nullable=False),
        Column("compression_time_ms", Float, nullable=False),
        Column("decompression_time_ms", Float, nullable=False),
        Column("compressed_size_mb", Float, nullable=False),
        Column("uncompressed_size_mb", Float, nullable=False),
        Column("created_at", DateTime(timezone=True), server_default=func.now()),
        sqlite_autoincrement=True,
    )
    metadata.create_all(engine)
    return table


def _get_engine() -> Engine:
    user = os.getenv("POSTGRES_USER", "optimizer")
    password = os.getenv("POSTGRES_PASSWORD", "optimizer")
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    database = os.getenv("POSTGRES_DB", "optimizer")
    url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"
    return create_engine(url, future=True)


def benchmark_dataset(dataset_path: Path, output_dir: Path, algorithms: Iterable[str]) -> List[BenchmarkRecord]:
    dataset_name = dataset_path.stem
    table = _load_dataset(dataset_path)
    uncompressed_size_mb = table.nbytes / (1024 * 1024)

    output_dir.mkdir(parents=True, exist_ok=True)
    results: List[BenchmarkRecord] = []

    for algorithm in algorithms:
        compressed_path, compression_time_ms, compressed_size_mb = _write_with_compression(
            table, output_dir, dataset_name, algorithm
        )
        decompression_time_ms = _read_for_benchmark(compressed_path)
        compression_ratio = compressed_size_mb / max(uncompressed_size_mb, 1e-6)

        results.append(
            BenchmarkRecord(
                dataset=dataset_name,
                dataset_path=str(dataset_path),
                algorithm=algorithm,
                compression_ratio=compression_ratio,
                compression_time_ms=compression_time_ms,
                decompression_time_ms=decompression_time_ms,
                compressed_size_mb=compressed_size_mb,
                uncompressed_size_mb=uncompressed_size_mb,
            )
        )

    return results


def persist_results(engine: Engine, table: Table, records: List[BenchmarkRecord]) -> None:
    payload = [record.to_dict() for record in records]
    try:
        with engine.begin() as connection:
            connection.execute(table.insert(), payload)
    except SQLAlchemyError as exc:
        raise RuntimeError(f"Failed to persist benchmarks: {exc}") from exc


def run(datasets: List[str], output_dir: str) -> Dict[str, object]:
    output_dir_path = Path(output_dir)
    output_dir_path.mkdir(parents=True, exist_ok=True)

    engine = _get_engine()
    table = _ensure_table(engine)

    summary = {}
    all_records: List[BenchmarkRecord] = []

    for dataset in datasets:
        path = Path(dataset)
        records = benchmark_dataset(path, output_dir_path, ALGORITHMS)
        persist_results(engine, table, records)
        summary[path.stem] = [record.to_dict() for record in records]
        all_records.extend(records)

    best_algorithms = {
        record.dataset: min(
            (r for r in all_records if r.dataset == record.dataset),
            key=lambda r: r.compression_ratio,
        ).algorithm
        for record in all_records
    }

    return {
        "datasets": summary,
        "best_algorithms": best_algorithms,
        "output_dir": str(output_dir_path),
    }

