from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Dict, Iterable, Optional

logger = logging.getLogger(__name__)


@dataclass
class DataCharacteristics:
    data_type: str
    file_size_mb: float
    read_ratio: float
    write_ratio: float
    cardinality: Optional[int] = None
    notes: Optional[str] = None

    def as_dict(self) -> Dict[str, object]:
        payload = asdict(self)
        return payload


@dataclass
class BenchmarkResult:
    algorithm: str
    compression_ratio: float
    read_speed: float
    write_speed: float
    cpu_cost: float
    notes: Optional[str] = None

    def as_dict(self) -> Dict[str, object]:
        payload = asdict(self)
        payload["compression_ratio"] = round(self.compression_ratio, 3)
        payload["read_speed"] = round(self.read_speed, 3)
        payload["write_speed"] = round(self.write_speed, 3)
        payload["cpu_cost"] = round(self.cpu_cost, 3)
        return payload


class CompressionOptimizer:
    """
    Вибирає оптимальний алгоритм стиснення на основі характеристик даних.
    """

    ALGORITHMS = ["snappy", "gzip", "lz4", "zstd", "brotli"]

    def __init__(self) -> None:
        self.algorithm_profiles = {
            "snappy": {"compression_ratio": 0.65, "read_speed": 0.95, "write_speed": 0.92, "cpu_cost": 0.35},
            "gzip": {"compression_ratio": 0.4, "read_speed": 0.7, "write_speed": 0.55, "cpu_cost": 0.6},
            "lz4": {"compression_ratio": 0.55, "read_speed": 0.98, "write_speed": 0.9, "cpu_cost": 0.3},
            "zstd": {"compression_ratio": 0.35, "read_speed": 0.85, "write_speed": 0.75, "cpu_cost": 0.5},
            "brotli": {"compression_ratio": 0.3, "read_speed": 0.65, "write_speed": 0.45, "cpu_cost": 0.7},
        }

    def analyze_data_characteristics(self, data_sample) -> DataCharacteristics:
        """
        Агрегує високорівневі характеристики даних (тип, розмір, частка читань/записів).
        """
        if data_sample is None:
            logger.debug("No sample provided, falling back to default characteristics.")
            return DataCharacteristics(
                data_type="mixed",
                file_size_mb=512,
                read_ratio=0.7,
                write_ratio=0.3,
                notes="Defaults used due to missing sample.",
            )

        # pandas.DataFrame
        if hasattr(data_sample, "select_dtypes"):
            df = data_sample
            numeric_cols = df.select_dtypes(include=["number"]).columns
            text_cols = df.select_dtypes(include=["object", "string"]).columns
            total_cols = len(df.columns) or 1
            numeric_ratio = len(numeric_cols) / total_cols
            text_ratio = len(text_cols) / total_cols
            data_type = "numerical" if numeric_ratio > 0.7 else "text" if text_ratio > 0.7 else "mixed"
            file_size_mb = float(df.memory_usage(deep=True).sum() / (1024 * 1024))
            cardinality = int(df.nunique().mean()) if not df.empty else None
            notes = "Derived from pandas DataFrame."
        elif isinstance(data_sample, dict):
            data_type = data_sample.get("data_type", "mixed")
            file_size_mb = float(data_sample.get("file_size_mb", 512))
            cardinality = data_sample.get("cardinality")
            notes = data_sample.get("notes")
        else:
            data_type = "mixed"
            file_size_mb = 512.0
            cardinality = None
            notes = "Unknown sample type, fallback used."

        read_ops = float(data_sample.get("read_ops", 70) if isinstance(data_sample, dict) else 70)
        write_ops = float(data_sample.get("write_ops", 30) if isinstance(data_sample, dict) else 30)
        total_ops = max(read_ops + write_ops, 1.0)
        read_ratio = read_ops / total_ops
        write_ratio = write_ops / total_ops

        characteristics = DataCharacteristics(
            data_type=data_type,
            file_size_mb=file_size_mb,
            read_ratio=round(read_ratio, 3),
            write_ratio=round(write_ratio, 3),
            cardinality=cardinality,
            notes=notes,
        )
        logger.debug("Data characteristics: %s", characteristics.as_dict())
        return characteristics

    def _adjust_profile(self, base: Dict[str, float], characteristics: DataCharacteristics, algorithm: str) -> Dict[str, float]:
        profile = dict(base)

        if characteristics.data_type == "text" and algorithm in {"zstd", "brotli"}:
            profile["compression_ratio"] *= 0.85  # better compression
            profile["cpu_cost"] += 0.05
        elif characteristics.data_type == "numerical" and algorithm in {"snappy", "lz4"}:
            profile["read_speed"] += 0.03
            profile["write_speed"] += 0.02

        if characteristics.file_size_mb > 2048:
            profile["compression_ratio"] *= 0.95
            profile["cpu_cost"] += 0.05

        if characteristics.read_ratio > 0.7:
            profile["read_speed"] += 0.05 if algorithm in {"snappy", "lz4"} else -0.03
        if characteristics.write_ratio > 0.5:
            profile["write_speed"] += 0.04 if algorithm in {"snappy", "lz4"} else -0.04

        return profile

    def benchmark_algorithms(self, data_sample) -> Dict[str, BenchmarkResult]:
        characteristics = self.analyze_data_characteristics(data_sample)
        benchmarks: Dict[str, BenchmarkResult] = {}

        for algo in self.ALGORITHMS:
            base_profile = self.algorithm_profiles[algo]
            adjusted = self._adjust_profile(base_profile, characteristics, algo)
            benchmarks[algo] = BenchmarkResult(
                algorithm=algo,
                compression_ratio=max(0.1, adjusted["compression_ratio"]),
                read_speed=max(0.1, adjusted["read_speed"]),
                write_speed=max(0.1, adjusted["write_speed"]),
                cpu_cost=max(0.1, adjusted["cpu_cost"]),
                notes=f"Adjusted for {characteristics.data_type} data.",
            )

        logger.debug("Benchmark results: %s", {k: v.as_dict() for k, v in benchmarks.items()})
        return benchmarks

    def select_optimal_algorithm(self, characteristics: DataCharacteristics, benchmarks: Dict[str, BenchmarkResult]) -> str:
        """
        Розраховує зважений score для кожного алгоритму з урахуванням компромісів.
        """
        best_algo = None
        best_score = float("-inf")

        storage_weight = 0.4 if characteristics.file_size_mb > 1024 else 0.3
        throughput_weight = 0.5
        cpu_weight = 0.2

        for algo, result in benchmarks.items():
            compression_gain = (1 - result.compression_ratio) * storage_weight
            throughput_gain = (
                characteristics.read_ratio * result.read_speed
                + characteristics.write_ratio * result.write_speed
            ) * throughput_weight
            cpu_penalty = result.cpu_cost * cpu_weight
            score = compression_gain + throughput_gain - cpu_penalty

            logger.debug(
                "Score for %s: compression_gain=%.3f throughput_gain=%.3f cpu_penalty=%.3f => %.3f",
                algo,
                compression_gain,
                throughput_gain,
                cpu_penalty,
                score,
            )

            if score > best_score:
                best_score = score
                best_algo = algo

        assert best_algo is not None
        logger.info("Optimal compression algorithm selected: %s (score=%.3f)", best_algo, best_score)
        return best_algo

    def optimize(self, dataset_id: str, data_sample=None) -> Dict[str, object]:
        """
        Комплексний процес: аналізує характеристики, бенчмаркує алгоритми та повертає найкращий.
        """
        characteristics = self.analyze_data_characteristics(data_sample)
        benchmarks = self.benchmark_algorithms(data_sample)
        best_algorithm = self.select_optimal_algorithm(characteristics, benchmarks)

        safe_dataset_id = dataset_id.replace("/", "_").replace(":", "_")
        result_payload = {
            "dataset": dataset_id,
            "characteristics": characteristics.as_dict(),
            "best_algorithm": best_algorithm,
            "benchmarks": [result.as_dict() for result in benchmarks.values()],
            "rationale": (
                f"Selected {best_algorithm} based on {characteristics.data_type} data, "
                f"{characteristics.read_ratio:.0%} read / {characteristics.write_ratio:.0%} write ratio."
            ),
        }

        artifact_dir = Path(os.environ.get("ARTIFACT_DIR", "/app/output"))
        artifact_dir.mkdir(parents=True, exist_ok=True)
        artifact_path = artifact_dir / f"compression_{safe_dataset_id}.json"
        artifact_path.write_text(json.dumps(result_payload, indent=2), encoding="utf-8")

        return result_payload

