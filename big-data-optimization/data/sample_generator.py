from __future__ import annotations

import argparse
import math
import random
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, Iterable, List

import numpy as np
import pandas as pd
from faker import Faker

faker = Faker()

DEFAULT_OUTPUT_DIR = Path("datasets")

E_COMMERCE_COLUMNS = [
    "transaction_id",
    "timestamp",
    "user_id",
    "product_id",
    "amount",
    "category",
    "event_type",
    "quantity",
    "device",
    "region",
    "is_anomaly",
]

IOT_COLUMNS = [
    "record_id",
    "device_id",
    "timestamp",
    "temperature_c",
    "humidity_pct",
    "pressure_hpa",
    "frequency",
    "is_anomaly",
]

LOG_COLUMNS = [
    "log_id",
    "timestamp",
    "level",
    "service",
    "message",
    "trace_id",
    "is_anomaly",
]


def ensure_dir(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)


def write_chunk(path: Path, df: pd.DataFrame, header: bool) -> None:
    ensure_dir(path)
    df.to_csv(path, mode="a", header=header, index=False)


def chunk_count(target_gb: float, avg_row_size: int, chunk_size: int) -> int:
    """
    Estimate number of chunks required to reach approx target size (GB).
    """
    target_bytes = target_gb * (1024**3)
    rows_per_chunk = chunk_size
    bytes_per_chunk = rows_per_chunk * avg_row_size
    return max(1, math.ceil(target_bytes / bytes_per_chunk))


def generate_ecommerce_chunk(base_time: datetime, rows: int) -> pd.DataFrame:
    timestamps = [
        base_time - timedelta(seconds=random.randint(0, 3600 * 24 * 30)) for _ in range(rows)
    ]
    timestamps.sort()

    seasonality = np.sin(np.linspace(0, 2 * np.pi, rows)) * 20
    anomalies = np.random.choice([0, 1], size=rows, p=[0.98, 0.02])

    categories = ["electronics", "fashion", "home", "groceries", "sports"]
    event_types = ["transaction", "view", "click", "search", "refund"]
    devices = ["desktop", "mobile", "tablet"]
    regions = ["NA", "EU", "APAC", "LATAM"]

    data = {
        "transaction_id": [faker.uuid4() for _ in range(rows)],
        "timestamp": [ts.isoformat() for ts in timestamps],
        "user_id": [faker.uuid4() for _ in range(rows)],
        "product_id": [faker.bothify(text="PRD#####") for _ in range(rows)],
        "amount": np.round(np.maximum(1, np.random.gamma(2.5, 35, rows) + seasonality), 2),
        "category": [random.choice(categories) for _ in range(rows)],
        "event_type": [random.choice(event_types) for _ in range(rows)],
        "quantity": np.random.randint(1, 5, size=rows),
        "device": [random.choice(devices) for _ in range(rows)],
        "region": [random.choice(regions) for _ in range(rows)],
        "is_anomaly": anomalies,
    }

    anomaly_indices = np.where(anomalies == 1)[0]
    for idx in anomaly_indices:
        data["amount"][idx] *= random.uniform(3, 8)
        data["quantity"][idx] = min(20, data["quantity"][idx] * random.randint(2, 5))

    return pd.DataFrame(data, columns=E_COMMERCE_COLUMNS)


def generate_iot_chunk(base_time: datetime, rows: int) -> pd.DataFrame:
    frequencies = ["1s", "1m", "1h"]

    sensors = [faker.unique.bothify(text="SENSOR-####") for _ in range(rows // 10 or 1)]
    timestamps: List[datetime] = []
    device_ids: List[str] = []
    freq_values: List[str] = []

    for _ in range(rows):
        freq = random.choice(frequencies)
        freq_values.append(freq)
        delta = {"1s": timedelta(seconds=1), "1m": timedelta(minutes=1), "1h": timedelta(hours=1)}[freq]
        timestamps.append(base_time - delta * random.randint(0, 3600))
        device_ids.append(random.choice(sensors))

    timestamps.sort()

    seasonal_component = np.sin(np.linspace(0, 4 * np.pi, rows)) * 5
    anomalies = np.random.choice([0, 1], size=rows, p=[0.985, 0.015])

    temperature = np.round(20 + seasonal_component + np.random.normal(0, 2, rows), 2)
    humidity = np.round(50 + np.cos(np.linspace(0, 2 * np.pi, rows)) * 10 + np.random.normal(0, 3, rows), 2)
    pressure = np.round(1013 + np.random.normal(0, 1.5, rows), 2)

    df = pd.DataFrame(
        {
            "record_id": [faker.uuid4() for _ in range(rows)],
            "device_id": device_ids,
            "timestamp": [ts.isoformat() for ts in timestamps],
            "temperature_c": temperature,
            "humidity_pct": humidity,
            "pressure_hpa": pressure,
            "frequency": freq_values,
            "is_anomaly": anomalies,
        },
        columns=IOT_COLUMNS,
    )

    for idx in np.where(anomalies == 1)[0]:
        df.loc[idx, "temperature_c"] += random.uniform(10, 20)
        df.loc[idx, "humidity_pct"] += random.uniform(15, 30)
        df.loc[idx, "pressure_hpa"] += random.uniform(5, 12)

    return df


def generate_log_chunk(base_time: datetime, rows: int) -> pd.DataFrame:
    levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    services = ["auth", "catalog", "checkout", "analytics", "notifications"]
    messages = [
        "Request processed successfully",
        "Cache miss for key",
        "Latency threshold exceeded",
        "Database connection reset",
        "Background job completed",
        "Third-party API error",
    ]

    timestamps = [
        base_time - timedelta(seconds=random.randint(0, 3600 * 24 * 7)) for _ in range(rows)
    ]
    timestamps.sort()

    anomalies = np.random.choice([0, 1], size=rows, p=[0.995, 0.005])

    df = pd.DataFrame(
        {
            "log_id": [faker.uuid4() for _ in range(rows)],
            "timestamp": [ts.isoformat() for ts in timestamps],
            "level": [random.choices(levels, weights=[0.1, 0.55, 0.2, 0.1, 0.05])[0] for _ in range(rows)],
            "service": [random.choice(services) for _ in range(rows)],
            "message": [random.choice(messages) for _ in range(rows)],
            "trace_id": [faker.uuid4() for _ in range(rows)],
            "is_anomaly": anomalies,
        },
        columns=LOG_COLUMNS,
    )

    for idx in np.where(anomalies == 1)[0]:
        df.loc[idx, "level"] = "CRITICAL"
        df.loc[idx, "message"] = "Anomaly detected: " + faker.sentence(nb_words=6)

    return df


DATASET_BUILDERS: dict[str, Callable[[datetime, int], pd.DataFrame]] = {
    "ecommerce": generate_ecommerce_chunk,
    "iot": generate_iot_chunk,
    "logs": generate_log_chunk,
}

DATASET_DEFAULTS = {
    "ecommerce": {"target_gb": 10, "avg_row_size": 220, "chunk_size": 100_000},
    "iot": {"target_gb": 5, "avg_row_size": 180, "chunk_size": 80_000},
    "logs": {"target_gb": 3, "avg_row_size": 160, "chunk_size": 120_000},
}


def generate_dataset(
    dataset: str,
    output_dir: Path,
    target_gb: float | None = None,
    chunk_size: int | None = None,
) -> Path:
    if dataset not in DATASET_BUILDERS:
        raise ValueError(f"Unknown dataset '{dataset}'")

    defaults = DATASET_DEFAULTS[dataset].copy()
    if target_gb is not None:
        defaults["target_gb"] = target_gb
    if chunk_size is not None:
        defaults["chunk_size"] = chunk_size

    builder = DATASET_BUILDERS[dataset]
    base_time = datetime.utcnow()
    chunks = chunk_count(
        target_gb=defaults["target_gb"],
        avg_row_size=defaults["avg_row_size"],
        chunk_size=defaults["chunk_size"],
    )

    output_path = output_dir / f"{dataset}.csv"
    if output_path.exists():
        output_path.unlink()

    print(
        f"[{dataset}] target≈{defaults['target_gb']}GB chunks={chunks} rows/chunk={defaults['chunk_size']} -> {output_path}"
    )

    header = True
    for chunk_idx in range(chunks):
        df = builder(base_time, defaults["chunk_size"])
        write_chunk(output_path, df, header=header)
        header = False
        if chunk_idx % 10 == 0:
            print(f"  wrote chunk {chunk_idx+1}/{chunks}")

    return output_path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate synthetic datasets for benchmarking.")
    parser.add_argument(
        "--datasets",
        nargs="+",
        choices=list(DATASET_BUILDERS.keys()),
        default=list(DATASET_BUILDERS.keys()),
        help="Datasets to generate.",
    )
    parser.add_argument("--output-dir", default=str(DEFAULT_OUTPUT_DIR), help="Directory for generated files.")
    parser.add_argument(
        "--target-gb",
        type=float,
        help="Override target size (GB) for all datasets.",
    )
    parser.add_argument("--chunk-size", type=int, help="Override chunk size for all datasets.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print configuration without generating files.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    if args.dry_run:
        for name in args.datasets:
            defaults = DATASET_DEFAULTS[name]
            print(
                f"{name}: target≈{args.target_gb or defaults['target_gb']}GB, "
                f"chunk_size={args.chunk_size or defaults['chunk_size']}"
            )
        return

    for dataset in args.datasets:
        target = args.target_gb if args.target_gb is not None else None
        chunk = args.chunk_size if args.chunk_size is not None else None
        path = generate_dataset(dataset, output_dir, target_gb=target, chunk_size=chunk)
        print(f"Generated {dataset} dataset at {path.resolve()}")


if __name__ == "__main__":
    main()

