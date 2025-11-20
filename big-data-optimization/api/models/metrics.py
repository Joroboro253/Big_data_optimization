from __future__ import annotations

from typing import List, Optional

from pydantic import BaseModel, Field


class BenchmarkMetric(BaseModel):
    algorithm: str
    compression_ratio: float = Field(..., ge=0, le=1)
    read_speed: float = Field(..., ge=0)
    write_speed: float = Field(..., ge=0)
    cpu_cost: float = Field(..., ge=0)
    notes: Optional[str]


class CompressionMetrics(BaseModel):
    dataset: str
    best_algorithm: str
    characteristics: dict
    benchmarks: List[BenchmarkMetric]
    rationale: Optional[str]


class PartitioningOutput(BaseModel):
    strategy: dict
    output_path: str


class PartitioningMetrics(BaseModel):
    source: str
    outputs: List[PartitioningOutput]

