from __future__ import annotations

import logging
import time
import uuid
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, HTTPException, Query
from prometheus_client import Counter, Gauge, Histogram
from pydantic import BaseModel, Field
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from sqlalchemy import desc

from database import get_db
from models.database import Dataset, StorageTierEnum
from models.metrics import CompressionMetrics, PartitioningMetrics
from services.compression_service import CompressionOptimizer
from services.storage_optimizer import StorageOptimizer
from services.tier_manager import StorageTier, StorageTierManager, TIER_BUCKETS, TierCosts

logger = logging.getLogger("api")
logging.basicConfig(level=logging.INFO)

# Metrics
data_processed_bytes = Counter("data_processed_bytes_total", "Total bytes processed")
compression_ratio_metric = Gauge("compression_ratio", "Current compression ratio")
tier_migration_duration = Histogram("tier_migration_seconds", "Tier migration duration")
storage_cost_metric = Gauge("storage_cost_dollars", "Current storage cost", ["tier"])
query_latency = Histogram("query_latency_seconds", "Query execution time")

app = FastAPI(
    title="Big Data Optimization API",
    description="Orchestrates storage tiering, compression and partitioning experiments.",
    version="0.1.0",
)


def get_compression_service() -> CompressionOptimizer:
    return CompressionOptimizer()


def get_storage_optimizer() -> StorageOptimizer:
    return StorageOptimizer()


def get_tier_manager(db: Session = Depends(get_db)) -> StorageTierManager:
    return StorageTierManager(db)


class DatasetRequest(BaseModel):
    source_path: str = Field(..., example="s3a://hot/events/")
    output_path: str = Field(..., example="s3a://warm/events_optimized/")
    tier: str = Field("hot", description="Target storage tier")
    partition_column: Optional[str] = Field(None, example="event_date")


class DatasetCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    size_bytes: int = Field(..., ge=0)
    tier: StorageTier
    file_path: str = Field(..., min_length=1, max_length=1024)
    compressed_size_bytes: Optional[int] = Field(None, ge=0)
    compression_algorithm: Optional[str] = Field(None, max_length=64)


class DatasetCreateResponse(BaseModel):
    dataset_id: str


class DatasetMetadata(BaseModel):
    id: str
    name: str
    tier: StorageTier
    size_bytes: int
    compressed_size_bytes: Optional[int]
    compression_algorithm: Optional[str]
    bucket_name: str
    file_path: str
    created_at: datetime
    updated_at: datetime
    last_access: Optional[datetime]
    access_count: int


class DatasetAnalysisResponse(BaseModel):
    access_count: int
    last_access: Optional[datetime]
    avg_query_time_ms: Optional[float]
    data_age_days: int


class DatasetDetailResponse(DatasetMetadata):
    analysis: DatasetAnalysisResponse


class DatasetListResponse(BaseModel):
    items: List[DatasetMetadata]
    total: int
    page: int
    page_size: int


class TierRecommendationResponse(BaseModel):
    dataset_id: str
    current_tier: StorageTier
    recommended_tier: StorageTier
    reason: str
    analysis: DatasetAnalysisResponse


class MigrationRequest(BaseModel):
    target_tier: StorageTier


class MigrationResponse(BaseModel):
    success: bool
    message: str
    savings_estimate: Optional[Dict[str, float]] = None


class MigrationRecord(BaseModel):
    dataset_id: str
    from_tier: StorageTier
    to_tier: StorageTier
    savings: Dict[str, float]
    reason: Optional[str] = None


class AutoOptimizeResponse(BaseModel):
    total_migrations: int
    migrations: List[MigrationRecord]


class StatsResponse(BaseModel):
    total_datasets: int
    datasets_per_tier: Dict[str, int]
    total_size_bytes: int
    total_compressed_size_bytes: int
    current_monthly_cost: float
    potential_savings: float
    potential_savings_percent: float


# ---------------------------------------------------------------------------
# Utility helpers
# ---------------------------------------------------------------------------


def serialize_dataset(dataset: Dataset) -> DatasetMetadata:
    tier = StorageTier(dataset.tier.value.lower())
    return DatasetMetadata(
        id=str(dataset.id),
        name=dataset.name,
        tier=tier,
        size_bytes=dataset.size_bytes or 0,
        compressed_size_bytes=dataset.compressed_size_bytes,
        compression_algorithm=dataset.compression_algorithm,
        bucket_name=dataset.bucket_name,
        file_path=dataset.file_path,
        created_at=dataset.created_at,
        updated_at=dataset.updated_at,
        last_access=dataset.last_access,
        access_count=dataset.access_count,
    )


def build_analysis_response(data: Dict[str, Any]) -> DatasetAnalysisResponse:
    last_access_raw = data.get("last_access")
    last_access_dt = None
    if isinstance(last_access_raw, str):
        try:
            last_access_dt = datetime.fromisoformat(last_access_raw)
        except ValueError:
            last_access_dt = None
    elif isinstance(last_access_raw, datetime):
        last_access_dt = last_access_raw

    return DatasetAnalysisResponse(
        access_count=int(data.get("access_count", 0)),
        last_access=last_access_dt,
        avg_query_time_ms=(
            float(data.get("avg_query_time_ms")) if data.get("avg_query_time_ms") is not None else None
        ),
        data_age_days=int(data.get("data_age_days", 0)),
    )


# ---------------------------------------------------------------------------
# System endpoints
# ---------------------------------------------------------------------------


@app.get("/health", tags=["system"])
def health() -> Dict[str, Any]:
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# Optimization endpoints (existing functionality)
# ---------------------------------------------------------------------------


@app.post("/optimize/compression", response_model=CompressionMetrics, tags=["optimization"])
def optimize_compression(
    payload: DatasetRequest, service: CompressionOptimizer = Depends(get_compression_service)
) -> CompressionMetrics:
    start = time.perf_counter()
    result = service.optimize(payload.source_path)
    duration = time.perf_counter() - start
    query_latency.observe(duration)

    benchmarks = result.get("benchmarks", [])
    if benchmarks:
        best = min(benchmarks, key=lambda item: item.get("compression_ratio", 1.0))
        ratio = best.get("compression_ratio")
        if ratio is not None:
            compression_ratio_metric.set(ratio)
        uncompressed_mb = best.get("uncompressed_size_mb")
        if uncompressed_mb is not None:
            data_processed_bytes.inc(max(uncompressed_mb, 0) * 1024 * 1024)

    return CompressionMetrics(
        dataset=result["dataset"],
        best_algorithm=result["best_algorithm"],
        characteristics=result["characteristics"],
        benchmarks=result["benchmarks"],
        rationale=result["rationale"],
    )


@app.post("/optimize/partitioning", response_model=PartitioningMetrics, tags=["optimization"])
def optimize_partitioning(
    payload: DatasetRequest, service: StorageOptimizer = Depends(get_storage_optimizer)
) -> PartitioningMetrics:
    start = time.perf_counter()
    summary = service.optimize_partitioning(
        source_path=payload.source_path,
        output_path=payload.output_path,
        tier=payload.tier,
        partition_column=payload.partition_column,
    )
    duration = time.perf_counter() - start
    query_latency.observe(duration)
    return PartitioningMetrics(**summary)


# ---------------------------------------------------------------------------
# Dataset management endpoints
# ---------------------------------------------------------------------------


@app.post("/api/datasets", response_model=DatasetCreateResponse, tags=["datasets"])
def create_dataset(request: DatasetCreateRequest, db: Session = Depends(get_db)) -> DatasetCreateResponse:
    tier_enum = StorageTierEnum[request.tier.name]
    bucket_name = TIER_BUCKETS[request.tier]
    compressed_size = request.compressed_size_bytes if request.compressed_size_bytes is not None else request.size_bytes

    dataset = Dataset(
        id=uuid.uuid4(),
        name=request.name,
        size_bytes=request.size_bytes,
        compressed_size_bytes=compressed_size,
        compression_algorithm=request.compression_algorithm,
        tier=tier_enum,
        bucket_name=bucket_name,
        file_path=request.file_path,
        last_access=None,
        access_count=0,
    )

    try:
        db.add(dataset)
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(status_code=400, detail="Dataset with this name already exists") from exc

    return DatasetCreateResponse(dataset_id=str(dataset.id))


@app.get("/api/datasets", response_model=DatasetListResponse, tags=["datasets"])
def list_datasets(
    tier: Optional[StorageTier] = Query(None),
    created_after: Optional[datetime] = Query(None),
    size_min: Optional[int] = Query(None, ge=0),
    size_max: Optional[int] = Query(None, ge=0),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    db: Session = Depends(get_db),
) -> DatasetListResponse:
    query = db.query(Dataset)

    if tier is not None:
        query = query.filter(Dataset.tier == StorageTierEnum[tier.name])
    if created_after is not None:
        query = query.filter(Dataset.created_at >= created_after)
    if size_min is not None:
        query = query.filter(Dataset.size_bytes >= size_min)
    if size_max is not None:
        query = query.filter(Dataset.size_bytes <= size_max)

    total = query.count()
    offset = (page - 1) * page_size
    datasets = query.order_by(desc(Dataset.created_at)).offset(offset).limit(page_size).all()

    items = [serialize_dataset(dataset) for dataset in datasets]
    return DatasetListResponse(items=items, total=total, page=page, page_size=page_size)


@app.get("/api/datasets/{dataset_id}", response_model=DatasetDetailResponse, tags=["datasets"])
def get_dataset(dataset_id: uuid.UUID, manager: StorageTierManager = Depends(get_tier_manager)) -> DatasetDetailResponse:
    dataset = manager.db.query(Dataset).filter(Dataset.id == dataset_id).one_or_none()
    if not dataset:
        raise HTTPException(status_code=404, detail="Dataset not found")

    metadata = serialize_dataset(dataset)
    analysis_data = manager.analyze_access_patterns(str(dataset_id))
    analysis = build_analysis_response(analysis_data)
    return DatasetDetailResponse(**metadata.dict(), analysis=analysis)


@app.post("/api/datasets/{dataset_id}/analyze", response_model=DatasetAnalysisResponse, tags=["datasets"])
def analyze_dataset(dataset_id: uuid.UUID, manager: StorageTierManager = Depends(get_tier_manager)) -> DatasetAnalysisResponse:
    try:
        analysis_data = manager.analyze_access_patterns(str(dataset_id))
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return build_analysis_response(analysis_data)


@app.post("/api/datasets/{dataset_id}/recommend", response_model=TierRecommendationResponse, tags=["datasets"])
def recommend_dataset_tier(dataset_id: uuid.UUID, manager: StorageTierManager = Depends(get_tier_manager)) -> TierRecommendationResponse:
    try:
        recommendation = manager.recommend_tier(str(dataset_id))
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    analysis = build_analysis_response(recommendation.get("analysis", {}))
    current_tier = StorageTier(recommendation["current_tier"])
    recommended_tier = StorageTier(recommendation["recommended_tier"])

    return TierRecommendationResponse(
        dataset_id=str(dataset_id),
        current_tier=current_tier,
        recommended_tier=recommended_tier,
        reason=recommendation["reason"],
        analysis=analysis,
    )


@app.post("/api/datasets/{dataset_id}/migrate", response_model=MigrationResponse, tags=["datasets"])
def migrate_dataset(dataset_id: uuid.UUID, request: MigrationRequest, manager: StorageTierManager = Depends(get_tier_manager)) -> MigrationResponse:
    dataset_id_str = str(dataset_id)
    try:
        savings_estimate = manager.calculate_cost_savings(dataset_id_str, request.target_tier)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    start = time.perf_counter()
    success = manager.migrate_data(dataset_id_str, request.target_tier)
    duration = time.perf_counter() - start
    tier_migration_duration.observe(duration)

    message = "Migration completed" if success else "Migration skipped or failed"
    return MigrationResponse(success=success, message=message, savings_estimate=savings_estimate)


@app.post("/api/optimize", response_model=AutoOptimizeResponse, tags=["datasets"])
def auto_optimize(manager: StorageTierManager = Depends(get_tier_manager)) -> AutoOptimizeResponse:
    migrations_raw = manager.auto_optimize_all()
    migrations = [
        MigrationRecord(
            dataset_id=record["dataset_id"],
            from_tier=StorageTier(record["from_tier"]),
            to_tier=StorageTier(record["to_tier"]),
            savings=record.get("savings", {}),
            reason=record.get("reason"),
        )
        for record in migrations_raw
    ]
    return AutoOptimizeResponse(total_migrations=len(migrations), migrations=migrations)


@app.get("/api/stats", response_model=StatsResponse, tags=["datasets"])
def get_stats(manager: StorageTierManager = Depends(get_tier_manager)) -> StatsResponse:
    datasets = manager.db.query(Dataset).all()
    counts = {tier.value: 0 for tier in StorageTier}
    cost_per_tier = defaultdict(float)
    total_size = 0
    total_compressed_size = 0
    current_cost = 0.0
    potential_savings = 0.0

    for dataset in datasets:
        tier_lower = dataset.tier.value.lower()
        counts[tier_lower] += 1

        size_bytes = dataset.size_bytes or 0
        compressed_bytes = dataset.compressed_size_bytes or size_bytes
        total_size += size_bytes
        total_compressed_size += compressed_bytes

        size_gb = compressed_bytes / (1024 ** 3)
        cost = size_gb * getattr(TierCosts, dataset.tier.name)
        current_cost += cost
        cost_per_tier[tier_lower] += cost

        recommendation = manager.recommend_tier(str(dataset.id))
        recommended_tier = StorageTier(recommendation["recommended_tier"])
        if recommended_tier.value != tier_lower:
            savings_info = manager.calculate_cost_savings(str(dataset.id), recommended_tier)
            potential_savings += max(savings_info["savings"], 0.0)

    for tier_name in counts.keys():
        storage_cost_metric.labels(tier_name).set(cost_per_tier.get(tier_name, 0.0))

    potential_savings_percent = (
        (potential_savings / current_cost * 100) if current_cost > 0 else 0.0
    )

    return StatsResponse(
        total_datasets=len(datasets),
        datasets_per_tier=counts,
        total_size_bytes=total_size,
        total_compressed_size_bytes=total_compressed_size,
        current_monthly_cost=current_cost,
        potential_savings=potential_savings,
        potential_savings_percent=potential_savings_percent,
    )


# ---------------------------------------------------------------------------
# Metrics helper (legacy)
# ---------------------------------------------------------------------------


@app.get("/metrics/latest", tags=["metrics"])
def read_latest_metrics() -> Dict[str, Any]:
    output_dir = Path("/app/output")
    if not output_dir.exists():
        return {}

    result: Dict[str, Any] = {}
    for path in output_dir.glob("*.json"):
        result[path.name] = path.read_text(encoding="utf-8")
    return result

