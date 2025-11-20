from __future__ import annotations

import logging
import os
import uuid
from datetime import datetime, timedelta
from enum import Enum
from typing import Dict, List

import boto3
from botocore.exceptions import ClientError
from sqlalchemy import desc, func
from sqlalchemy.orm import Session

from models.database import AccessLog, Dataset, StorageTierEnum, TierMigration

logger = logging.getLogger(__name__)


class StorageTier(Enum):
    HOT = "hot"      # Frequent access, <10ms latency, $5/GB/month
    WARM = "warm"    # Regular access, <50ms latency, $2/GB/month
    COLD = "cold"    # Rare access, <200ms latency, $0.5/GB/month


class TierCosts:
    HOT = 5.0    # dollars per GB per month
    WARM = 2.0
    COLD = 0.5


TIER_BUCKETS = {
    StorageTier.HOT: os.getenv("MINIO_HOT_BUCKET", "hot"),
    StorageTier.WARM: os.getenv("MINIO_WARM_BUCKET", "warm"),
    StorageTier.COLD: os.getenv("MINIO_COLD_BUCKET", "cold"),
}


class StorageTierManager:
    def __init__(self, db: Session):
        self.db = db
        endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
        if not endpoint.startswith("http://") and not endpoint.startswith("https://"):
            endpoint = f"http://{endpoint}"
        self.s3_client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
            region_name=os.getenv("AWS_REGION", "us-east-1"),
        )

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #

    def _get_dataset(self, dataset_id: str) -> Dataset:
        try:
            dataset_uuid = uuid.UUID(dataset_id)
        except ValueError as exc:
            raise ValueError(f"Invalid dataset id: {dataset_id}") from exc

        dataset = self.db.query(Dataset).filter(Dataset.id == dataset_uuid).one_or_none()
        if not dataset:
            raise ValueError(f"Dataset {dataset_id} not found")
        return dataset

    # ------------------------------------------------------------------ #
    # Analytics
    # ------------------------------------------------------------------ #

    def analyze_access_patterns(self, dataset_id: str) -> Dict[str, object]:
        """
        Аналізує патерни доступу за останні 30 днів.
        Повертає статистику щодо кількості звернень, останнього доступу,
        середнього часу запиту та віку даних.
        """
        dataset = self._get_dataset(dataset_id)
        now = datetime.utcnow()
        window_start = now - timedelta(days=30)

        logs_query = (
            self.db.query(AccessLog)
            .filter(AccessLog.dataset_id == dataset.id, AccessLog.timestamp >= window_start)
            .order_by(desc(AccessLog.timestamp))
        )

        access_count = logs_query.count()
        last_log = logs_query.first()
        last_access = last_log.timestamp if last_log else dataset.last_access

        avg_query_time = (
            self.db.query(func.avg(AccessLog.duration_ms))
            .filter(AccessLog.dataset_id == dataset.id, AccessLog.timestamp >= window_start)
            .scalar()
        )

        data_age_days = (now - dataset.created_at).days if dataset.created_at else 0

        analysis = {
            "access_count": access_count,
            "last_access": last_access.isoformat() if last_access else None,
            "avg_query_time_ms": float(avg_query_time) if avg_query_time is not None else None,
            "data_age_days": data_age_days,
        }
        logger.debug("Access analysis for %s: %s", dataset_id, analysis)
        return analysis

    # ------------------------------------------------------------------ #
    # Recommendation
    # ------------------------------------------------------------------ #

    def recommend_tier(self, dataset_id: str) -> Dict[str, object]:
        """
        Рекомендує оптимальний tier та повертає пояснення.
        """
        dataset = self._get_dataset(dataset_id)
        analysis = self.analyze_access_patterns(dataset_id)

        access_per_day = analysis["access_count"] / 30 if analysis["access_count"] else 0
        data_age_days = analysis["data_age_days"]
        size_bytes = dataset.compressed_size_bytes or dataset.size_bytes or 0
        size_gb = size_bytes / (1024 ** 3)

        recommended = StorageTier.COLD
        reasons: List[str] = []

        if access_per_day > 10:
            recommended = StorageTier.HOT
            reasons.append(f"High access frequency ({access_per_day:.1f}/day).")
        elif 1 <= access_per_day <= 10:
            recommended = StorageTier.WARM
            reasons.append(f"Moderate access frequency ({access_per_day:.1f}/day).")
        else:
            reasons.append(f"Low access frequency ({access_per_day:.1f}/day).")

        if data_age_days <= 7:
            recommended = StorageTier.HOT
            reasons.append("Dataset is very fresh (<7 days).")
        elif data_age_days <= 30 and recommended == StorageTier.COLD:
            recommended = StorageTier.WARM
            reasons.append("Dataset is relatively new (<30 days).")

        if size_gb >= 100 and recommended != StorageTier.HOT:
            recommended = StorageTier.COLD
            reasons.append("Large dataset (>=100 GB) benefits from COLD tier.")
        elif size_gb >= 25 and recommended == StorageTier.HOT:
            recommended = StorageTier.WARM
            reasons.append("Large HOT dataset shifted to WARM to balance cost.")

        recommendation = {
            "dataset_id": dataset_id,
            "current_tier": dataset.tier.value.lower(),
            "recommended_tier": recommended.value,
            "reason": " ".join(reasons) or "No significant change detected.",
            "analysis": analysis,
        }
        logger.info("Tier recommendation for %s: %s", dataset_id, recommendation)
        return recommendation

    # ------------------------------------------------------------------ #
    # Migration
    # ------------------------------------------------------------------ #

    def migrate_data(self, dataset_id: str, target_tier: StorageTier) -> bool:
        """
        Мігрує дані між bucket'ами MinIO, оновлює метадані та логгує міграцію.
        """
        dataset = self._get_dataset(dataset_id)
        current_tier = StorageTier(dataset.tier.value.lower())

        if current_tier == target_tier:
            logger.info("Dataset %s already in tier %s", dataset_id, target_tier.value)
            return False

        source_bucket = dataset.bucket_name
        target_bucket = TIER_BUCKETS[target_tier]
        key = dataset.file_path

        logger.info("Migrating dataset %s: %s -> %s", dataset_id, source_bucket, target_bucket)

        try:
            self.s3_client.copy_object(
                Bucket=target_bucket,
                CopySource={"Bucket": source_bucket, "Key": key},
                Key=key,
            )
            self.s3_client.head_object(Bucket=target_bucket, Key=key)
        except ClientError as exc:
            logger.exception("Failed to copy dataset %s to target tier: %s", dataset_id, exc)
            return False

        try:
            current_cost, new_cost, savings, savings_pct = self._compute_cost_change(dataset, target_tier)

            dataset.bucket_name = target_bucket
            dataset.tier = StorageTierEnum[target_tier.name]
            dataset.updated_at = datetime.utcnow()
            dataset.last_access = datetime.utcnow()
            dataset.access_count = 0

            self.s3_client.delete_object(Bucket=source_bucket, Key=key)

            migration = TierMigration(
                dataset_id=dataset.id,
                from_tier=current_tier.value,
                to_tier=target_tier.value,
                migration_date=datetime.utcnow(),
                reason=f"Automated migration to {target_tier.value}",
                cost_before=current_cost,
                cost_after=new_cost,
            )
            self.db.add(migration)
            self.db.commit()

            logger.info(
                "Dataset %s migrated to %s. Savings $%.2f (%.1f%%)",
                dataset_id,
                target_tier.value,
                savings,
                savings_pct,
            )
            return True
        except Exception as exc:  # pylint: disable=broad-except
            self.db.rollback()
            logger.exception("Failed to finalize migration for %s: %s", dataset_id, exc)
            try:
                self.s3_client.delete_object(Bucket=target_bucket, Key=key)
            except ClientError:
                logger.warning("Cleanup failed for dataset %s in bucket %s", dataset_id, target_bucket)
            return False

    # ------------------------------------------------------------------ #
    # Cost calculations
    # ------------------------------------------------------------------ #

    def _compute_cost_change(self, dataset: Dataset, new_tier: StorageTier):
        size_bytes = dataset.compressed_size_bytes or dataset.size_bytes or 0
        size_gb = size_bytes / (1024 ** 3)

        current_cost_per_gb = getattr(TierCosts, dataset.tier.name)
        new_cost_per_gb = getattr(TierCosts, new_tier.name)

        current_cost = size_gb * current_cost_per_gb
        new_cost = size_gb * new_cost_per_gb
        savings = current_cost - new_cost
        savings_pct = (savings / current_cost * 100) if current_cost else 0.0
        return current_cost, new_cost, savings, savings_pct

    def calculate_cost_savings(self, dataset_id: str, new_tier: StorageTier) -> Dict[str, float]:
        dataset = self._get_dataset(dataset_id)
        current_cost, new_cost, savings, savings_pct = self._compute_cost_change(dataset, new_tier)
        return {
            "current_cost": current_cost,
            "new_cost": new_cost,
            "savings": savings,
            "savings_percent": savings_pct,
        }

    # ------------------------------------------------------------------ #
    # Automation
    # ------------------------------------------------------------------ #

    def auto_optimize_all(self) -> List[Dict[str, object]]:
        migrations: List[Dict[str, object]] = []

        for dataset in self.db.query(Dataset).all():
            dataset_id_str = str(dataset.id)
            recommendation = self.recommend_tier(dataset_id_str)
            recommended_tier = StorageTier(recommendation["recommended_tier"])
            current_tier = StorageTier(dataset.tier.value.lower())

            if recommended_tier == current_tier:
                continue

            savings_info = self.calculate_cost_savings(dataset_id_str, recommended_tier)
            if savings_info["savings"] <= 0:
                logger.debug("Skipping migration for %s due to non-positive savings", dataset_id_str)
                continue

            if self.migrate_data(dataset_id_str, recommended_tier):
                migrations.append(
                    {
                        "dataset_id": dataset_id_str,
                        "from_tier": current_tier.value,
                        "to_tier": recommended_tier.value,
                        "savings": savings_info,
                        "reason": recommendation["reason"],
                    }
                )

        return migrations
