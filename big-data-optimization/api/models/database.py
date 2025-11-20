from __future__ import annotations

import enum
import os
import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    Integer,
    String,
    create_engine,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import declarative_base, relationship, sessionmaker


class StorageTierEnum(str, enum.Enum):
    HOT = "HOT"
    WARM = "WARM"
    COLD = "COLD"


DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg2://optimizer:optimizer@postgres:5432/optimizer",
)

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


class Dataset(Base):
    __tablename__ = "datasets"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name = Column(String(255), nullable=False, unique=True)
    tier = Column(Enum(StorageTierEnum, name="storage_tier"), nullable=False)
    size_bytes = Column(BigInteger, nullable=False)
    compressed_size_bytes = Column(BigInteger, nullable=True)
    compression_algorithm = Column(String(64), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(
        DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False
    )
    last_access = Column(DateTime, nullable=True)
    access_count = Column(Integer, default=0, nullable=False)
    bucket_name = Column(String(255), nullable=False)
    file_path = Column(String(1024), nullable=False)

    access_logs = relationship(
        "AccessLog",
        back_populates="dataset",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )
    migrations = relationship(
        "TierMigration",
        back_populates="dataset",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class AccessLog(Base):
    __tablename__ = "access_logs"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    dataset_id = Column(
        UUID(as_uuid=True),
        ForeignKey("datasets.id", ondelete="CASCADE"),
        nullable=False,
    )
    timestamp = Column(DateTime, default=datetime.utcnow, nullable=False)
    query_type = Column(String(128), nullable=False)
    duration_ms = Column(Integer, nullable=False)
    bytes_scanned = Column(BigInteger, nullable=False)

    dataset = relationship("Dataset", back_populates="access_logs")


class TierMigration(Base):
    __tablename__ = "tier_migrations"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    dataset_id = Column(
        UUID(as_uuid=True),
        ForeignKey("datasets.id", ondelete="CASCADE"),
        nullable=False,
    )
    from_tier = Column(String(16), nullable=False)
    to_tier = Column(String(16), nullable=False)
    migration_date = Column(DateTime, default=datetime.utcnow, nullable=False)
    reason = Column(String(512), nullable=True)
    cost_before = Column(Float, nullable=True)
    cost_after = Column(Float, nullable=True)

    dataset = relationship("Dataset", back_populates="migrations")


def init_db() -> None:
    """
    Create database tables based on the declared models.
    """
    Base.metadata.create_all(bind=engine)

