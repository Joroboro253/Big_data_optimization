from __future__ import annotations

from typing import Generator

from models import database as models_database

# Re-export the connection URL for convenience
DATABASE_URL = models_database.DATABASE_URL
SessionLocal = models_database.SessionLocal


def get_db() -> Generator:
    """
    FastAPI dependency that provides a SQLAlchemy session.
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

