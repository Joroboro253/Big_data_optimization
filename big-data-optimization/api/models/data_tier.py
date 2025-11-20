from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class TierRecommendation(BaseModel):
    dataset: str = Field(..., description="S3 path of the dataset")
    current_tier: str = Field(..., description="Currently assigned tier")
    recommended_tier: str = Field(..., description="Suggested target tier")
    confidence: float = Field(..., ge=0.0, le=1.0)
    rationale: Optional[str] = Field(
        None, description="Explanation of the recommendation based on access metrics."
    )



