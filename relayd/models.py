from __future__ import annotations

import json
from typing import Any

from pydantic import BaseModel, Field, field_validator

MAX_PAYLOAD_BYTES = 64 * 1024


class JobIn(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=200)
    type: str = Field(default="noop", min_length=1, max_length=64)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=5, ge=0, le=9, description="9 = highest")
    max_retries: int = Field(default=3, ge=0, le=20)

    @field_validator("payload")
    @classmethod
    def _payload_size(cls, v: dict) -> dict:
        if len(json.dumps(v)) > MAX_PAYLOAD_BYTES:
            raise ValueError("payload too large (max 64KB)")
        return v


class BatchIn(BaseModel):
    jobs: list[JobIn] = Field(min_length=1, max_length=500)


class SubmitResult(BaseModel):
    job_id: str
    idempotency_key: str
    status: str
    deduplicated: bool


class SubmitResponse(BaseModel):
    results: list[SubmitResult]
    enqueue_pending: bool = False   # True => Redis was down; reconciler will enqueue
