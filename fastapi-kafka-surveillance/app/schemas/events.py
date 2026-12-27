
from datetime import datetime, timezone
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, Field


class IntrusionEventRequest(BaseModel):

    camera_id: str = Field(..., min_length=1)

    location: str = Field(..., min_length=1)

    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]

    description: str


class IntrusionEvent(BaseModel):

    event_id: str = Field(
        default_factory=lambda: str(uuid4())
    )

    event_type: Literal["INTRUSION"] = "INTRUSION"

    camera_id: str

    location: str

    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]

    description: str

    occurred_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
