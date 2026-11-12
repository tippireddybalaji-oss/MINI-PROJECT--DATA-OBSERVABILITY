"""
ingestion/models.py
Pydantic models for the ingestion layer.
"""
from datetime import datetime
from typing import Optional
from pydantic import BaseModel, field_validator, model_validator
import re


class VehicleRecord(BaseModel):
    """
    Expected shape of a single vehicle telemetry record from the simulator.
    All validation is done here — invalid records are flagged, not rejected.
    """
    vehicle_id: str
    timestamp: datetime
    speed: Optional[float] = None
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    schema_version: Optional[str] = "1.0"

    @field_validator("vehicle_id")
    @classmethod
    def vehicle_id_format(cls, v: str) -> str:
        if not re.match(r"^VH\d{3}$", v):
            raise ValueError(f"vehicle_id must match VH### pattern, got '{v}'")
        return v

    class Config:
        extra = "allow"   # allow unknown fields so renamed-field chaos is not hard-rejected


class IngestResponse(BaseModel):
    record_id: str
    valid: bool
    issues: list[str]
    message: str
