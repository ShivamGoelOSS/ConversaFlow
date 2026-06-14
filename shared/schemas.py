"""
shared/schemas.py

Pydantic schemas used across the project:
  1. Kafka message schemas  — the JSON sent between services via Kafka
  2. API response schemas   — what the FastAPI endpoints return to clients

Keeping these in `shared/` means every service uses the exact same shape.
"""

from datetime import datetime
from typing import List, Optional
from pydantic import BaseModel


# ─────────────────────────────────────────────────────────────────────────────
# Kafka Message Schemas
# These are serialized to JSON and published to Kafka topics.
# ─────────────────────────────────────────────────────────────────────────────

class AudioJobMessage(BaseModel):
    """
    Published to: audio_jobs
    Consumed by:  transcription-worker

    Tells the transcription worker which file to process.
    """
    call_id:   int
    file_path: str    # absolute path inside the container
    filename:  str


class TranscriptJobMessage(BaseModel):
    """
    Published to: transcript_jobs
    Consumed by:  analysis-worker

    Carries the transcript text so the analysis worker doesn't need to hit the DB.
    """
    call_id:         int
    transcript_text: str
    word_count:      int


# ─────────────────────────────────────────────────────────────────────────────
# API Response Schemas
# These define the shape of HTTP responses from FastAPI.
# ─────────────────────────────────────────────────────────────────────────────

class CallResponse(BaseModel):
    """Returned by POST /upload and GET /calls/{id}"""
    id:          int
    filename:    str
    duration:    Optional[float]
    status:      str
    uploaded_at: datetime

    model_config = {"from_attributes": True}   # allows from_orm()


class TranscriptResponse(BaseModel):
    id:              int
    call_id:         int
    transcript_text: str
    word_count:      Optional[int]
    created_at:      datetime

    model_config = {"from_attributes": True}


class AnalysisResponse(BaseModel):
    id:           int
    call_id:      int
    summary:      str
    action_items: List[str]
    topics:       List[str]
    created_at:   datetime

    model_config = {"from_attributes": True}


class AnalyticsResponse(BaseModel):
    id:                 int
    call_id:            int
    duration_seconds:   Optional[float]
    word_count:         Optional[int]
    speaking_speed_wpm: Optional[float]
    action_item_count:  Optional[int]
    created_at:         datetime

    model_config = {"from_attributes": True}


class CallDetailResponse(BaseModel):
    """Full call detail — call + transcript + analysis + analytics"""
    call:       CallResponse
    transcript: Optional[TranscriptResponse]
    analysis:   Optional[AnalysisResponse]
    analytics:  Optional[AnalyticsResponse]


class SummaryStatsResponse(BaseModel):
    """Returned by GET /analytics/summary"""
    total_calls:         int
    completed_calls:     int
    total_action_items:  int
    avg_speaking_speed:  Optional[float]
    avg_duration_seconds: Optional[float]
