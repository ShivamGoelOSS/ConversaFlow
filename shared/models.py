"""
shared/models.py

SQLAlchemy ORM models — maps Python classes to PostgreSQL tables.

Tables:
  calls        → one row per uploaded audio file
  transcripts  → Whisper output for a call
  analysis     → Gemini output (summary, action items, topics)
  analytics    → computed metrics (duration, word count, speaking speed)
"""

import enum
from datetime import datetime

from sqlalchemy import (
    Column, Integer, String, Float, Text, DateTime,
    ForeignKey, JSON, Enum as SAEnum,
)
from sqlalchemy.orm import relationship

from shared.database import Base


# ─── Status Enum ──────────────────────────────────────────────────────────────

class CallStatus(str, enum.Enum):
    """Lifecycle states of an audio call through the pipeline."""
    uploaded      = "uploaded"       # file stored, not yet processed
    transcribing  = "transcribing"   # transcription worker picked it up
    transcribed   = "transcribed"    # transcript ready, waiting for AI
    analyzing     = "analyzing"      # AI analysis worker picked it up
    completed     = "completed"      # fully processed
    failed        = "failed"         # something went wrong


# ─── Call ─────────────────────────────────────────────────────────────────────

class Call(Base):
    """
    Represents one uploaded audio file.
    Central record — all other tables reference this via call_id.
    """
    __tablename__ = "calls"

    id          = Column(Integer, primary_key=True, index=True)
    filename    = Column(String(255), nullable=False)       # original filename
    file_path   = Column(String(500), nullable=False)       # path inside container
    duration    = Column(Float, nullable=True)              # seconds, filled after transcription
    status      = Column(
        SAEnum(CallStatus, name="call_status"),
        default=CallStatus.uploaded,
        nullable=False,
    )
    uploaded_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at  = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    # One-to-one relationships (backref lets you do call.transcript)
    transcript  = relationship("Transcript", back_populates="call", uselist=False)
    analysis    = relationship("Analysis",   back_populates="call", uselist=False)
    analytics   = relationship("Analytics",  back_populates="call", uselist=False)


# ─── Transcript ───────────────────────────────────────────────────────────────

class Transcript(Base):
    """
    Whisper output for a call.
    Created by the transcription worker after processing audio.
    """
    __tablename__ = "transcripts"

    id              = Column(Integer, primary_key=True, index=True)
    call_id         = Column(Integer, ForeignKey("calls.id"), nullable=False, unique=True)
    transcript_text = Column(Text, nullable=False)
    word_count      = Column(Integer, nullable=True)
    created_at      = Column(DateTime, default=datetime.utcnow, nullable=False)

    call = relationship("Call", back_populates="transcript")


# ─── Analysis ─────────────────────────────────────────────────────────────────

class Analysis(Base):
    """
    Gemini AI output for a call.
    Stores structured results: summary, action_items list, topics list.
    JSON columns let us store lists without extra tables.
    """
    __tablename__ = "analysis"

    id           = Column(Integer, primary_key=True, index=True)
    call_id      = Column(Integer, ForeignKey("calls.id"), nullable=False, unique=True)
    summary      = Column(Text, nullable=False)
    action_items = Column(JSON, nullable=False, default=list)  # ["Do X", "Follow up with Y"]
    topics       = Column(JSON, nullable=False, default=list)  # ["sales", "product roadmap"]
    created_at   = Column(DateTime, default=datetime.utcnow, nullable=False)

    call = relationship("Call", back_populates="analysis")


# ─── Analytics ────────────────────────────────────────────────────────────────

class Analytics(Base):
    """
    Computed metrics for a call.
    Derived from transcript + analysis data — useful for dashboards.
    """
    __tablename__ = "analytics"

    id                 = Column(Integer, primary_key=True, index=True)
    call_id            = Column(Integer, ForeignKey("calls.id"), nullable=False, unique=True)
    duration_seconds   = Column(Float,   nullable=True)   # audio length
    word_count         = Column(Integer, nullable=True)   # words in transcript
    speaking_speed_wpm = Column(Float,   nullable=True)   # words per minute
    action_item_count  = Column(Integer, nullable=True)   # number of action items
    created_at         = Column(DateTime, default=datetime.utcnow, nullable=False)

    call = relationship("Call", back_populates="analytics")
