"""
api/routes/calls.py

Read-side API endpoints — query calls, transcripts, analysis, and analytics.
"""

import logging
from typing import List

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func
from sqlalchemy.orm import Session

from shared.database import get_db
from shared.models import Call, Transcript, Analysis, Analytics
from shared.schemas import (
    CallResponse,
    CallDetailResponse,
    TranscriptResponse,
    AnalysisResponse,
    AnalyticsResponse,
    SummaryStatsResponse,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/calls", tags=["Calls"])


@router.get("", response_model=List[CallResponse])
def list_calls(
    skip: int = 0,
    limit: int = 50,
    db: Session = Depends(get_db),
):
    """
    List all uploaded calls, newest first.

    - skip / limit: basic pagination
    """
    calls = (
        db.query(Call)
        .order_by(Call.uploaded_at.desc())
        .offset(skip)
        .limit(limit)
        .all()
    )
    return calls


@router.get("/{call_id}", response_model=CallDetailResponse)
def get_call(call_id: int, db: Session = Depends(get_db)):
    """
    Get full detail for a single call — includes transcript, analysis, and analytics
    if they've been computed yet.
    """
    call = db.query(Call).filter(Call.id == call_id).first()
    if not call:
        raise HTTPException(status_code=404, detail=f"Call {call_id} not found")

    return CallDetailResponse(
        call=CallResponse.model_validate(call),
        transcript=TranscriptResponse.model_validate(call.transcript) if call.transcript else None,
        analysis=AnalysisResponse.model_validate(call.analysis) if call.analysis else None,
        analytics=AnalyticsResponse.model_validate(call.analytics) if call.analytics else None,
    )


@router.get("/{call_id}/analytics", response_model=AnalyticsResponse)
def get_call_analytics(call_id: int, db: Session = Depends(get_db)):
    """Get analytics metrics for a specific call."""
    call = db.query(Call).filter(Call.id == call_id).first()
    if not call:
        raise HTTPException(status_code=404, detail=f"Call {call_id} not found")

    if not call.analytics:
        raise HTTPException(
            status_code=404,
            detail=f"Analytics not yet available for call {call_id} (status: {call.status})",
        )

    return call.analytics


# ─── Analytics Summary ────────────────────────────────────────────────────────

analytics_router = APIRouter(prefix="/analytics", tags=["Analytics"])


@analytics_router.get("/summary", response_model=SummaryStatsResponse)
def get_analytics_summary(db: Session = Depends(get_db)):
    """
    Aggregate stats across all completed calls.
    Great for a dashboard overview.
    """
    total_calls = db.query(func.count(Call.id)).scalar()
    completed_calls = (
        db.query(func.count(Call.id))
        .filter(Call.status == "completed")
        .scalar()
    )

    # Aggregate from analytics table
    agg = db.query(
        func.sum(Analytics.action_item_count),
        func.avg(Analytics.speaking_speed_wpm),
        func.avg(Analytics.duration_seconds),
    ).one()

    return SummaryStatsResponse(
        total_calls=total_calls or 0,
        completed_calls=completed_calls or 0,
        total_action_items=int(agg[0] or 0),
        avg_speaking_speed=round(float(agg[1]), 1) if agg[1] else None,
        avg_duration_seconds=round(float(agg[2]), 1) if agg[2] else None,
    )
