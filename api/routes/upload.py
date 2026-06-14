"""
api/routes/upload.py

POST /upload — accept an audio file, store it, kick off Kafka processing.
"""

import os
import shutil
import logging
from pathlib import Path

from fastapi import APIRouter, Depends, File, UploadFile, HTTPException
from sqlalchemy.orm import Session

from shared.database import get_db
from shared.models import Call, CallStatus
from shared.schemas import AudioJobMessage, CallResponse
from api.kafka_producer import publish

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/upload", tags=["Upload"])

UPLOAD_DIR = Path(os.environ.get("UPLOAD_DIR", "/app/uploads"))
ALLOWED_EXTENSIONS = {".mp3", ".wav", ".m4a", ".ogg"}
MAX_FILE_SIZE_MB = 100


@router.post("", response_model=CallResponse, status_code=201)
async def upload_audio(
    file: UploadFile = File(..., description="Audio file (.mp3, .wav, .m4a, .ogg)"),
    db: Session = Depends(get_db),
):
    """
    Upload an audio file for transcription and analysis.

    Steps:
      1. Validate file extension
      2. Save file to disk (uploads/ volume)
      3. Create a `calls` row in PostgreSQL with status=uploaded
      4. Publish an AudioJobMessage to the `audio_jobs` Kafka topic
      5. Return the call record
    """
    # ── 1. Validate extension ──────────────────────────────────────────────
    suffix = Path(file.filename).suffix.lower()
    if suffix not in ALLOWED_EXTENSIONS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported file type '{suffix}'. Allowed: {ALLOWED_EXTENSIONS}",
        )

    # ── 2. Save file ───────────────────────────────────────────────────────
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    dest_path = UPLOAD_DIR / file.filename

    # If a file with the same name exists, add a numeric suffix
    counter = 1
    while dest_path.exists():
        stem   = Path(file.filename).stem
        dest_path = UPLOAD_DIR / f"{stem}_{counter}{suffix}"
        counter += 1

    with dest_path.open("wb") as buffer:
        shutil.copyfileobj(file.file, buffer)

    file_size_mb = dest_path.stat().st_size / (1024 * 1024)
    if file_size_mb > MAX_FILE_SIZE_MB:
        dest_path.unlink()
        raise HTTPException(
            status_code=413,
            detail=f"File too large ({file_size_mb:.1f} MB). Max: {MAX_FILE_SIZE_MB} MB",
        )

    logger.info("Saved upload: %s (%.2f MB)", dest_path, file_size_mb)

    # ── 3. Create DB record ────────────────────────────────────────────────
    call = Call(
        filename=dest_path.name,
        file_path=str(dest_path),
        status=CallStatus.uploaded,
    )
    db.add(call)
    db.commit()
    db.refresh(call)

    logger.info("Created call record id=%d filename=%s", call.id, call.filename)

    # ── 4. Publish to Kafka ────────────────────────────────────────────────
    topic = os.environ.get("TOPIC_AUDIO_JOBS", "audio_jobs")
    message = AudioJobMessage(
        call_id=call.id,
        file_path=str(dest_path),
        filename=call.filename,
    )
    publish(topic, message.model_dump())

    # ── 5. Return response ─────────────────────────────────────────────────
    return call
