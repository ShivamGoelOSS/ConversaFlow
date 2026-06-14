"""
workers/transcription/worker.py

Transcription Worker — bridges audio files to text.

Pipeline:
  [Kafka: audio_jobs] → faster-whisper → [PostgreSQL: transcripts] → [Kafka: transcript_jobs]

Flow:
  1. Consumer polls `audio_jobs` topic
  2. For each message: update call status → transcribing
  3. Run faster-whisper on the audio file
  4. Save transcript text to `transcripts` table
  5. Compute word count; save to `analytics` table (partial)
  6. Update call status → transcribed
  7. Publish TranscriptJobMessage to `transcript_jobs`

Why faster-whisper instead of openai-whisper?
  - Installs cleanly on all pip versions (no setup.py / pkg_resources issues)
  - 4x faster on CPU (uses CTranslate2 + int8 quantization)
  - Same model sizes: tiny, base, small, medium, large-v3
  - Same accuracy as the original
"""

import json
import logging
import os
import sys
import time

from faster_whisper import WhisperModel
from confluent_kafka import Consumer, Producer, KafkaError, KafkaException

# ── Make shared/ importable ────────────────────────────────────────────────────
sys.path.insert(0, "/app")

from shared.database import SessionLocal, create_tables
from shared.models import Call, CallStatus, Transcript, Analytics
from shared.schemas import AudioJobMessage, TranscriptJobMessage

# ── Logging ────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("transcription-worker")

# ── Config from environment ────────────────────────────────────────────────────
KAFKA_BOOTSTRAP  = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_IN         = os.environ.get("TOPIC_AUDIO_JOBS",       "audio_jobs")
TOPIC_OUT        = os.environ.get("TOPIC_TRANSCRIPT_JOBS",  "transcript_jobs")
WHISPER_MODEL    = os.environ.get("WHISPER_MODEL",          "base")
CONSUMER_GROUP   = "transcription-workers"


def delivery_report(err, msg):
    if err:
        logger.error("Kafka delivery failed: %s", err)
    else:
        logger.debug("Delivered to %s [%d]", msg.topic(), msg.partition())


def load_whisper_model():
    """
    Load faster-whisper model.
    - device="cpu"  → works without a GPU
    - compute_type="int8" → 4x faster on CPU, minimal accuracy loss
    - Downloads model on first run (~140MB for 'base'), then caches it
    """
    logger.info("Loading faster-whisper model: %s ...", WHISPER_MODEL)
    model = WhisperModel(
        WHISPER_MODEL,
        device="cpu",
        compute_type="int8",
    )
    logger.info("Whisper model loaded.")
    return model


def wait_for_kafka():
    """Poll until Kafka is reachable. Workers start before Kafka is fully ready."""
    from confluent_kafka.admin import AdminClient
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    for attempt in range(30):
        try:
            meta = admin.list_topics(timeout=5)
            logger.info("Kafka reachable. Topics: %s", list(meta.topics.keys()))
            return
        except Exception as e:
            logger.warning("Kafka not ready (attempt %d/30): %s", attempt + 1, e)
            time.sleep(5)
    raise RuntimeError("Could not connect to Kafka after 30 attempts")


def transcribe_audio(model: WhisperModel, file_path: str) -> dict:
    """
    Run faster-whisper on the audio file.

    Returns:
        dict with 'text' (full transcript) and 'duration' (seconds)
    """
    logger.info("Transcribing: %s", file_path)

    # transcribe() returns a generator of segments + audio info
    segments, info = model.transcribe(file_path, beam_size=5)

    # Collect all segment texts (generator — must be iterated)
    full_text = " ".join(segment.text.strip() for segment in segments)
    duration   = info.duration  # total audio duration in seconds

    logger.info("Transcription complete: %.1fs audio, %d words", duration, len(full_text.split()))
    return {
        "text":     full_text,
        "duration": duration,
    }


def process_message(msg_value: dict, model: WhisperModel, producer: Producer) -> None:
    """Process a single audio_jobs message end-to-end."""
    job = AudioJobMessage(**msg_value)
    logger.info("Processing call_id=%d file=%s", job.call_id, job.file_path)

    db = SessionLocal()
    try:
        # ── Fetch call record ──────────────────────────────────────────────
        call = db.query(Call).filter(Call.id == job.call_id).first()
        if not call:
            logger.error("Call %d not found in DB — skipping", job.call_id)
            return

        # ── Update status → transcribing ───────────────────────────────────
        call.status = CallStatus.transcribing
        db.commit()

        # ── Run Whisper ────────────────────────────────────────────────────
        result     = transcribe_audio(model, job.file_path)
        text       = result["text"]
        duration   = result["duration"]
        word_count = len(text.split())

        logger.info(
            "Transcript ready: call_id=%d words=%d duration=%.1fs",
            job.call_id, word_count, duration
        )

        # ── Save transcript to DB ──────────────────────────────────────────
        transcript = Transcript(
            call_id=job.call_id,
            transcript_text=text,
            word_count=word_count,
        )
        db.add(transcript)

        # ── Save partial analytics (duration + word count + speaking speed) ─
        speaking_speed = round((word_count / duration) * 60, 1) if duration > 0 else None
        analytics = Analytics(
            call_id=job.call_id,
            duration_seconds=duration,
            word_count=word_count,
            speaking_speed_wpm=speaking_speed,
        )
        db.add(analytics)

        # ── Update call ────────────────────────────────────────────────────
        call.duration = duration
        call.status   = CallStatus.transcribed
        db.commit()

        # ── Publish to transcript_jobs ─────────────────────────────────────
        out_msg = TranscriptJobMessage(
            call_id=job.call_id,
            transcript_text=text,
            word_count=word_count,
        )
        producer.produce(
            topic=TOPIC_OUT,
            value=json.dumps(out_msg.model_dump()).encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)
        logger.info("Published to transcript_jobs for call_id=%d", job.call_id)

    except Exception as e:
        logger.exception("Failed to process call_id=%d: %s", job.call_id, e)
        try:
            call.status = CallStatus.failed
            db.commit()
        except Exception:
            pass
    finally:
        db.close()


def run():
    """Main worker loop."""
    logger.info("Transcription worker starting...")
    wait_for_kafka()
    create_tables()

    model = load_whisper_model()

    consumer = Consumer({
        "bootstrap.servers":  KAFKA_BOOTSTRAP,
        "group.id":           CONSUMER_GROUP,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([TOPIC_IN])

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "retries": 3,
    })

    logger.info("Subscribed to topic: %s", TOPIC_IN)

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug("EOF reached for partition %d", msg.partition())
                else:
                    raise KafkaException(msg.error())
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))
                process_message(payload, model, producer)
            except json.JSONDecodeError as e:
                logger.error("Bad JSON in message: %s", e)

    except KeyboardInterrupt:
        logger.info("Worker stopped by user.")
    finally:
        consumer.close()
        producer.flush()
        logger.info("Worker shut down cleanly.")


if __name__ == "__main__":
    run()
