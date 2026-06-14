"""
workers/analysis/worker.py

AI Analysis Worker — turns transcripts into structured intelligence.

Pipeline:
  [Kafka: transcript_jobs] → Gemini API → [PostgreSQL: analysis + analytics]

Flow:
  1. Consumer polls `transcript_jobs` topic
  2. For each message: update call status → analyzing
  3. Build a structured prompt → call Gemini API
  4. Parse JSON response: summary, action_items[], topics[]
  5. Save to `analysis` table
  6. Update `analytics` table with action_item_count
  7. Update call status → completed
"""

import json
import logging
import os
import sys
import time

import google.generativeai as genai
from confluent_kafka import Consumer, KafkaError, KafkaException

# ── Make shared/ importable ────────────────────────────────────────────────────
sys.path.insert(0, "/app")

from shared.database import SessionLocal, create_tables
from shared.models import Call, CallStatus, Analysis, Analytics
from shared.schemas import TranscriptJobMessage

# ── Logging ────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("analysis-worker")

# ── Config ─────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_IN        = os.environ.get("TOPIC_TRANSCRIPT_JOBS",  "transcript_jobs")
GEMINI_API_KEY  = os.environ.get("GEMINI_API_KEY", "")
CONSUMER_GROUP  = "analysis-workers"

# ── Prompt Template ────────────────────────────────────────────────────────────
ANALYSIS_PROMPT = """You are an expert business analyst reviewing a conversation transcript.

Analyze the following transcript and respond with ONLY a valid JSON object (no markdown, no explanation) in this exact format:

{{
  "summary": "2-3 sentence summary of the conversation",
  "action_items": [
    "Action item 1 (specific, assignable)",
    "Action item 2"
  ],
  "topics": [
    "topic1",
    "topic2"
  ]
}}

Rules:
- summary: concise, 2-3 sentences max
- action_items: concrete tasks that came out of the conversation. Empty list [] if none.
- topics: 3-7 short topic tags (e.g. "product roadmap", "budget", "hiring"). lowercase.

Transcript:
\"\"\"
{transcript}
\"\"\"
"""


def wait_for_kafka():
    from confluent_kafka.admin import AdminClient
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    for attempt in range(30):
        try:
            admin.list_topics(timeout=5)
            logger.info("Kafka reachable.")
            return
        except Exception as e:
            logger.warning("Kafka not ready (attempt %d/30): %s", attempt + 1, e)
            time.sleep(5)
    raise RuntimeError("Could not connect to Kafka after 30 attempts")


def setup_gemini():
    """Configure the Gemini client."""
    if not GEMINI_API_KEY:
        raise ValueError("GEMINI_API_KEY environment variable is not set!")
    genai.configure(api_key=GEMINI_API_KEY)
    model = genai.GenerativeModel("gemini-3.5-flash")
    logger.info("Gemini client configured (model: gemini-3.5-flash)")
    return model


def call_gemini(model, transcript_text: str) -> dict:
    """
    Send transcript to Gemini and parse the structured JSON response.

    Returns:
        dict with keys: summary, action_items, topics
    """
    prompt = ANALYSIS_PROMPT.format(transcript=transcript_text)

    response = model.generate_content(
        prompt,
        generation_config=genai.GenerationConfig(
            temperature=0.3,      # lower = more consistent/factual
            max_output_tokens=1024,
        ),
    )

    raw = response.text.strip()

    # Strip markdown code fences if Gemini adds them despite instructions
    if raw.startswith("```"):
        raw = raw.split("```")[1]
        if raw.startswith("json"):
            raw = raw[4:]
        raw = raw.strip()

    result = json.loads(raw)
    logger.debug("Gemini response: %s", result)
    return result


def process_message(msg_value: dict, gemini_model) -> None:
    """Process a single transcript_jobs message end-to-end."""
    job = TranscriptJobMessage(**msg_value)
    logger.info("Analyzing call_id=%d (word_count=%d)", job.call_id, job.word_count)

    db = SessionLocal()
    try:
        # ── Fetch call ─────────────────────────────────────────────────────
        call = db.query(Call).filter(Call.id == job.call_id).first()
        if not call:
            logger.error("Call %d not found — skipping", job.call_id)
            return

        # ── Update status → analyzing ──────────────────────────────────────
        call.status = CallStatus.analyzing
        db.commit()

        # ── Call Gemini ────────────────────────────────────────────────────
        result = call_gemini(gemini_model, job.transcript_text)

        summary      = result.get("summary", "")
        action_items = result.get("action_items", [])
        topics       = result.get("topics", [])

        logger.info(
            "Gemini analysis done: call_id=%d actions=%d topics=%d",
            job.call_id, len(action_items), len(topics)
        )

        # ── Save Analysis ──────────────────────────────────────────────────
        analysis = Analysis(
            call_id=job.call_id,
            summary=summary,
            action_items=action_items,
            topics=topics,
        )
        db.add(analysis)

        # ── Update Analytics with action_item_count ────────────────────────
        analytics = db.query(Analytics).filter(Analytics.call_id == job.call_id).first()
        if analytics:
            analytics.action_item_count = len(action_items)
        else:
            # Analytics row doesn't exist yet — create it
            analytics = Analytics(
                call_id=job.call_id,
                word_count=job.word_count,
                action_item_count=len(action_items),
            )
            db.add(analytics)

        # ── Update call status → completed ─────────────────────────────────
        call.status = CallStatus.completed
        db.commit()

        logger.info("Call %d fully processed → status=completed", job.call_id)

    except json.JSONDecodeError as e:
        logger.error("Failed to parse Gemini JSON for call_id=%d: %s", job.call_id, e)
        call.status = CallStatus.failed
        db.commit()
    except Exception as e:
        logger.exception("Failed to analyze call_id=%d: %s", job.call_id, e)
        try:
            call.status = CallStatus.failed
            db.commit()
        except Exception:
            pass
    finally:
        db.close()


def run():
    """Main worker loop."""
    logger.info("Analysis worker starting...")
    wait_for_kafka()
    create_tables()

    gemini_model = setup_gemini()

    consumer = Consumer({
        "bootstrap.servers":  KAFKA_BOOTSTRAP,
        "group.id":           CONSUMER_GROUP,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([TOPIC_IN])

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
                process_message(payload, gemini_model)
            except json.JSONDecodeError as e:
                logger.error("Bad JSON in message: %s", e)

    except KeyboardInterrupt:
        logger.info("Worker stopped by user.")
    finally:
        consumer.close()
        logger.info("Analysis worker shut down cleanly.")


if __name__ == "__main__":
    run()
