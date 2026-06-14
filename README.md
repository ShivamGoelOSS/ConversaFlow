# ConversaFlow — AI Conversation Intelligence Platform

An event-driven backend platform that transcribes audio files and generates AI-powered summaries, action items, and analytics — built with FastAPI, Kafka, Whisper, Gemini, and PostgreSQL.

```
Audio Upload → FastAPI → Kafka → Whisper Worker → Kafka → Gemini Worker → PostgreSQL → Analytics API
```

---

## Quick Start

📝 **Looking for interview prep?** Check out the comprehensive [Interview & Tech Guide](INTERVIEW_PREP.md) explaining all technologies and architectural decisions in depth.

### 1. Prerequisites

- [Docker](https://docs.docker.com/get-docker/) + Docker Compose
- A free [Gemini API key](https://aistudio.google.com/app/apikey)

### 2. Configure environment

```bash
cp .env.example .env
# Edit .env and set your GEMINI_API_KEY
```

### 3. Start everything

```bash
make up
```

This builds all Docker images and starts:
- **PostgreSQL** on port `5432`
- **Kafka + Zookeeper** on port `9092`
- **API** on port `8000` → http://localhost:8000/docs
- **Transcription Worker** (Whisper)
- **Analysis Worker** (Gemini)

### 4. Upload an audio file

```bash
curl -X POST http://localhost:8000/upload \
  -F "file=@/path/to/your/audio.mp3"
```

Or open **http://localhost:8000/docs** and use the Swagger UI.

### 5. Watch it process

```bash
# Watch all logs
make logs

# Watch only the transcription worker
make logs-transcription

# Watch Kafka messages flow
make kafka-consume-audio
make kafka-consume-transcripts
```

### 6. Get results

```bash
# List all calls
curl http://localhost:8000/calls

# Get full detail (transcript + analysis + analytics)
curl http://localhost:8000/calls/1

# Get aggregate analytics
curl http://localhost:8000/analytics/summary
```

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        Client                               │
└──────────────────────────┬──────────────────────────────────┘
                           │ POST /upload (.mp3 / .wav)
                           ▼
┌─────────────────────────────────────────────────────────────┐
│                    FastAPI Service                          │
│  • Validates & stores audio file                           │
│  • Creates `calls` row (status=uploaded)                   │
│  • Publishes → audio_jobs topic                            │
└──────────────────────────┬──────────────────────────────────┘
                           │
                    ┌──────▼──────┐
                    │    Kafka    │
                    │ audio_jobs  │
                    └──────┬──────┘
                           │
┌──────────────────────────▼──────────────────────────────────┐
│               Transcription Worker (Whisper)                │
│  • Runs faster-whisper on audio file                       │
│  • Saves transcript → PostgreSQL                           │
│  • Publishes → transcript_jobs topic                       │
└──────────────────────────┬──────────────────────────────────┘
                           │
                    ┌──────▼──────────┐
                    │     Kafka       │
                    │ transcript_jobs │
                    └──────┬──────────┘
                           │
┌──────────────────────────▼──────────────────────────────────┐
│               AI Analysis Worker (Gemini)                   │
│  • Sends transcript to Gemini 3.5 Flash                    │
│  • Parses: summary, action_items[], topics[]               │
│  • Saves analysis + analytics → PostgreSQL                 │
│  • Updates call status → completed                         │
└──────────────────────────┬──────────────────────────────────┘
                           │
┌──────────────────────────▼──────────────────────────────────┐
│                      PostgreSQL                             │
│  calls │ transcripts │ analysis │ analytics                │
└─────────────────────────────────────────────────────────────┘
```

---

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/upload` | Upload audio file |
| `GET` | `/calls` | List all calls |
| `GET` | `/calls/{id}` | Full detail (transcript + analysis) |
| `GET` | `/calls/{id}/analytics` | Per-call metrics |
| `GET` | `/analytics/summary` | Aggregate stats |
| `GET` | `/health` | Health check |
| `GET` | `/docs` | Swagger UI |

---

## Project Structure

```
ConversaFlow/
├── docker-compose.yml       # All services
├── Makefile                 # Developer shortcuts
├── .env.example             # Config template
│
├── shared/                  # Shared across all services
│   ├── database.py          # SQLAlchemy engine + session
│   ├── models.py            # ORM models (calls, transcripts, analysis, analytics)
│   └── schemas.py           # Pydantic schemas (Kafka + API)
│
├── api/                     # FastAPI service
│   ├── main.py              # App entry point
│   ├── kafka_producer.py    # Singleton Kafka producer
│   └── routes/
│       ├── upload.py        # POST /upload
│       └── calls.py         # GET /calls, /analytics
│
├── workers/
│   ├── transcription/
│   │   └── worker.py        # Whisper consumer
│   └── analysis/
│       └── worker.py        # Gemini consumer
│
└── scripts/
    └── init_topics.py       # Manual Kafka topic creation
```

---

## Makefile Commands

```bash
make up                    # Start all services
make down                  # Stop all services
make logs                  # Tail all logs
make logs-api              # Tail API logs
make logs-transcription    # Tail transcription worker logs
make logs-analysis         # Tail analysis worker logs
make ps                    # Container status
make clean                 # Remove containers + volumes
make reset                 # Clean + rebuild
make shell-api             # Shell into API container
make shell-postgres        # psql into Postgres
make kafka-topics          # List Kafka topics
make kafka-consume-audio   # Watch audio_jobs messages
make kafka-consume-transcripts  # Watch transcript_jobs messages
```

---

## Database Schema

```sql
calls        (id, filename, file_path, duration, status, uploaded_at, updated_at)
transcripts  (id, call_id, transcript_text, word_count, created_at)
analysis     (id, call_id, summary, action_items JSON, topics JSON, created_at)
analytics    (id, call_id, duration_seconds, word_count, speaking_speed_wpm, action_item_count, created_at)
```

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| API | FastAPI 0.111, Python 3.11 |
| Message Queue | Apache Kafka (Confluent 7.5) |
| Transcription | faster-whisper (`base` model) |
| AI Analysis | Google Gemini 3.5 Flash |
| Database | PostgreSQL 15 |
| Infrastructure | Docker, Docker Compose |

---

## Resume Bullets

> Built an event-driven AI conversation intelligence platform using FastAPI, Kafka, PostgreSQL, Docker, and Whisper, automating transcription and conversational analysis workflows.

> Designed asynchronous processing pipelines with Kafka producers and consumers, reducing coupling between transcription and AI analysis services.

> Implemented scalable backend APIs and data models to manage audio processing, transcript generation, and conversational analytics.
