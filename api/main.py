"""
api/main.py

FastAPI application entry point.

On startup:
  - Creates all DB tables (idempotent — won't drop existing data)

Routes:
  POST /upload              → upload audio, kick off pipeline
  GET  /calls               → list all calls
  GET  /calls/{id}          → call detail + transcript + analysis
  GET  /calls/{id}/analytics → per-call metrics
  GET  /analytics/summary   → aggregate stats
  GET  /health              → service health check
"""

import logging
import sys
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from shared.database import create_tables
from api.routes.upload import router as upload_router
from api.routes.calls import router as calls_router, analytics_router

# ── Logging ────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)


# ── Lifespan (startup / shutdown) ─────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Code before `yield` runs on startup.
    Code after `yield` runs on shutdown.
    """
    logger.info("Starting ConversaFlow API...")
    create_tables()   # create DB tables if they don't exist
    logger.info("Database tables ready.")
    yield
    logger.info("ConversaFlow API shutting down.")


# ── App ────────────────────────────────────────────────────────────────────────
app = FastAPI(
    title="ConversaFlow API",
    description=(
        "AI Conversation Intelligence Platform — upload audio, get transcripts, "
        "summaries, action items, and analytics."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

# CORS — allow all origins in dev (restrict in production)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── Routers ────────────────────────────────────────────────────────────────────
app.include_router(upload_router)
app.include_router(calls_router)
app.include_router(analytics_router)


# ── Health Check ──────────────────────────────────────────────────────────────
@app.get("/health", tags=["Health"])
def health():
    """Simple liveness check — returns OK if the process is alive."""
    return {"status": "ok", "service": "conversaflow-api"}


@app.get("/", tags=["Health"])
def root():
    """Redirect hint to Swagger docs."""
    return {
        "message": "ConversaFlow API is running",
        "docs": "/docs",
        "health": "/health",
    }
