"""
shared/database.py

SQLAlchemy engine + session factory.
All services import from here.
"""

import os
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, DeclarativeBase

DATABASE_URL = os.environ["DATABASE_URL"]

# Create the engine (connect_args only needed for SQLite)
engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,   # checks connection liveness before using it
    pool_size=5,
    max_overflow=10,
)

# Session factory — call SessionLocal() to get a session
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class Base(DeclarativeBase):
    """Base class for all ORM models."""
    pass


def get_db():
    """
    FastAPI dependency: yields a DB session per request, always closes it.

    Usage in a route:
        def my_route(db: Session = Depends(get_db)):
            ...
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def create_tables():
    """Create all tables defined in models. Called on app startup."""
    # Import models so SQLAlchemy knows about them before create_all
    from shared import models  # noqa: F401

    # checkfirst=True on each table prevents errors if the DB already has
    # tables or enum types from a previous run (e.g. after `docker compose down`
    # without -v, or when hot-reloading in dev).
    Base.metadata.create_all(bind=engine, checkfirst=True)
