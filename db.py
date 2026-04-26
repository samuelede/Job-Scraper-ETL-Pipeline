"""
db.py — Database connection, ORM model, and session management.

Reads all credentials from environment variables (loaded via python-dotenv).
Supports PostgreSQL and SQLite (SQLite is the default for local development).

Usage:
    from db import get_session, Job

    with get_session() as session:
        session.add(Job(...))
        session.commit()
"""

import os
import logging
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import (
    Column,
    DateTime,
    Integer,
    String,
    Text,
    UniqueConstraint,
    create_engine,
    event,
    inspect,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

# ---------------------------------------------------------------------------
# Load .env from the same directory as this file (works regardless of where
# Python is invoked from)
# ---------------------------------------------------------------------------
_HERE = Path(__file__).resolve().parent
load_dotenv(_HERE / ".env")

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Build the database URL from environment variables
# ---------------------------------------------------------------------------

def _build_database_url() -> str:
    """
    Construct a SQLAlchemy connection URL.

    Priority:
      1. DB_URL env var — used as-is if set (full override)
      2. DB_TYPE=postgresql — assembled from DB_HOST/PORT/NAME/USER/PASSWORD
      3. Default — SQLite file next to this script (always finds it)
    """
    direct_url = os.getenv("DB_URL")
    if direct_url:
        log.info("Using DB_URL from environment.")
        return direct_url

    db_type = os.getenv("DB_TYPE", "sqlite").lower()

    if db_type in ("postgresql", "postgres"):
        host     = os.environ["DB_HOST"]
        port     = os.getenv("DB_PORT", "5432")
        name     = os.environ["DB_NAME"]
        user     = os.environ["DB_USER"]
        password = os.environ["DB_PASSWORD"]
        return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{name}"

    # SQLite — resolve relative path against the project directory so the
    # file is always created next to db.py regardless of where you run from
    sqlite_filename = os.getenv("DB_SQLITE_PATH", "jobs.db")
    sqlite_path = Path(sqlite_filename)
    if not sqlite_path.is_absolute():
        sqlite_path = _HERE / sqlite_path

    log.info("Using SQLite database at: %s", sqlite_path)
    # Three slashes + absolute path = correct SQLite URL on all platforms
    return f"sqlite:///{sqlite_path}"


# ---------------------------------------------------------------------------
# ORM Base & Job model
# ---------------------------------------------------------------------------

class Base(DeclarativeBase):
    pass


class Job(Base):
    """
    Represents a single job listing scraped from findajob.dwp.gov.uk.
    The `url` column is the natural unique key used for upsert deduplication.
    """
    __tablename__ = "jobs"

    id           = Column(Integer,     primary_key=True, autoincrement=True)
    title        = Column(String(500), nullable=False)
    url          = Column(Text,        nullable=False)
    organisation = Column(String(500), nullable=True)
    company      = Column(String(500), nullable=True)
    location     = Column(String(300), nullable=True)
    salary       = Column(String(300), nullable=True)
    job_type     = Column(String(200), nullable=True)
    closing_date = Column(DateTime,    nullable=True)
    scraped_at   = Column(DateTime,    nullable=False,
                          default=lambda: datetime.now(timezone.utc))

    __table_args__ = (UniqueConstraint("url", name="uq_jobs_url"),)

    def __repr__(self) -> str:
        return f"<Job id={self.id!r} title={self.title!r} location={self.location!r}>"


# ---------------------------------------------------------------------------
# Engine & session factory
# ---------------------------------------------------------------------------

_engine = None
_SessionFactory = None


def _get_engine():
    """Return (and lazily create) the module-level SQLAlchemy engine."""
    global _engine
    if _engine is None:
        url = _build_database_url()

        connect_args = {}
        if url.startswith("sqlite"):
            connect_args["check_same_thread"] = False

        _engine = create_engine(
            url,
            connect_args=connect_args,
            pool_pre_ping=True,
            echo=os.getenv("DB_ECHO", "false").lower() == "true",
        )

        # SQLite pragmas — attached to the real engine (not a throwaway one)
        if url.startswith("sqlite"):
            @event.listens_for(_engine, "connect")
            def set_sqlite_pragmas(dbapi_connection, _):
                cursor = dbapi_connection.cursor()
                cursor.execute("PRAGMA foreign_keys=ON")
                cursor.execute("PRAGMA journal_mode=WAL")
                cursor.close()

        # Create all tables that don't yet exist
        Base.metadata.create_all(_engine)
        log.info("Database engine initialised and schema ensured.")

    return _engine


def _get_session_factory():
    global _SessionFactory
    if _SessionFactory is None:
        _SessionFactory = sessionmaker(bind=_get_engine(), expire_on_commit=False)
    return _SessionFactory


@contextmanager
def get_session() -> Session:
    """
    Yield a SQLAlchemy Session; commit on clean exit, rollback on error.

    Usage:
        with get_session() as session:
            session.add(some_obj)
            session.commit()
    """
    factory = _get_session_factory()
    session: Session = factory()
    try:
        yield session
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


# ---------------------------------------------------------------------------
# Run directly to verify connection and print schema
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    engine = _get_engine()

    # Confirm the table exists and show its columns
    inspector = inspect(engine)
    tables = inspector.get_table_names()

    if not tables:
        print("\n⚠  No tables found — something went wrong with create_all().")
    else:
        print(f"\n✅  Connected successfully.")
        print(f"    Database: {engine.url}")
        print(f"\n    Tables found: {tables}")
        for table in tables:
            cols = inspector.get_columns(table)
            print(f"\n    [{table}]")
            for col in cols:
                nullable = "" if col["nullable"] else " NOT NULL"
                print(f"      {col['name']:20s}  {str(col['type']):20s}{nullable}")

    # Show row count
    with get_session() as session:
        count = session.query(Job).count()
        print(f"\n    Row count in 'jobs': {count}")