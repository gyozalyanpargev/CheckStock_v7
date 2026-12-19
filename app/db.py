"""Database metadata and the canonical local SQLite database.

SQLite is the operational source of truth. PostgreSQL is configured separately
as an archive/replica through PRIMARY_PG_URL; DATABASE_URL must not switch the
application away from its local SQLite work database.
"""
from __future__ import annotations

import os
from pathlib import Path

from sqlalchemy import create_engine, event
from sqlalchemy.orm import DeclarativeBase, sessionmaker
from sqlalchemy.pool import NullPool


def _sqlite_url(path: str) -> str:
    absolute = Path(path).expanduser().resolve().as_posix()
    return f"sqlite:///{absolute}"


def make_sqlite_engine(path: str):
    """Create a short-lived-connection SQLite engine safe for Windows file use."""
    engine = create_engine(
        _sqlite_url(path),
        future=True,
        connect_args={"check_same_thread": False, "timeout": 10},
        poolclass=NullPool,
    )

    @event.listens_for(engine, "connect")
    def _set_sqlite_pragmas(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.execute("PRAGMA busy_timeout=10000")
        finally:
            cursor.close()

    return engine


# BUFFER_DB_PATH remains an alias for installations using the previous name.
SQLITE_DB_PATH = (
    os.getenv("SQLITE_DB_PATH")
    or os.getenv("BUFFER_DB_PATH")
    or "checkstock.db"
)


class Base(DeclarativeBase):
    pass


# There is one canonical default engine. The DMA driver reuses it rather than
# opening a second independent handle pool to the same checkstock.db file.
engine = make_sqlite_engine(SQLITE_DB_PATH)
SessionLocal = sessionmaker(engine, expire_on_commit=False)
