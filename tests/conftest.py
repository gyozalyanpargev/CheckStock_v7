import os
import tempfile
from pathlib import Path

_TEST_DIR = Path(tempfile.mkdtemp(prefix="checkstock_pytest")).resolve()
_TEST_DB = (_TEST_DIR / "checkstock_test.db").resolve()
os.environ["SQLITE_DB_PATH"] = str(_TEST_DB)
os.environ["BUFFER_DB_PATH"] = str(_TEST_DB)
os.environ["PRIMARY_PG_URL"] = ""
os.environ.pop("DATABASE_URL", None)


def pytest_collection_finish(session):
    import app.db as app_db
    import app.pg_driver as dma
    production_db = (Path(__file__).resolve().parent / "checkstock.db").resolve()
    if _TEST_DB == production_db:
        raise RuntimeError("UNSAFE: pytest points to production checkstock.db")
    if Path(app_db.SQLITE_DB_PATH).resolve() != _TEST_DB:
        raise RuntimeError("UNSAFE: app.db is not using temporary SQLite")
    if Path(dma.BUFFER_DB_PATH).resolve() != _TEST_DB:
        raise RuntimeError("UNSAFE: DMA is not using temporary SQLite")
    if dma.PRIMARY_PG_URL:
        raise RuntimeError("UNSAFE: real PostgreSQL is enabled in pytest")


def pytest_report_header(config):
    return "CheckStock test isolation: temporary SQLite only; PostgreSQL disabled"
