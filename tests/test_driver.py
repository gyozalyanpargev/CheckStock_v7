import os
import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from app import service as svc
from app.models import Operation, Product, Shipment, Stock, Warehouse
from app.pg_driver import DmaStorageDriver, _checksums, _ensure_schema, _make_sqlite


def attach_sqlite_archive(driver, archive_path):
    driver.pg_engine = _make_sqlite(str(archive_path))
    driver.PgSession = sessionmaker(driver.pg_engine, expire_on_commit=False)
    driver._pg_ready = lambda: (True, "OK")


@pytest.fixture()
def dma(tmp_path):
    buf_file = str(tmp_path / "op_buffer.db")
    vault_file = str(tmp_path / "vault_storage.db")
    drv = DmaStorageDriver(buffer_path=buf_file)
    if drv.pg_engine is not None:
        drv.pg_engine.dispose()
    drv.pg_engine = _make_sqlite(vault_file)
    drv.PgSession = sessionmaker(drv.pg_engine, expire_on_commit=False)
    drv._pg_ready = lambda: (True, "OK")
    try:
        yield drv, buf_file
    finally:
        if drv.FbSession is not None:
            drv.shutdown()
        if drv.pg_engine is not None:
            drv.pg_engine.dispose()


def test_sqlite_remains_operational_when_postgres_is_unavailable(tmp_path):
    local_path = tmp_path / "checkstock.db"
    driver = DmaStorageDriver(buffer_path=str(local_path))
    driver.pg_engine = None
    driver.PgSession = None
    driver.boot()

    with driver.session() as db:
        warehouse = svc.create_warehouse(db, "Север")
        svc.receipt(db, warehouse.id, "SKU-101", 7, "Поставщик", "Органайзер", "FBS")

    assert driver._pending_ops_count() == 3
    assert driver.shutdown() is False
    assert local_path.exists()

    restarted = DmaStorageDriver(buffer_path=str(local_path))
    restarted.pg_engine = None
    restarted.PgSession = None
    restarted.boot()
    with restarted.session() as db:
        assert db.execute(select(Warehouse.name)).scalar_one() == "Север"
        assert db.execute(select(Stock.physical)).scalar_one() == 7
        assert db.execute(select(func.count()).select_from(Operation)).scalar_one() == 3
    assert restarted._pending_ops_count() == 3
    restarted.shutdown()


def test_full_sqlite_snapshot_is_mirrored_and_local_journal_is_kept(tmp_path):
    local_path = tmp_path / "checkstock.db"
    archive_path = tmp_path / "archive.db"
    driver = DmaStorageDriver(buffer_path=str(local_path))
    attach_sqlite_archive(driver, archive_path)
    driver.boot()

    with driver.session() as db:
        north = svc.create_warehouse(db, "Север")
        south = svc.create_warehouse(db, "Юг")
        svc.receipt(db, north.id, "SKU-101", 20, "Поставщик", "Органайзер", "FBO+FBS")
        svc.send(db, "TRANSFER", north.id, "SKU-101", 5, south.id)
        svc.reserve_fbs(db, north.id, "SKU-101", 3)

    assert driver._pending_ops_count() == 6
    assert driver.flush_and_verify() is True
    assert driver._pending_ops_count() == 0
    assert local_path.exists()

    with driver.FbSession() as local, driver.PgSession() as archive:
        assert _checksums(local) == (15, 3, 2)
        assert _checksums(archive) == (15, 3, 2)
        assert local.execute(select(func.count()).select_from(Operation)).scalar_one() == 6
        assert archive.execute(select(func.count()).select_from(Operation)).scalar_one() == 6
        assert all(local.execute(select(Operation.synced_at)).scalars().all())

    assert driver.shutdown() is True
    assert local_path.exists()


def test_crash_recovery_boot_branch_a_and_sos(dma, monkeypatch):
    drv, buf_file = dma
    drv.boot()
    assert drv.state == "S2_BUFFER_ACTIVE"
    assert drv._pending_ops_count() == 0

    drv._pg_ready = lambda: (False, "Connection refused")
    with drv.session() as db:
        w = svc.create_warehouse(db, "Восток")
        svc.receipt(db, w.id, "SKU-202", 12, "Завод", "Коробка", "FBS")

    assert drv.flush_and_verify() is False
    assert drv.state == "S3_PG_UNAVAILABLE"
    assert drv._pending_ops_count() == 3

    monkeypatch.setattr("app.pg_driver.SOS_MAX_PENDING_OPS", 2)
    sos = drv.sos_alert()
    assert sos is not None
    assert sos["level"] == "CRITICAL_SOS"
    assert sos["pending_ops"] == 3

    drv._pg_ready = lambda: (True, "OK")
    drv.boot()
    assert drv.state == "S2_BUFFER_ACTIVE"
    assert drv._pending_ops_count() == 0
    with drv.PgSession() as pg:
        assert _checksums(pg) == (12, 0, 0)

    assert drv.shutdown() is True
    assert os.path.isfile(buf_file)


def test_retry_after_archive_commit_is_idempotent(tmp_path):
    local_path = tmp_path / "checkstock.db"
    archive_path = tmp_path / "archive.db"
    driver = DmaStorageDriver(buffer_path=str(local_path))
    attach_sqlite_archive(driver, archive_path)
    driver.boot()

    with driver.session() as db:
        wh = svc.create_warehouse(db, "Юг")
        svc.receipt(db, wh.id, "SKU-202", 12, "Завод", "Коробка", "FBS")

    original_factory = driver.FbSession
    calls = {"count": 0}

    def fail_local_ack_once(*args, **kwargs):
        calls["count"] += 1
        if calls["count"] == 2:
            raise RuntimeError("simulated crash after archive commit")
        return original_factory(*args, **kwargs)

    driver.FbSession = fail_local_ack_once
    assert driver.flush_and_verify() is False
    driver.FbSession = original_factory

    assert driver.flush_and_verify() is True
    assert driver._pending_ops_count() == 0
    with driver.PgSession() as archive:
        assert archive.execute(select(Stock.physical)).scalar_one() == 12
        assert archive.execute(select(func.count()).select_from(Operation)).scalar_one() == 3
        assert archive.execute(select(func.count()).select_from(Product)).scalar_one() == 1
    driver.shutdown()


def test_new_empty_local_recovers_nonempty_archive(tmp_path):
    local_path = tmp_path / "new-local.db"
    archive_path = tmp_path / "archive.db"
    archive = _make_sqlite(str(archive_path))
    _ensure_schema(archive)
    ArchiveSession = sessionmaker(archive, expire_on_commit=False)
    with ArchiveSession() as db:
        wh = svc.create_warehouse(db, "Восток")
        svc.receipt(db, wh.id, "SKU-303", 9, "Завод", "Ящик", "FBO")
        db.commit()

    driver = DmaStorageDriver(buffer_path=str(local_path))
    driver.pg_engine = archive
    driver.PgSession = ArchiveSession
    driver._pg_ready = lambda: (True, "OK")
    driver.boot()

    with driver.FbSession() as local:
        assert local.execute(select(Warehouse.name)).scalar_one() == "Восток"
        assert local.execute(select(Stock.physical)).scalar_one() == 9
    assert driver._pending_ops_count() == 0
    driver.shutdown()


def test_offline_first_run_conflict_preserves_both_databases(tmp_path):
    local_path = tmp_path / "local.db"
    archive_path = tmp_path / "archive.db"
    driver = DmaStorageDriver(buffer_path=str(local_path))
    driver.pg_engine = None
    driver.PgSession = None
    driver.boot()
    with driver.session() as db:
        wh = svc.create_warehouse(db, "Локальный")
        svc.receipt(db, wh.id, "SKU-LOCAL", 2, "Поставщик", "Локальный товар", "FBS")

    archive = _make_sqlite(str(archive_path))
    _ensure_schema(archive)
    ArchiveSession = sessionmaker(archive, expire_on_commit=False)
    with ArchiveSession() as db:
        wh = svc.create_warehouse(db, "Архивный")
        svc.receipt(db, wh.id, "SKU-ARCH", 4, "Поставщик", "Архивный товар", "FBO")
        db.commit()

    driver.pg_engine = archive
    driver.PgSession = ArchiveSession
    driver._pg_ready = lambda: (True, "OK")
    assert driver.flush_and_verify() is False
    assert driver.state == "S5_ARCHIVE_CONFLICT"
    with driver.FbSession() as local, ArchiveSession() as remote:
        assert local.execute(select(Warehouse.name)).scalar_one() == "Локальный"
        assert remote.execute(select(Warehouse.name)).scalar_one() == "Архивный"
    assert local_path.exists()
    driver.shutdown()


def test_default_sqlite_engine_is_shared_with_dma(tmp_path, monkeypatch):
    import app.pg_driver as dma_module

    sqlite_path = tmp_path / "canonical.db"
    shared_engine = _make_sqlite(str(sqlite_path))
    monkeypatch.setattr(dma_module, "SQLITE_DB_PATH", str(sqlite_path))
    monkeypatch.setattr(dma_module, "BUFFER_DB_PATH", str(sqlite_path))
    monkeypatch.setattr(dma_module, "DEFAULT_SQLITE_ENGINE", shared_engine)

    driver = DmaStorageDriver()
    driver.pg_engine = None
    driver.PgSession = None
    driver.boot()
    assert driver.fb_engine is shared_engine

    with driver.session() as db:
        svc.create_warehouse(db, "Единая база")

    assert driver.shutdown() is False
    assert sqlite_path.exists()
