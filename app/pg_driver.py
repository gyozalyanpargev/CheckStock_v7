from __future__ import annotations
import hashlib
import json
import os
import shutil
import subprocess
import threading
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from sqlalchemy import create_engine, delete, func, inspect, insert, select, text, update
from sqlalchemy.orm import sessionmaker
from .db import Base, SQLITE_DB_PATH, engine as DEFAULT_SQLITE_ENGINE, make_sqlite_engine
from .models import Operation, Product, Shipment, Stock, StorageState, Warehouse

PRIMARY_PG_URL = os.getenv(
    "PRIMARY_PG_URL",
    "postgresql+psycopg2://cs:cs@localhost:5432/checkstock",
)
# BUFFER_DB_PATH remains an override for installations using the previous name.
BUFFER_DB_PATH = SQLITE_DB_PATH
FLUSH_INTERVAL_SEC = 60  # Единственная периодическая проверка связи и синхронизация.
SOS_MIN_FREE_MB = max(1, int(os.getenv("SOS_MIN_FREE_MB", "50")))
SOS_MAX_PENDING_OPS = max(1, int(os.getenv("SOS_MAX_PENDING_OPS", "5000")))

_SNAPSHOT_MODELS = (
    ("warehouses", Warehouse, ("id",)),
    ("products", Product, ("sku",)),
    ("stock", Stock, ("id",)),
    ("shipments", Shipment, ("id",)),
    ("operations", Operation, ("id",)),
)
_SNAPSHOT_FIELDS = {
    "warehouses": ("id", "name", "archived"),
    "products": ("sku", "name", "channel"),
    "stock": ("id", "warehouse_id", "sku", "physical", "reserved"),
    "shipments": ("id", "kind", "sku", "qty", "from_wh", "to_wh", "status"),
    "operations": ("id", "at", "type", "sku", "qty", "source", "target", "shipment_id", "synced_at"),
}


def _sqlite_url(path: str) -> str:
    absolute = Path(path).expanduser().resolve().as_posix()
    return f"sqlite:///{absolute}"


def _make_sqlite(path: str):
    # Use the same SQLite connection policy as the canonical app engine.
    return make_sqlite_engine(path)


def _make_pg(url: str):
    return create_engine(url, future=True, pool_pre_ping=True, connect_args={"connect_timeout": 3})


def _ensure_schema(eng) -> None:
    """Create current schema and add columns introduced after older DB versions."""
    Base.metadata.create_all(eng)
    product_columns = {column["name"] for column in inspect(eng).get_columns("products")}
    operation_columns = {column["name"] for column in inspect(eng).get_columns("operations")}

    with eng.begin() as connection:
        if "channel" not in product_columns:
            connection.execute(
                text("ALTER TABLE products ADD COLUMN channel VARCHAR(10) NOT NULL DEFAULT ''")
            )
        if "synced_at" not in operation_columns:
            # TIMESTAMP is supported by both SQLite and PostgreSQL. It is nullable
            # so old journal rows are safely treated as not yet archived.
            connection.execute(text("ALTER TABLE operations ADD COLUMN synced_at TIMESTAMP NULL"))


def _to_json_value(value):
    if isinstance(value, datetime):
        return value.isoformat(timespec="microseconds")
    return value


def _snapshot_digest(snapshot: dict) -> str:
    """Hash every mirrored row and field, not just aggregate stock totals."""
    canonical = {}
    for table in _SNAPSHOT_FIELDS:
        canonical[table] = [
            {field: _to_json_value(row.get(field)) for field in _SNAPSHOT_FIELDS[table]}
            for row in snapshot[table]
        ]
    payload = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _read_snapshot(db) -> dict:
    snapshot = {}
    for table, model, order_fields in _SNAPSHOT_MODELS:
        statement = select(model)
        for field in order_fields:
            statement = statement.order_by(getattr(model, field))
        rows = db.execute(statement).scalars().all()
        snapshot[table] = [
            {field: getattr(row, field) for field in _SNAPSHOT_FIELDS[table]}
            for row in rows
        ]
    return snapshot


def _snapshot_is_empty(snapshot: dict) -> bool:
    return all(not snapshot[table] for table in _SNAPSHOT_FIELDS)


def _write_snapshot(db, snapshot: dict) -> None:
    """Replace the target's business data within the caller's transaction."""
    # Delete children before parents to satisfy foreign keys.
    for model in (Operation, Shipment, Stock, Product, Warehouse):
        db.execute(delete(model))

    # Insert parents before children. Explicit IDs keep the archive's IDs exactly
    # aligned with SQLite, so the journal and shipment references remain stable.
    models_by_table = {table: model for table, model, _ in _SNAPSHOT_MODELS}
    for table in ("warehouses", "products", "stock", "shipments", "operations"):
        rows = snapshot[table]
        if rows:
            db.execute(insert(models_by_table[table]), rows)

    if db.bind and db.bind.dialect.name == "postgresql":
        _reset_postgres_sequences(db)


def _reset_postgres_sequences(db) -> None:
    """Keep SERIAL sequences above explicit SQLite IDs copied to PostgreSQL."""
    for table in ("warehouses", "stock", "shipments", "operations"):
        db.execute(
            text(
                f"SELECT setval(pg_get_serial_sequence('{table}', 'id'), "
                f"COALESCE((SELECT MAX(id) FROM {table}), 1), "
                f"EXISTS (SELECT 1 FROM {table}))"
            )
        )


def _checksums(db) -> tuple[int, int, int]:
    """Legacy headline checksums retained for diagnostics and compatibility."""
    physical = int(db.execute(select(func.coalesce(func.sum(Stock.physical), 0))).scalar() or 0)
    reserved = int(db.execute(select(func.coalesce(func.sum(Stock.reserved), 0))).scalar() or 0)
    active = int(
        db.execute(
            select(func.count()).select_from(Shipment).where(
                Shipment.status.in_(("RESERVED", "IN_TRANSIT"))
            )
        ).scalar()
        or 0
    )
    return physical, reserved, active


class DmaStorageDriver:
    """SQLite is primary; PostgreSQL is a transactional archive mirror."""

    def __init__(self, buffer_path: str | None = None):
        self._custom_buf = buffer_path
        self.pg_url = PRIMARY_PG_URL
        self.pg_engine = None
        self.PgSession = None
        self._pg_init_error: str | None = None
        if self.pg_url:
            try:
                self.pg_engine = _make_pg(self.pg_url)
                self.PgSession = sessionmaker(self.pg_engine, expire_on_commit=False)
            except Exception as exc:
                self._pg_init_error = str(exc).splitlines()[0][:160]

        self.fb_engine = None
        self.FbSession = None
        self.state = "S0_INIT"
        self.postgresql_available = False
        self.postgresql_diagnostic = "Проверка ещё не выполнялась"
        self._barrier_lock = threading.RLock()
        self._barrier_active = False
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.last_sync_at: str | None = None
        self.last_diag = "Ожидание запуска"
        self.sync_count = 0
        self.events = deque(maxlen=25)
        self._status_condition = threading.Condition()
        self._status_version = 0

    def _buf_path(self) -> str:
        return self._custom_buf or BUFFER_DB_PATH

    def _trace(self, message: str) -> None:
        self.last_diag = message
        timestamp = datetime.now().strftime("%H:%M:%S")
        self.events.appendleft(f"[{timestamp}] {message}")
        with self._status_condition:
            self._status_version += 1
            self._status_condition.notify_all()

    def wait_for_status_change(self, last_version: int, timeout: float = 15.0) -> int:
        with self._status_condition:
            self._status_condition.wait_for(
                lambda: self._status_version != last_version,
                timeout=timeout
            )
            return self._status_version

    def _open_buffer(self) -> None:
        if self.fb_engine is not None and self.FbSession is not None:
            return
        requested_path = Path(self._buf_path()).expanduser().resolve()
        default_path = Path(SQLITE_DB_PATH).expanduser().resolve()
        # The production app and DMA share ONE engine for checkstock.db.
        # Tests/custom deployments may inject an isolated path and get their own.
        engine = DEFAULT_SQLITE_ENGINE if requested_path == default_path else _make_sqlite(self._buf_path())
        try:
            _ensure_schema(engine)
        except Exception:
            engine.dispose()
            raise
        self.fb_engine = engine
        self.FbSession = sessionmaker(engine, expire_on_commit=False)

    def _pg_ready(self) -> tuple[bool, str]:
        if self.pg_engine is None or self.PgSession is None:
            return False, self._pg_init_error or "PRIMARY_PG_URL не настроен"
        try:
            with self.pg_engine.connect() as connection:
                connection.execute(text("SELECT 1"))
                if self.pg_engine.dialect.name == "postgresql":
                    in_recovery = connection.execute(text("SELECT pg_is_in_recovery()")).scalar()
                    if in_recovery:
                        return False, "PostgreSQL находится в режиме recovery/read-only"
            return True, "OK"
        except Exception as exc:
            return False, str(exc).splitlines()[0][:160]

    def _pending_ops_count(self) -> int:
        """Count unarchived operations; DB read errors are never interpreted as zero."""
        if not self.FbSession:
            raise RuntimeError("SQLite ещё не открыт: сначала вызовите driver.boot()")
        with self.FbSession() as db:
            return int(
                db.execute(
                    select(func.count()).select_from(Operation).where(Operation.synced_at.is_(None))
                ).scalar()
                or 0
            )

    def _read_local_state(self, db) -> StorageState:
        state = db.get(StorageState, 1)
        if state is None:
            state = StorageState(id=1, archive_unknown=False)
			
    def _read_local_state(self, db) -> StorageState:
        state = db.get(StorageState, 1)
        if state is None:
            state = StorageState(id=1, archive_unknown=False)
            db.add(state)
            db.flush()
        return state

    def _buffer_size_kb(self) -> int:
        try:
            path = self._buf_path()
            return int(os.path.getsize(path) // 1024) if os.path.exists(path) else 0
        except OSError:
            return 0

    def _disk_free_mb(self) -> int:
        try:
            folder = os.path.dirname(os.path.abspath(self._buf_path())) or "."
            return int(shutil.disk_usage(folder).free // (1024 * 1024))
        except OSError:
            return 9999

    def boot(self) -> None:
        """Open persistent SQLite first; archive availability never blocks startup."""
        with self._barrier_lock:
            self._open_buffer()
            with self.FbSession() as local:
                local_snapshot = _read_snapshot(local)
                state = self._read_local_state(local)
                local.commit()
                local_empty = _snapshot_is_empty(local_snapshot)
                if local_empty and state.archive_unknown is False:
                    # A blank local store cannot be assumed to have been fully
                    # initialized until the archive has been checked at least once.
                    state.archive_unknown = True
                    local.commit()

            ready, reason = self._pg_ready()
            self.postgresql_available = ready
            self.postgresql_diagnostic = reason
            if not ready:
                self.state = "S3_PG_UNAVAILABLE"
                self._trace(
                    f"SQLite PRIMARY активен: PostgreSQL недоступен ({reason}); локальные операции сохраняются"
                )
                return

            try:
                _ensure_schema(self.pg_engine)
                with self.PgSession() as archive:
                    archive_snapshot = _read_snapshot(archive)

                with self.FbSession() as local:
                    local_snapshot = _read_snapshot(local)
                    local_state = self._read_local_state(local)
                    local_empty = _snapshot_is_empty(local_snapshot)
                    archive_empty = _snapshot_is_empty(archive_snapshot)

                    if local_state.archive_unknown and not local_empty and not archive_empty:
                        self.state = "S5_ARCHIVE_CONFLICT"
                        self._trace(
                            "КОНФЛИКТ ВОССТАНОВЛЕНИЯ: SQLite накопил данные офлайн, а PostgreSQL тоже содержит данные. "
                            "Обе базы сохранены; автоматическая перезапись запрещена"
                        )
                        return

                    if local_empty and not archive_empty:
                        _write_snapshot(local, archive_snapshot)
                        local_state.archive_unknown = False
                        local.commit()
                        self._trace("BOOT: локальный SQLite восстановлен из PostgreSQL-архива")
                    else:
                        local_state.archive_unknown = False
                        local.commit()

                # SQLite wins after initialization. Sync it to the archive if needed.
                self.flush_and_verify()
            except Exception as exc:
                self.state = "S3_PG_UNAVAILABLE"
                self._trace(
                    f"BOOT: PostgreSQL не подготовлен ({str(exc).splitlines()[0][:150]}); SQLite сохранён"
                )

    def flush_and_verify(self, destroy_after: bool = False) -> bool:
        del destroy_after
        if not self.FbSession:
            self._trace("SYNC SKIPPED: SQLite не открыт")
            return False

        # Критическая проверка: если архив недоступен, синхронизация откладывается.
        # Это гарантирует, что метод честно возвращает False при отсутствии PostgreSQL.
        ready, reason = self._pg_ready()
        if not ready:
            self.state = "S3_PG_UNAVAILABLE"
            self.postgresql_available = False
            self.postgresql_diagnostic = reason
            self._trace(f"SYNC SKIPPED: PostgreSQL недоступен ({reason})")
            return False

        with self._barrier_lock:
            self._barrier_active = True
            try:
                # Доступность проверена минутным циклом (или при запуске).
                # Здесь выполняется сама синхронизация без отдельного probe-запроса.
                _ensure_schema(self.pg_engine)
                sync_time = datetime.now(timezone.utc).replace(tzinfo=None)

                with self.FbSession() as local:
                    source_snapshot = _read_snapshot(local)
                    local_state = self._read_local_state(local)
                    pending_ids = []
                    for operation in source_snapshot["operations"]:
                        if operation["synced_at"] is None:
                            operation["synced_at"] = sync_time
                            pending_ids.append(operation["id"])
                    local_empty = _snapshot_is_empty(source_snapshot)
                    archive_unknown = bool(local_state.archive_unknown)

                with self.PgSession() as archive:
                    target_snapshot = _read_snapshot(archive)
                    target_empty = _snapshot_is_empty(target_snapshot)

                    if archive_unknown and not local_empty and not target_empty:
                        self.state = "S5_ARCHIVE_CONFLICT"
                        self._trace(
                            "СИНХРОНИЗАЦИЯ ОСТАНОВЛЕНА: обе базы содержат данные после офлайн-старта. "
                            "SQLite и PostgreSQL не изменены"
                        )
                        return False

                    if local_empty and not target_empty:
                        # Recovery path for a newly created/empty SQLite file.
                        with self.FbSession() as local:
                            _write_snapshot(local, target_snapshot)
                            state = self._read_local_state(local)
                            state.archive_unknown = False
                            local.commit()
                        self.state = "S2_BUFFER_ACTIVE"
                        self._trace("Восстановление: SQLite загружен из PostgreSQL; локальная база сохранена")
                        return True

                    source_digest = _snapshot_digest(source_snapshot)
                    target_digest = _snapshot_digest(target_snapshot)
                    if source_digest != target_digest:
                        _write_snapshot(archive, source_snapshot)
                        archive.flush()
                        verified_snapshot = _read_snapshot(archive)
                        verified_digest = _snapshot_digest(verified_snapshot)
                        if verified_digest != source_digest:
                            archive.rollback()
                            self.state = "S4_SYNC_ERROR"
                            self._trace(
                                "ОШИБКА СВЕРКИ: полный снимок SQLite и PostgreSQL не совпал; "
                                "транзакция PostgreSQL отменена, SQLite не изменён"
                            )
                            return False
                    archive.commit()

                # PostgreSQL commit succeeded (or already held the identical snapshot).
                # Only now acknowledge pending local journal rows. If this update fails,
                # the next full-snapshot retry is idempotent and cannot duplicate stock.
                with self.FbSession() as local:
                    if pending_ids:
                        local.execute(
                            update(Operation)
                            .where(Operation.id.in_(pending_ids), Operation.synced_at.is_(None))
                            .values(synced_at=sync_time)
                        )
                    state = self._read_local_state(local)
                    state.archive_unknown = False
                    local.commit()

                self.sync_count += 1
                self.last_sync_at = datetime.now().strftime("%H:%M:%S")
                self.state = "S2_BUFFER_ACTIVE"
                pending_after = self._pending_ops_count()
                self._trace(
                    f"DMA SYNC #{self.sync_count} OK: зеркальная копия PostgreSQL сверена "
                    f"по всем таблицам; подтверждено операций: {len(pending_ids)}; "
                    f"в очереди: {pending_after}; SQLite сохранён"
                )
                return True
            except Exception as exc:
                self.state = "S3_PG_UNAVAILABLE"
                self._trace(
                    f"Сбой синхронизации PostgreSQL ({str(exc).splitlines()[0][:150]}); "
                    "рабочий SQLite и журнал операций сохранены"
                )
                return False
            finally:
                self._barrier_active = False

    def start(self) -> None:
        with self._barrier_lock:
            if not self.FbSession:
                raise RuntimeError("Сначала вызовите driver.boot(), затем driver.start()")
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = threading.Thread(
                target=self._daemon,
                name="dma-storage-driver",
                daemon=True,
            )
            self._thread.start()

    def shutdown(self) -> bool:
        """Stop background sync and close handles; keep the SQLite file on disk."""
        self._stop.set()

        with self._status_condition:
            self._status_condition.notify_all()
        thread = self._thread
        if thread and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=10.0)
            if thread.is_alive():
                self.state = "S3_PG_UNAVAILABLE"
                self._trace(
                    "SHUTDOWN ABORTED: DMA-поток не остановился за 10 секунд; "
                    "SQLite-файл не удалён и соединения не принудительно закрыты"
                )
                return False
        self._thread = None

        if not self.FbSession:
            sync_ok = True
        elif not self.postgresql_available:
            sync_ok = False
        else:
            sync_ok = self.flush_and_verify()

        engine = self.fb_engine
        self.fb_engine = None
        self.FbSession = None
        if engine is not None:
            engine.dispose()
        self._trace(
            "SHUTDOWN: соединения SQLite закрыты; файл checkstock.db сохранён" if sync_ok
            else "SHUTDOWN: PostgreSQL недоступен/сверка не пройдена; SQLite сохранён для следующего запуска"
        )
        return sync_ok
    def session(self):
        """Return a transaction context for the operational SQLite database."""
        from contextlib import contextmanager

        @contextmanager
        def _managed_session():
            if not self.FbSession:
                raise RuntimeError("SQLite не открыт: приложение должно пройти lifespan startup")
            with self._barrier_lock:
                with self.FbSession() as db:
                    try:
                        yield db
                        db.commit()
                    except Exception:
                        db.rollback()
                        raise
        return _managed_session()

    def _daemon(self) -> None:
        self._trace(
            f"DMA-контроллер запущен: SQLite primary, PostgreSQL archive "
            f"(проверка связи и синхронизация каждые {FLUSH_INTERVAL_SEC} с)"
        )
        while not self._stop.wait(FLUSH_INTERVAL_SEC):
            was_available = self.postgresql_available
            ready, reason = self._pg_ready()
            self.postgresql_available = ready
            self.postgresql_diagnostic = reason

            if ready != was_available:
                self._trace(
                    "Проверка связи: PostgreSQL подключён" if ready
                    else f"Проверка связи: PostgreSQL недоступен ({reason})"
                )

            if not ready:
                if self.state not in ("S3_PG_UNAVAILABLE", "S5_ARCHIVE_CONFLICT"):
                    self.state = "S3_PG_UNAVAILABLE"
                    self._trace(
                        f"PostgreSQL недоступен ({reason}); SQLite продолжает работу"
                    )
                continue

            if self.state == "S5_ARCHIVE_CONFLICT":
                continue

            try:
                pending = self._pending_ops_count()
            except Exception as exc:
                self._trace(
                    f"DMA: очередь SQLite не прочитана; данные не очищаются "
                    f"({str(exc).splitlines()[0][:120]})"
                )
                continue

            if pending > 0 or self.state != "S2_BUFFER_ACTIVE":
                self.flush_and_verify()

    def sos_alert(self) -> dict | None:
        free_mb = self._disk_free_mb()
        try:
            pending = self._pending_ops_count()
        except Exception as exc:
            return {
                "active": True,
                "level": "CRITICAL_SOS",
                "message": (
                    "SOS! Не удалось прочитать очередь SQLite; рабочая база не очищается. "
                    f"Ошибка: {str(exc).splitlines()[0][:120]}"
                ),
                "free_mb": free_mb,
                "pending_ops": None,
            }
        if free_mb < SOS_MIN_FREE_MB or pending >= SOS_MAX_PENDING_OPS:
            return {
                "active": True,
                "level": "CRITICAL_SOS",
                "message": (
                    f"SOS! PostgreSQL недоступен/очередь растёт: свободно {free_mb} МБ, "
                    f"неподтверждённых операций {pending}. SQLite продолжает сохранять данные."
                ),
                "free_mb": free_mb,
                "pending_ops": pending,
            }
        return None

    def toggle_postgres(self):
        PG_CTL = r"C:\pgsql\bin\pg_ctl.exe"
        PG_DATA = r"C:\pgsql\data"
        PG_LOG = r"C:\pgsql\pgctl_ui.log"

        if not os.path.exists(PG_CTL):
            return {"success": False, "error": "pg_ctl.exe не найден: " + PG_CTL}

        is_running = self.postgresql_available

        if is_running:
            try:
                subprocess.run(
                    [PG_CTL, "stop", "-D", PG_DATA, "-m", "fast"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    timeout=20,
                )
                self.postgresql_available = False
                self.postgresql_diagnostic = "Остановлено через UI"
                self._trace("PostgreSQL остановлен через интерфейс")
                return {"success": True, "action": "stopped"}
            except subprocess.TimeoutExpired:
                return {"success": False, "error": "pg_ctl stop не завершился за 20 с"}
            except Exception as e:
                return {"success": False, "error": str(e)}
        else:
            try:
                subprocess.run(
                    [PG_CTL, "start", "-D", PG_DATA, "-w", "-t", "60", "-l", PG_LOG],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    timeout=70,
                )
            except subprocess.TimeoutExpired:
                tail = ""
                try:
                    with open(PG_LOG, "r", encoding="mbcs", errors="replace") as f:
                        tail = "".join(f.readlines()[-10:])
                except OSError:
                    pass
                return {"success": False, "error": "pg_ctl start не завершился за 70 с. Лог: " + tail}
            except Exception as e:
                return {"success": False, "error": str(e)}

            ready, reason = self._pg_ready()
            self.postgresql_available = ready
            self.postgresql_diagnostic = reason
            if ready:
                self._trace("PostgreSQL запущен через интерфейс")
                self.flush_and_verify()
                return {"success": True, "action": "started"}
            return {"success": False, "error": "Сервер запущен, но не отвечает: " + reason}

    def status(self) -> dict:
        try:
            pending_ops = self._pending_ops_count()
            read_error = None
        except Exception as exc:
            pending_ops = None
            read_error = str(exc).splitlines()[0][:150]

        result = {
            "state": self.state,
            "storage_mode": "SQLite primary / PostgreSQL archive",
            "sqlite_path": self._buf_path(),
            "postgresql_available": self.postgresql_available,
            "postgresql_diagnostic": self.postgresql_diagnostic,
            "barrier_active": self._barrier_active,
            "pending_ops": pending_ops,
            "buffer_kb": self._buffer_size_kb(),
            "disk_free_mb": self._disk_free_mb(),
            "sync_count": self.sync_count,
            "last_sync_at": self.last_sync_at,
            "last_diag": self.last_diag,
            "sos": self.sos_alert(),
            "events": list(self.events),
        }
        if read_error:
            result["pending_ops_error"] = read_error
        return result

driver = DmaStorageDriver()

