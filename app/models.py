from datetime import datetime, timezone
from sqlalchemy import String, Integer, ForeignKey, DateTime, Boolean, CheckConstraint, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column
from .db import Base


class Warehouse(Base):
    __tablename__ = "warehouses"
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(100), unique=True)
    archived: Mapped[bool] = mapped_column(Boolean, default=False)


class Product(Base):
    __tablename__ = "products"
    sku: Mapped[str] = mapped_column(String(50), primary_key=True)
    name: Mapped[str] = mapped_column(String(200))
    channel: Mapped[str] = mapped_column(String(10), default="", server_default="")  # "", FBO, FBS, FBO+FBS


class Stock(Base):
    """physical = on shelf; reserved = FBS reservations. available = physical - reserved."""
    __tablename__ = "stock"
    __table_args__ = (
        UniqueConstraint("warehouse_id", "sku"),
        CheckConstraint("physical >= 0"),
        CheckConstraint("reserved >= 0"),
        CheckConstraint("reserved <= physical"),
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    warehouse_id: Mapped[int] = mapped_column(ForeignKey("warehouses.id"))
    sku: Mapped[str] = mapped_column(ForeignKey("products.sku"))
    physical: Mapped[int] = mapped_column(Integer, default=0)
    reserved: Mapped[int] = mapped_column(Integer, default=0)


class Shipment(Base):
    """kind: TRANSFER (FF->FF), FBO (FF->marketplace), FBS (FF->client).
    status: RESERVED (FBS only) -> IN_TRANSIT -> DONE | CANCELLED.
    """
    __tablename__ = "shipments"
    id: Mapped[int] = mapped_column(primary_key=True)
    kind: Mapped[str] = mapped_column(String(10))
    sku: Mapped[str] = mapped_column(ForeignKey("products.sku"))
    qty: Mapped[int] = mapped_column(Integer)
    from_wh: Mapped[int] = mapped_column(ForeignKey("warehouses.id"))
    to_wh: Mapped[int | None] = mapped_column(ForeignKey("warehouses.id"), nullable=True)
    status: Mapped[str] = mapped_column(String(15))


class Operation(Base):
    """Append-only operation journal; synced_at marks archive acknowledgement.

    The journal remains in SQLite after successful sync. It is not deleted to
    make the queue appear empty; only synced_at changes.
    """
    __tablename__ = "operations"
    id: Mapped[int] = mapped_column(primary_key=True)
    at: Mapped[datetime] = mapped_column(DateTime, default=lambda: datetime.now(timezone.utc).replace(tzinfo=None))
    type: Mapped[str] = mapped_column(String(30))
    sku: Mapped[str | None] = mapped_column(String(50), nullable=True)
    qty: Mapped[int] = mapped_column(Integer, default=0)
    source: Mapped[str] = mapped_column(String(100), default="")
    target: Mapped[str] = mapped_column(String(100), default="")
    shipment_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    synced_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True, default=None)


class StorageState(Base):
    """Local-only startup safety state; not copied into PostgreSQL archive."""
    __tablename__ = "storage_state"
    id: Mapped[int] = mapped_column(primary_key=True, default=1)
    archive_unknown: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)