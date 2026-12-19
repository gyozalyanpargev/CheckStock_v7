from sqlalchemy import select, func
from sqlalchemy.orm import Session
from .models import Warehouse, Product, Stock, Shipment, Operation


class StockError(Exception):
    def __init__(self, msg, code=400, extra=None):
        self.msg, self.code, self.extra = msg, code, extra or {}


def _wh(db, wid, allow_archived=False):
    w = db.get(Warehouse, wid)
    if not w:
        raise StockError("Склад не найден", 404)
    if w.archived and not allow_archived:
        raise StockError(f"Склад «{w.name}» удалён (архив): новые операции в него запрещены", 409)
    return w


def _product(db, sku):
    sku = (sku or "").strip().upper()
    p = db.get(Product, sku)
    if not p:
        raise StockError(f"Такого артикула нет: {sku}. Проверьте написание. Новый артикул можно завести только при приходе", 404)
    return p


def _stock(db, wid, sku, create=False):
    s = db.execute(select(Stock).where(Stock.warehouse_id == wid, Stock.sku == sku).with_for_update()).scalar_one_or_none()
    if not s and create:
        s = Stock(warehouse_id=wid, sku=sku, physical=0, reserved=0)
        db.add(s); db.flush()
    return s


def _log(db, type_, sku=None, qty=0, source="", target="", shipment=None):
    db.add(Operation(type=type_, sku=sku, qty=qty, source=source, target=target, shipment_id=shipment))


def _qty(q):
    if not isinstance(q, int) or q <= 0:
        raise StockError("Количество должно быть положительным целым")


def _shortage(db, w, sku, qty, available):
    others = db.execute(select(Stock, Warehouse).join(Warehouse, Warehouse.id == Stock.warehouse_id)
                        .where(Stock.sku == sku, Stock.warehouse_id != w.id, Warehouse.archived == False)).all()  # noqa
    alt = [{"warehouse_id": wh.id, "warehouse": wh.name, "available": s.physical - s.reserved}
           for s, wh in others if s.physical - s.reserved > 0]
    total = available + sum(a["available"] for a in alt)
    msg = f"На «{w.name}» доступно {available}, нужно {qty}."
    if total >= qty:
        msg += " Общий остаток достаточен: сделайте перемещение с другого ФФ или выберите ФФ из списка alternatives."
    else:
        msg += f" Общий доступный остаток по активным ФФ — {total}, этого не хватает."
    raise StockError(msg, 409, {"available_here": available, "total_available": total, "alternatives": alt})


# ---- products ----
CHANNELS = ("", "FBO", "FBS", "FBO+FBS")


def _channel(ch):
    ch = (ch or "").strip().upper()
    if ch not in CHANNELS:
        raise StockError("Канал: FBO, FBS или FBO+FBS")
    return ch


def _norm(name):
    return " ".join((name or "").split())


def _check_name_free(db, name, except_sku=None):
    """Принцип «один артикул — один товар»: одно название не может принадлежать двум артикулам."""
    for p in db.execute(select(Product)).scalars():
        if p.sku != except_sku and _norm(p.name).casefold() == _norm(name).casefold():
            raise StockError(f"Название «{_norm(name)}» уже занято артикулом {p.sku}. Один артикул — один товар", 409)


def create_product(db, sku, name, channel=""):
    sku = (sku or "").strip().upper()[:50]; name = _norm(name)[:200]
    if not sku or not name:
        raise StockError("Укажите артикул и название")
    if db.get(Product, sku):
        raise StockError(f"Артикул {sku} уже существует", 409)
    _check_name_free(db, name)
    p = Product(sku=sku, name=name, channel=_channel(channel)); db.add(p); db.flush()
    _log(db, "PRODUCT_CREATED", sku, 0, "", name)
    return p


def _in_use(db, sku):
    """Артикул «где-то есть», если есть остаток/резерв или отправка в статусе RESERVED/IN_TRANSIT."""
    qty = db.execute(select(func.coalesce(func.sum(Stock.physical + Stock.reserved), 0)).where(Stock.sku == sku)).scalar()
    active = db.execute(select(func.count()).select_from(Shipment)
                        .where(Shipment.sku == sku, Shipment.status.in_(("RESERVED", "IN_TRANSIT")))).scalar()
    return qty > 0 or active > 0


def products(db):
    return [{"sku": p.sku, "name": p.name, "channel": p.channel or "", "deletable": not _in_use(db, p.sku)}
            for p in db.execute(select(Product).order_by(Product.sku)).scalars()]


def update_product(db, sku, name, channel):
    p = _product(db, sku)
    name = _norm(name)[:200]
    if not name:
        raise StockError("Название не может быть пустым")
    _check_name_free(db, name, p.sku)
    ch = _channel(channel)
    if (name, ch) != (p.name, p.channel or ""):
        _log(db, "PRODUCT_UPDATED", p.sku, 0, p.name, name)
        p.name, p.channel = name, ch
    return p


def delete_product(db, sku):
    """Полное удаление артикула. Только если его нигде нет: ни на ФФ, ни в резерве, ни в пути.
    Удаляются нулевые строки остатков и завершённые отправки; журнал операций остаётся."""
    p = _product(db, sku)
    db.execute(select(Stock).where(Stock.sku == sku).with_for_update()).all()
    if _in_use(db, sku):
        raise StockError(f"Артикул {sku} нельзя удалить: он ещё есть на складах, в резерве или в пути", 409)
    db.execute(Stock.__table__.delete().where(Stock.sku == sku))
    db.execute(Shipment.__table__.delete().where(Shipment.sku == sku))
    name = p.name
    db.delete(p); db.flush()
    _log(db, "PRODUCT_DELETED", sku, 0, name, "")
    return sku


# ---- warehouses ----
def create_warehouse(db, name):
    name = (name or "").strip()
    if not name:
        raise StockError("Пустое название")
    if db.execute(select(Warehouse).where(Warehouse.name == name)).scalar_one_or_none():
        raise StockError("Склад с таким названием уже есть", 409)
    w = Warehouse(name=name); db.add(w); db.flush()
    _log(db, "WAREHOUSE_CREATED", target=name)
    return w


def rename_warehouse(db, wid, name):
    w = _wh(db, wid, True); old = w.name
    name = (name or "").strip()
    if not name:
        raise StockError("Пустое название")
    if db.execute(select(Warehouse).where(Warehouse.name == name, Warehouse.id != wid)).scalar_one_or_none():
        raise StockError("Склад с таким названием уже есть", 409)
    w.name = name
    _log(db, "WAREHOUSE_RENAMED", source=old, target=name)
    return w


def delete_warehouse(db, wid):
    """Soft delete: stock and history stay; the warehouse is hidden from new operations.
    Stock left there can still be sent out (transfer/FBO/FBS ship) and incoming transfers can be received."""
    w = _wh(db, wid, True)
    if w.archived:
        raise StockError("Склад уже удалён", 409)
    w.archived = True
    left = db.execute(select(func.coalesce(func.sum(Stock.physical), 0)).where(Stock.warehouse_id == wid)).scalar()
    _log(db, "WAREHOUSE_DELETED", qty=left, source=w.name)
    return w, left


def restore_warehouse(db, wid):
    """Undo soft delete: the FF becomes active again, stock and history are untouched."""
    w = _wh(db, wid, True)
    if not w.archived:
        raise StockError("Склад не удалён", 409)
    w.archived = False
    _log(db, "WAREHOUSE_RESTORED", source="Архив", target=w.name)
    return w


# ---- movements ----
def receipt(db, wid, sku, qty, source=None, name=None, channel=None):
    """Единственное место, где может появиться новый артикул: если артикула нет, нужно название."""
    _qty(qty); w = _wh(db, wid)
    sku = (sku or "").strip().upper()
    existing = db.get(Product, sku)
    if existing:
        if _norm(name) and _norm(name).casefold() != _norm(existing.name).casefold():
            raise StockError(f"Артикул {sku} уже существует и называется «{existing.name}». Один артикул — один товар, другое название задать нельзя", 409)
    else:
        if not (name or "").strip():
            raise StockError(f"Артикул {sku} не найден. Новый артикул можно завести только при приходе: укажите название товара", 404)
        create_product(db, sku, name, channel)
    source = (source or "").strip()[:100] or "Поставка"
    s = _stock(db, wid, sku, True); s.physical += qty
    _log(db, "RECEIPT", sku, qty, source, w.name)


def _create_out(db, kind, wid, to_wh, sku, qty):
    _qty(qty); w = _wh(db, wid, True); sku = _product(db, sku).sku  # источник может быть архивным: остаток можно вывезти
    if kind == "TRANSFER":
        if to_wh is None:
            raise StockError("Укажите ФФ назначения")
        if to_wh == wid:
            raise StockError("ФФ отправления и назначения совпадают")
        _wh(db, to_wh)
    s = _stock(db, wid, sku)
    avail = (s.physical - s.reserved) if s else 0
    if avail < qty:
        _shortage(db, w, sku, qty, avail)
    return w, s


def send(db, kind, wid, sku, qty, to_wh=None):
    """TRANSFER / FBO: stock leaves the FF immediately and is in transit until accepted."""
    sku = (sku or "").strip().upper()
    w, s = _create_out(db, kind, wid, to_wh, sku, qty)
    s.physical -= qty
    sh = Shipment(kind=kind, sku=sku, qty=qty, from_wh=wid, to_wh=to_wh, status="IN_TRANSIT")
    db.add(sh); db.flush()
    target = db.get(Warehouse, to_wh).name if to_wh else "Маркетплейс (FBO)"
    _log(db, f"{kind}_SENT", sku, qty, w.name, target, sh.id)
    return sh


def reserve_fbs(db, wid, sku, qty):
    sku = (sku or "").strip().upper()
    w, s = _create_out(db, "FBS", wid, None, sku, qty)
    s.reserved += qty
    sh = Shipment(kind="FBS", sku=sku, qty=qty, from_wh=wid, status="RESERVED")
    db.add(sh); db.flush()
    _log(db, "FBS_RESERVED", sku, qty, w.name, "Резерв", sh.id)
    return sh


def _get_shipment(db, sid):
    sh = db.execute(select(Shipment).where(Shipment.id == sid).with_for_update()).scalar_one_or_none()
    if not sh:
        raise StockError("Отправка не найдена", 404)
    return sh


def _need(sh, status, action):
    if sh.status != status:
        raise StockError(f"Повторное/неверное действие «{action}»: отправка #{sh.id} в статусе {sh.status}, остатки не изменены", 409)


def ship_fbs(db, sid):
    sh = _get_shipment(db, sid); _need(sh, "RESERVED", "отправить FBS")
    s = _stock(db, sh.from_wh, sh.sku)
    s.reserved -= sh.qty; s.physical -= sh.qty
    sh.status = "IN_TRANSIT"
    _log(db, "FBS_SHIPPED", sh.sku, sh.qty, db.get(Warehouse, sh.from_wh).name, "Клиент", sh.id)
    return sh

def cancel_fbs(db, sid):
    sh = _get_shipment(db, sid); _need(sh, "RESERVED", "отменить резерв")
    s = _stock(db, sh.from_wh, sh.sku); s.reserved -= sh.qty
    sh.status = "CANCELLED"
    _log(db, "FBS_CANCELLED", sh.sku, sh.qty, "Резерв", db.get(Warehouse, sh.from_wh).name, sh.id)
    return sh

def accept(db, sid):
    """TRANSFER: +physical on target FF. FBO: arrived at marketplace. FBS: delivered to client."""
    sh = _get_shipment(db, sid); _need(sh, "IN_TRANSIT", "принять")
    if sh.kind == "TRANSFER":
        _wh(db, sh.to_wh, True)  # receiving into an archived FF is allowed: the goods are already on the way
        s = _stock(db, sh.to_wh, sh.sku, True); s.physical += sh.qty
        target = db.get(Warehouse, sh.to_wh).name
    else:
        target = "Маркетплейс (FBO)" if sh.kind == "FBO" else "Клиент"
    sh.status = "DONE"
    _log(db, f"{sh.kind}_ACCEPTED", sh.sku, sh.qty, "В пути", target, sh.id)
    return sh

# ---- views ----
def overview(db, include_archived=True):
    rows = db.execute(select(Stock, Warehouse, Product).join(Warehouse, Warehouse.id == Stock.warehouse_id)
                      .join(Product, Product.sku == Stock.sku).order_by(Stock.sku, Warehouse.id)).all()
    stock = [{"sku": p.sku, "product": p.name, "warehouse_id": w.id, "warehouse": w.name, "archived": w.archived,
              "physical": s.physical, "reserved": s.reserved, "available": s.physical - s.reserved} for s, w, p in rows
             if include_archived or not w.archived]
    transit = db.execute(select(Shipment).where(Shipment.status == "IN_TRANSIT")).scalars().all()
    names = {w.id: w.name for w in db.execute(select(Warehouse)).scalars()}
    def t(sh):
        return {"id": sh.id, "kind": sh.kind, "sku": sh.sku, "qty": sh.qty, "from": names[sh.from_wh],
                "to": names[sh.to_wh] if sh.to_wh else ("Маркетплейс" if sh.kind == "FBO" else "Клиент")}
    totals = {}
    for r in stock:
        d = totals.setdefault(r["sku"], {"physical": 0, "reserved": 0, "available": 0, "in_transit": 0})
        for k in ("physical", "reserved", "available"):
            d[k] += r[k]
    for sh in transit:
        totals.setdefault(sh.sku, {"physical": 0, "reserved": 0, "available": 0, "in_transit": 0})["in_transit"] += sh.qty
    return {"stock": stock, "in_transit": [t(s) for s in transit], "totals": totals}

def reserved_list(db):
    return [{"id": s.id, "sku": s.sku, "qty": s.qty, "warehouse_id": s.from_wh}
            for s in db.execute(select(Shipment).where(Shipment.status == "RESERVED")).scalars()]

def history(db):
    return [{"id": o.id, "at": o.at.isoformat(timespec="seconds"), "type": o.type, "sku": o.sku, "qty": o.qty,
             "from": o.source, "to": o.target, "shipment_id": o.shipment_id}
            for o in db.execute(select(Operation).order_by(Operation.id.desc())).scalars()]

def seed(db):
    if db.get(Product, "SKU-101"):
        return
    for sku, n in [("SKU-101", "Органайзер"), ("SKU-102", "Контейнер"), ("SKU-103", "Корзина")]:
        db.add(Product(sku=sku, name=n))
    db.flush()
    north, south = create_warehouse(db, "Север"), create_warehouse(db, "Юг")
    for sku, a, b in [("SKU-101", 10, 6), ("SKU-102", 5, 0), ("SKU-103", 0, 4)]:
        if a: receipt(db, north.id, sku, a)
        if b: receipt(db, south.id, sku, b)


