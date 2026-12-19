import asyncio
import gc
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from fastapi import Depends, FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse, StreamingResponse
from pydantic import BaseModel
from sqlalchemy import select

from . import auth, service as svc
from .models import Warehouse
from .pg_driver import driver


@asynccontextmanager
async def lifespan(_):
    driver.boot()
    if os.getenv("SEED_DEMO") == "1":
        with driver.session() as db:
            svc.seed(db)
    driver.start()
    try:
        yield
    finally:
        driver.shutdown()


app = FastAPI(title="CheckStock", lifespan=lifespan)
STATIC = Path(__file__).parent / "static"
OPEN_PATHS = {"/login", "/api/login"}


@app.middleware("http")
async def require_login(request: Request, call_next):
    if (
        auth.enabled()
        and request.url.path not in OPEN_PATHS
        and not auth.valid_token(request.cookies.get(auth.COOKIE))
    ):
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": "Требуется вход"}, status_code=401)
        return RedirectResponse("/login")
    return await call_next(request)


class LoginIn(BaseModel):
    password: str


class WhIn(BaseModel):
    name: str


class ProductEdit(BaseModel):
    name: str
    channel: str = ""


class ReceiptIn(BaseModel):
    warehouse_id: int
    sku: str
    qty: int
    source: str | None = None
    name: str | None = None
    channel: str | None = None


class SendIn(BaseModel):
    warehouse_id: int
    sku: str
    qty: int
    to_warehouse_id: int | None = None


class ReserveIn(BaseModel):
    warehouse_id: int
    sku: str
    qty: int


@app.get("/login")
def login_page():
    return FileResponse(STATIC / "login.html")


@app.post("/api/login")
def login(b: LoginIn, request: Request):
    if not auth.enabled():
        return {"ok": True}
    ip = request.client.host if request.client else "?"
    wait = auth.locked(ip)
    if wait:
        return JSONResponse({"detail": f"Слишком много попыток. Подождите {wait} с"}, status_code=429)
    if not auth.check_password(ip, b.password):
        return JSONResponse({"detail": "Неверный пароль"}, status_code=401)
    r = JSONResponse({"ok": True})
    r.set_cookie(
        auth.COOKIE,
        auth.make_token(),
        max_age=auth.TTL,
        httponly=True,
        samesite="lax",
        secure=os.getenv("COOKIE_SECURE") == "1",
    )
    return r


@app.post("/api/logout")
def logout():
    r = JSONResponse({"ok": True})
    r.delete_cookie(auth.COOKIE)
    return r


@app.get("/api/me")
def me():
    return {"auth": auth.enabled()}


@app.get("/api/driver")
def driver_status():
    return driver.status()


@app.post("/api/pg/toggle")
def toggle_pg():
    """Эндпоинт для кнопки запуска/остановки PostgreSQL."""
    return driver.toggle_postgres()


def _server_exiting() -> bool:
    if driver._stop.is_set():
        return True
    for obj in gc.get_objects():
        if isinstance(obj, uvicorn.Server) and (obj.should_exit or obj.force_exit):
            driver._stop.set()
            return True
    return False


@app.get("/api/driver/events")
async def driver_status_events(request: Request):
    async def event_stream():
        try:
            last_version = await asyncio.to_thread(driver.wait_for_status_change, -1, 0)
            yield f"data: {json.dumps(driver.status(), ensure_ascii=False)}\n\n"
            ticks = 0
            while not await request.is_disconnected() and not _server_exiting():
                new_version = await asyncio.to_thread(driver.wait_for_status_change, last_version, 0.3)
                if _server_exiting():
                    break
                if new_version != last_version:
                    last_version = new_version
                    ticks = 0
                    data = json.dumps(driver.status(), ensure_ascii=False)
                    yield f"data: {data}\n\n"
                else:
                    ticks += 1
                    if ticks >= 50:  # тихий keep-alive раз в 15 секунд (50 * 0.3 с)
                        ticks = 0
                        yield ": keep-alive\n\n"
        except asyncio.CancelledError:
            return

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@app.exception_handler(svc.StockError)
def err(_, e: svc.StockError):
    return JSONResponse({"detail": e.msg, **e.extra}, status_code=e.code)


async def get_db():
    # Keep driver.session() enter/exit on the event-loop thread.
    # FastAPI runs sync generator dependencies in different AnyIO worker threads,
    # which breaks ownership of threading.RLock held across yield.
    with driver.session() as db:
        yield db


@app.get("/api/overview")
def overview(db=Depends(get_db)):
    return {**svc.overview(db), "reserved": svc.reserved_list(db), "driver": driver.status()}


@app.get("/api/products")
def products(db=Depends(get_db)):
    return svc.products(db)


@app.patch("/api/products/{sku}")
def edit_product(sku: str, b: ProductEdit, db=Depends(get_db)):
    return {"sku": svc.update_product(db, sku, b.name, b.channel).sku}


@app.delete("/api/products/{sku}")
def del_product(sku: str, db=Depends(get_db)):
    return {"sku": svc.delete_product(db, sku), "deleted": True}


@app.get("/api/history")
def history(db=Depends(get_db)):
    return svc.history(db)


@app.get("/api/warehouses")
def warehouses(db=Depends(get_db)):
    return [
        {"id": w.id, "name": w.name, "archived": w.archived}
        for w in db.execute(select(Warehouse).order_by(Warehouse.id)).scalars()
    ]


@app.post("/api/warehouses")
def add_wh(b: WhIn, db=Depends(get_db)):
    return {"id": svc.create_warehouse(db, b.name).id}


@app.patch("/api/warehouses/{wid}")
def ren_wh(wid: int, b: WhIn, db=Depends(get_db)):
    return {"id": svc.rename_warehouse(db, wid, b.name).id}


@app.delete("/api/warehouses/{wid}")
def del_wh(wid: int, db=Depends(get_db)):
    w, left = svc.delete_warehouse(db, wid)
    return {"id": w.id, "archived": True, "stock_kept": left}


@app.post("/api/warehouses/{wid}/restore")
def restore_wh(wid: int, db=Depends(get_db)):
    return {"id": svc.restore_warehouse(db, wid).id, "archived": False}


@app.post("/api/receipts")
def receipt(b: ReceiptIn, db=Depends(get_db)):
    svc.receipt(db, b.warehouse_id, b.sku, b.qty, b.source, b.name, b.channel)
    return {"ok": True}


@app.post("/api/transfers")
def transfer(b: SendIn, db=Depends(get_db)):
    return {"shipment_id": svc.send(db, "TRANSFER", b.warehouse_id, b.sku, b.qty, b.to_warehouse_id).id}


@app.post("/api/fbo")
def fbo(b: SendIn, db=Depends(get_db)):
    return {"shipment_id": svc.send(db, "FBO", b.warehouse_id, b.sku, b.qty).id}


@app.post("/api/fbs")
def fbs(b: ReserveIn, db=Depends(get_db)):
    return {"shipment_id": svc.reserve_fbs(db, b.warehouse_id, b.sku, b.qty).id}


@app.post("/api/fbs/{sid}/ship")
def fbs_ship(sid: int, db=Depends(get_db)):
    svc.ship_fbs(db, sid)
    return {"ok": True}


@app.post("/api/fbs/{sid}/cancel")
def fbs_cancel(sid: int, db=Depends(get_db)):
    svc.cancel_fbs(db, sid)
    return {"ok": True}


@app.post("/api/shipments/{sid}/accept")
def accept(sid: int, db=Depends(get_db)):
    svc.accept(db, sid)
    return {"ok": True}


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


if __name__ == "__main__":
    uvicorn.run("app.main:app", host="127.0.0.1", port=8085, reload=True)
