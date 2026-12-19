import os
os.environ["SEED_DEMO"] = "1"

import pytest
from fastapi.testclient import TestClient
from app import auth
from app.main import app


@pytest.fixture(scope="module")
def c():
    with TestClient(app) as client:
        yield client


def row(c, sku, wh):
    return next(r for r in c.get("/api/overview").json()["stock"] if r["sku"] == sku and r["warehouse"] == wh)


def check_invariants(c):
    for r in c.get("/api/overview").json()["stock"]:
        assert 0 <= r["reserved"] <= r["physical"] and r["available"] == r["physical"] - r["reserved"]


# ---- 1. Бизнес-логика и складские сценарии (15 тестов) ----

def test_seed(c):
    assert row(c, "SKU-101", "Север")["physical"] == 10 and row(c, "SKU-101", "Юг")["physical"] == 6
    assert row(c, "SKU-103", "Юг")["physical"] == 4


def test_receipt(c):
    assert c.post("/api/receipts", json={"warehouse_id": 1, "sku": "SKU-102", "qty": 3}).status_code == 200
    assert row(c, "SKU-102", "Север")["physical"] == 8
    assert c.post("/api/receipts", json={"warehouse_id": 1, "sku": "SKU-102", "qty": 0}).status_code == 400


def test_fbs_reserve_ship_cancel_and_double_confirm(c):
    sid = c.post("/api/fbs", json={"warehouse_id": 1, "sku": "SKU-101", "qty": 4}).json()["shipment_id"]
    r = row(c, "SKU-101", "Север")
    assert (r["physical"], r["reserved"], r["available"]) == (10, 4, 6)
    assert c.post(f"/api/fbs/{sid}/ship").status_code == 200
    r = row(c, "SKU-101", "Север")
    assert (r["physical"], r["reserved"]) == (6, 0)
    assert any(t["id"] == sid for t in c.get("/api/overview").json()["in_transit"])
    assert c.post(f"/api/fbs/{sid}/ship").status_code == 409
    assert row(c, "SKU-101", "Север")["physical"] == 6
    sid2 = c.post("/api/fbs", json={"warehouse_id": 1, "sku": "SKU-101", "qty": 2}).json()["shipment_id"]
    assert c.post(f"/api/fbs/{sid2}/cancel").status_code == 200
    assert c.post(f"/api/fbs/{sid2}/cancel").status_code == 409
    assert row(c, "SKU-101", "Север")["reserved"] == 0
    c.post(f"/api/shipments/{sid}/accept")
    check_invariants(c)


def test_transfer_and_double_accept(c):
    sid = c.post("/api/transfers", json={"warehouse_id": 2, "to_warehouse_id": 1, "sku": "SKU-101", "qty": 5}).json()["shipment_id"]
    assert row(c, "SKU-101", "Юг")["physical"] == 1
    t = c.get("/api/overview").json()
    assert t["totals"]["SKU-101"]["in_transit"] == 5
    assert c.post(f"/api/shipments/{sid}/accept").status_code == 200
    assert c.post(f"/api/shipments/{sid}/accept").status_code == 409
    assert row(c, "SKU-101", "Север")["physical"] == 11
    check_invariants(c)


def test_fbo(c):
    sid = c.post("/api/fbo", json={"warehouse_id": 1, "sku": "SKU-101", "qty": 3}).json()["shipment_id"]
    assert row(c, "SKU-101", "Север")["physical"] == 8
    c.post(f"/api/shipments/{sid}/accept")
    assert c.post(f"/api/shipments/{sid}/accept").status_code == 409
    assert row(c, "SKU-101", "Север")["physical"] == 8


def test_shortage_with_enough_total(c):
    r = c.post("/api/fbs", json={"warehouse_id": 1, "sku": "SKU-103", "qty": 3})
    assert r.status_code == 409
    j = r.json()
    assert j["total_available"] == 4 and j["alternatives"][0]["warehouse"] == "Юг"
    assert row(c, "SKU-103", "Юг")["reserved"] == 0
    j = c.post("/api/fbo", json={"warehouse_id": 2, "sku": "SKU-103", "qty": 9}).json()
    assert j["total_available"] == 4


def test_reserved_stock_cannot_be_moved(c):
    sid = c.post("/api/fbs", json={"warehouse_id": 2, "sku": "SKU-103", "qty": 4}).json()["shipment_id"]
    assert c.post("/api/transfers", json={"warehouse_id": 2, "to_warehouse_id": 1, "sku": "SKU-103", "qty": 1}).status_code == 409
    c.post(f"/api/fbs/{sid}/cancel")


def test_delete_warehouse_keeps_stock_and_history(c):
    wid = c.post("/api/warehouses", json={"name": "Запад"}).json()["id"]
    c.post("/api/receipts", json={"warehouse_id": wid, "sku": "SKU-102", "qty": 7})
    sid = c.post("/api/transfers", json={"warehouse_id": 1, "to_warehouse_id": wid, "sku": "SKU-102", "qty": 2}).json()["shipment_id"]
    d = c.delete(f"/api/warehouses/{wid}").json()
    assert d["stock_kept"] == 7
    r = row(c, "SKU-102", "Запад")
    assert r["physical"] == 7 and r["archived"]
    assert c.post("/api/receipts", json={"warehouse_id": wid, "sku": "SKU-102", "qty": 1}).status_code == 409
    assert c.post(f"/api/shipments/{sid}/accept").status_code == 200
    assert row(c, "SKU-102", "Запад")["physical"] == 9
    assert c.post("/api/fbo", json={"warehouse_id": wid, "sku": "SKU-102", "qty": 9}).status_code == 200
    assert any(h["type"] == "WAREHOUSE_DELETED" for h in c.get("/api/history").json())
    check_invariants(c)


def test_rename_and_history(c):
    assert c.patch("/api/warehouses/2", json={"name": "Юг-1"}).status_code == 200
    assert row(c, "SKU-101", "Юг-1")
    h = c.get("/api/history").json()
    assert all("type" in x and "from" in x and "to" in x for x in h) and len(h) > 10


def test_restore_warehouse(c):
    wid = c.post("/api/warehouses", json={"name": "Восток"}).json()["id"]
    c.post("/api/receipts", json={"warehouse_id": wid, "sku": "SKU-102", "qty": 2, "source": "AliExpress"})
    c.delete(f"/api/warehouses/{wid}")
    assert c.post(f"/api/warehouses/{wid}/restore").status_code == 200
    assert c.post(f"/api/warehouses/{wid}/restore").status_code == 409
    assert row(c, "SKU-102", "Восток")["physical"] == 2
    assert c.post("/api/receipts", json={"warehouse_id": wid, "sku": "SKU-102", "qty": 1}).status_code == 200
    h = c.get("/api/history").json()
    assert any(x["type"] == "WAREHOUSE_RESTORED" for x in h)
    assert any(x["type"] == "RECEIPT" and x["from"] == "AliExpress" for x in h)


def test_new_sku_only_on_receipt(c):
    assert c.post("/api/products", json={"sku": "X", "name": "x"}).status_code in (404, 405)
    assert c.post("/api/receipts", json={"warehouse_id": 1, "sku": "SKU-104", "qty": 5}).status_code == 404
    assert c.post("/api/fbo", json={"warehouse_id": 1, "sku": "SKU-999", "qty": 1}).status_code == 404
    assert c.post("/api/fbs", json={"warehouse_id": 1, "sku": "SKU-999", "qty": 1}).status_code == 404
    assert c.post("/api/receipts", json={"warehouse_id": 1, "sku": "sku-104", "qty": 5, "name": "Ящик"}).status_code == 200
    assert row(c, "SKU-104", "Север")["physical"] == 5
    assert any(h["type"] == "PRODUCT_CREATED" for h in c.get("/api/history").json())
    assert c.post("/api/receipts", json={"warehouse_id": 1, "sku": "SKU-104", "qty": 1, "name": "Другое"}).status_code == 409
    assert c.post("/api/receipts", json={"warehouse_id": 1, "sku": "SKU-104", "qty": 1, "name": "Ящик"}).status_code == 200
    assert next(p for p in c.get("/api/products").json() if p["sku"] == "SKU-104")["name"] == "Ящик"
    assert c.post("/api/receipts", json={"warehouse_id": 1, "sku": "SKU-105", "qty": 0, "name": "Z"}).status_code == 400
    assert all(p["sku"] != "SKU-105" for p in c.get("/api/products").json())


def test_delete_product(c):
    assert c.delete("/api/products/SKU-104").status_code == 409
    sid = c.post("/api/fbo", json={"warehouse_id": 1, "sku": "SKU-104", "qty": 6}).json()["shipment_id"]
    assert c.delete("/api/products/SKU-104").status_code == 409
    c.post(f"/api/shipments/{sid}/accept")
    assert next(p for p in c.get("/api/products").json() if p["sku"] == "SKU-104")["deletable"]
    assert c.delete("/api/products/SKU-104").status_code == 200
    assert c.delete("/api/products/SKU-104").status_code == 404
    assert all(r["sku"] != "SKU-104" for r in c.get("/api/overview").json()["stock"])
    assert any(h["type"] == "PRODUCT_DELETED" for h in c.get("/api/history").json())
    check_invariants(c)


def test_unknown_sku_polite_and_case_insensitive(c):
    for url, body in [("/api/fbo", {}), ("/api/fbs", {}), ("/api/transfers", {"to_warehouse_id": 2})]:
        r = c.post(url, json={"warehouse_id": 1, "sku": "НЕТ-1", "qty": 1, **body})
        assert r.status_code == 404 and "Такого артикула нет" in r.json()["detail"]
    sid = c.post("/api/fbs", json={"warehouse_id": 1, "sku": "sku-101", "qty": 1}).json()["shipment_id"]
    assert c.post(f"/api/fbs/{sid}/cancel").status_code == 200


def test_catalog_edit_and_channel(c):
    assert c.post("/api/receipts", json={"warehouse_id": 1, "sku": "zhk-1", "qty": 2, "name": "Жёлоб", "channel": "FBO"}).status_code == 200
    p = next(p for p in c.get("/api/products").json() if p["sku"] == "ZHK-1")
    assert p["channel"] == "FBO" and p["name"] == "Жёлоб"
    assert c.patch("/api/products/ZHK-1", json={"name": "Жёлоб 2м", "channel": "FBO+FBS"}).status_code == 200
    p = next(p for p in c.get("/api/products").json() if p["sku"] == "ZHK-1")
    assert (p["name"], p["channel"]) == ("Жёлоб 2м", "FBO+FBS")
    assert c.patch("/api/products/ZHK-1", json={"name": " ", "channel": " "}).status_code == 400
    assert c.patch("/api/products/ZHK-1", json={"name": "x", "channel": "ZZZ"}).status_code == 400
    assert c.patch("/api/products/NOPE", json={"name": "x", "channel": " "}).status_code == 404
    assert any(h["type"] == "PRODUCT_UPDATED" for h in c.get("/api/history").json())


def test_one_sku_one_product(c):
    r = c.post("/api/receipts", json={"warehouse_id": 1, "sku": "SKU-200", "qty": 1, "name": "Органайзер"})
    assert r.status_code == 409 and "SKU-101" in r.json()["detail"]
    assert all(p["sku"] != "SKU-200" for p in c.get("/api/products").json())
    assert c.patch("/api/products/SKU-102", json={"name": "Органайзер", "channel": " "}).status_code == 409
    assert c.patch("/api/products/SKU-102", json={"name": "Контейнер", "channel": " "}).status_code == 200


# ---- 2. Авторизация и защита сессий (8 тестов) ----

@pytest.fixture()
def auth_client(monkeypatch):
    monkeypatch.setenv("APP_PASSWORD", "secret-pass")
    monkeypatch.setenv("APP_SECRET", "test-secret-key")
    auth._fails.clear()
    with TestClient(app) as client:
        yield client
    auth._fails.clear()


def test_auth_disabled_allows_access(c):
    assert c.get("/api/me").json() == {"auth": False}
    assert c.get("/api/overview").status_code == 200


def test_auth_redirects_html_and_blocks_api(auth_client):
    assert auth_client.get("/api/me").status_code == 401
    assert auth_client.get("/api/overview").status_code == 401
    html = auth_client.get("/", follow_redirects=False)
    assert html.status_code in (302, 307) and html.headers["location"] == "/login"


def test_auth_login_page_accessible(auth_client):
    assert auth_client.get("/login").status_code == 200


def test_auth_wrong_password_rejected(auth_client):
    r = auth_client.post("/api/login", json={"password": "wrong"})
    assert r.status_code == 401
    assert auth_client.get("/api/overview").status_code == 401


def test_auth_valid_login_sets_cookie_and_grants_access(auth_client):
    r = auth_client.post("/api/login", json={"password": "secret-pass"})
    assert r.status_code == 200 and r.json() == {"ok": True}
    assert auth_client.get("/api/overview").status_code == 200


def test_auth_logout_revokes_access(auth_client):
    auth_client.post("/api/login", json={"password": "secret-pass"})
    assert auth_client.get("/api/overview").status_code == 200
    assert auth_client.post("/api/logout").status_code == 200
    assert auth_client.get("/api/overview").status_code == 401


def test_auth_tampered_cookie_rejected(auth_client):
    auth_client.cookies.set(auth.COOKIE, "forged.token.value")
    assert auth_client.get("/api/overview").status_code == 401


def test_auth_rate_limit_locks_after_repeated_failures(auth_client):
    for _ in range(auth.MAX_FAILS):
        assert auth_client.post("/api/login", json={"password": "bad"}).status_code == 401
    locked = auth_client.post("/api/login", json={"password": "secret-pass"})
    assert locked.status_code == 429

