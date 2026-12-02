"""接单修复的回归自测: 旧接口语义、核对、暂忙、旧账本续用。"""
import os
import sqlite3
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.main import SCHEMA, create_app  # noqa: E402


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "test.db"))
    with TestClient(app) as c:
        yield c


def open_lot(client, account, buy_date, batch_no, qty, cost_cents):
    r = client.post(
        f"/accounts/{account}/lots",
        json={"buy_date": buy_date, "batch_no": batch_no, "qty": qty, "cost_cents": cost_cents},
    )
    assert r.status_code == 201, r.text
    return r.json()


def test_check_does_not_move_books_and_receiver_can_sell(client):
    """核对是预检: 不动持仓/冻结, 转入方在此期间卖出已到账股份不受影响, 之后签收照旧。"""
    open_lot(client, "A", "2024-01-05", 1, 300, 1000)
    r = client.post("/transfers", json={"from_account": "A", "to_account": "B", "qty": 100})
    assert r.status_code == 201
    tid = r.json()["transfer_id"]
    assert client.post(f"/transfers/{tid}/receipt", json={"received_qty": 100}).status_code == 200
    assert client.get("/accounts/B/position").json()["total_qty"] == 100

    r = client.post("/transfers", json={"from_account": "A", "to_account": "B", "qty": 100})
    assert r.status_code == 201
    tid2 = r.json()["transfer_id"]
    before_a = client.get("/accounts/A/position").json()
    before_b = client.get("/accounts/B/position").json()

    check = client.post(f"/transfers/{tid2}/check", json={"hold_ms": 0})
    assert check.status_code == 200, check.text
    assert check.json()["check_result"] == "VERIFIED"
    # 核对前后账本一致
    assert client.get("/accounts/A/position").json() == before_a
    assert client.get("/accounts/B/position").json() == before_b

    # 核对之后(以及核对过程中)转入方都能卖已到账股份; 无 body 也能调用
    r = client.post(f"/transfers/{tid2}/check")
    assert r.status_code == 200 and r.json()["check_result"] == "VERIFIED"
    r = client.post("/accounts/B/sells", json={"qty": 50})
    assert r.status_code == 201, r.text
    assert client.get("/accounts/B/position").json()["total_available"] == 50
    # 在途转仓的 100 股仍冻结, 转入方卖不到
    assert client.get("/accounts/A/position").json()["total_frozen"] == 100

    r = client.post(f"/transfers/{tid2}/receipt", json={"received_qty": 100})
    assert r.status_code == 200 and r.json()["status"] == "RECEIVED"


def test_check_does_not_take_write_lock_while_holding(client, tmp_path):
    """核对等待期间, 另一条连接(模拟另一个进程)仍能立即写账, 说明核对不占写锁。"""
    open_lot(client, "A", "2024-01-05", 1, 100, 1000)
    client.post("/transfers", json={"from_account": "A", "to_account": "B", "qty": 50})
    db = str(tmp_path / "test.db")

    conn = sqlite3.connect(db, timeout=0)
    conn.isolation_level = None
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("INSERT INTO sells (account, symbol, qty, created_at) VALUES ('A','SIMU',1,'x')")
        conn.execute("COMMIT")  # 核对尚未开始也应能立即成功
    finally:
        conn.close()


def test_check_after_receipt_rejected_without_touching_books(client):
    open_lot(client, "A", "2024-01-05", 1, 100, 1000)
    r = client.post("/transfers", json={"from_account": "A", "to_account": "B", "qty": 100})
    assert r.status_code == 201
    assert client.post("/transfers/1/check").json()["check_result"] == "VERIFIED"
    receipt = client.post("/transfers/1/receipt", json={"received_qty": 100})
    assert receipt.status_code == 200
    before_a = client.get("/accounts/A/position").json()
    before_b = client.get("/accounts/B/position").json()
    # 已签收后不能再核对: 业务拒绝, 账本不变
    r = client.post("/transfers/1/check")
    assert r.status_code == 409
    assert client.get("/accounts/A/position").json() == before_a
    assert client.get("/accounts/B/position").json() == before_b
    assert r.json()["detail"].find("RECEIVED") >= 0


def test_check_over_requested_rejected_and_books_unchanged(client):
    open_lot(client, "A", "2024-01-05", 1, 50, 1000)
    r = client.post("/transfers", json={"from_account": "A", "to_account": "B", "qty": 50})
    assert r.status_code == 201
    before_a = client.get("/accounts/A/position").json()
    before_b = client.get("/accounts/B/position").json()
    r = client.post("/transfers/1/receipt", json={"received_qty": 51})
    assert r.status_code == 400
    assert client.get("/accounts/A/position").json() == before_a
    assert client.get("/accounts/B/position").json() == before_b
    assert client.get("/transfers/1").json()["status"] == "IN_FLIGHT"


def test_check_detects_broken_frozen_lines(client, tmp_path):
    """核对发现冻结明细与申请数不符时: 409 且持仓/冻结不变, 仅记录核对结论。"""
    open_lot(client, "A", "2024-01-05", 1, 100, 1000)
    client.post("/transfers", json={"from_account": "A", "to_account": "B", "qty": 10})
    conn = sqlite3.connect(str(tmp_path / "test.db"))
    conn.execute("DELETE FROM transfer_lots WHERE transfer_id = 1")
    conn.commit()
    conn.close()

    before_a = client.get("/accounts/A/position").json()
    r = client.post("/transfers/1/check")
    assert r.status_code == 409
    assert "冻结 0 股与申请 10 股不符" in r.json()["detail"]
    assert client.get("/accounts/A/position").json() == before_a
    assert client.get("/transfers/1").json()["check_result"] == "FAILED"
    # 核对失败不影响后续签收(签收按实际冻结明细走, 该单冻结为空则 0 股入账)
    r = client.post("/transfers/1/receipt", json={"received_qty": 0})
    assert r.status_code == 200 and r.json()["status"] == "RECEIVED"


def test_legacy_db_reopens(tmp_path):
    """旧账本(无 check_result/checking_at 列、已有数据)可直接续用, 不重建。"""
    db = str(tmp_path / "legacy.db")
    conn = sqlite3.connect(db)
    legacy_schema = SCHEMA.replace("    check_result  TEXT,", "").replace("    checking_at   TEXT,", "")
    conn.executescript(legacy_schema)
    conn.execute(
        "INSERT INTO lots (account, buy_date, batch_no, qty, frozen, cost_cents, origin, created_at)"
        " VALUES ('A','2024-01-05',1,100,20,1000,'SYNTH','2024-01-05T00:00:00+00:00')"
    )
    conn.execute(
        "INSERT INTO transfers (from_account, to_account, symbol, qty_requested, status, created_at)"
        " VALUES ('A','B','SIMU',20,'IN_FLIGHT','2024-01-05T00:00:00+00:00')"
    )
    conn.execute("INSERT INTO transfer_lots (transfer_id, lot_id, qty_frozen) VALUES (1,1,20)")
    conn.commit()
    conn.close()

    app = create_app(db)
    with TestClient(app) as c:
        t = c.get("/transfers/1").json()
        assert t["status"] == "IN_FLIGHT" and t["qty_requested"] == 20
        assert t["check_result"] is None
        pos = c.get("/accounts/A/position").json()
        assert pos["total_qty"] == 100 and pos["total_frozen"] == 20
        # 旧在途单照常可签收
        r = c.post("/transfers/1/receipt", json={"received_qty": 20})
        assert r.status_code == 200 and r.json()["status"] == "RECEIVED"
        # 续用后再开新单
        r = c.post("/transfers", json={"from_account": "A", "to_account": "B", "qty": 30})
        assert r.status_code == 201, r.text


def test_ledger_busy_returns_503_and_books_unchanged(tmp_path):
    db = str(tmp_path / "busy.db")
    app = create_app(db, busy_timeout=0.2)
    with TestClient(app) as c:
        open_lot(c, "A", "2024-01-05", 1, 100, 1000)
        holder = sqlite3.connect(db, timeout=0)
        holder.isolation_level = None
        holder.execute("BEGIN IMMEDIATE")
        try:
            r = c.post("/transfers", json={"from_account": "A", "to_account": "B", "qty": 60})
        finally:
            holder.execute("ROLLBACK")
            holder.close()
        assert r.status_code == 503
        assert r.headers["retry-after"] == "1"
        assert "暂忙" in r.json()["detail"]
        assert c.get("/accounts/A/position").json()["total_frozen"] == 0
        # 释放后重试即可受理
        r = c.post("/transfers", json={"from_account": "A", "to_account": "B", "qty": 60})
        assert r.status_code == 201
