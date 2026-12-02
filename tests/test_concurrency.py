"""多进程共用同一 SQLite 账本的接单自测。

两个独立 OS 子进程各自实例化 Store(独立连接、独立进程内锁)指向同一个库文件,
由父进程把请求同时投递给它们, 验证:
- 卖出与转仓撞单: 只有一笔按 100 股受理, 不会两笔都入账;
- 两笔卖出同时到达: 只入账一笔;
- 两笔签收同时重送: 只入账一次;
- 两笔转仓同时申报: 只有一笔成为在途单;
- 核对期间转入方卖出已到账股份: 卖出立即成功, 核对照常完成;
- 账本被长期占用时: 返回 503 可重试, 且不改账。
"""
import multiprocessing as mp
import os
import sys
import time
import traceback

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


class Worker(mp.Process):
    """独立进程里的 API 服务; 父进程通过队列把请求转给它处理。"""

    def __init__(self, db_path: str, request_q, response_q, ready):
        super().__init__(daemon=True)
        self.db_path = db_path
        self.request_q = request_q
        self.response_q = response_q
        self.ready = ready

    def run(self):  # pragma: no cover - 子进程内执行
        from fastapi.testclient import TestClient

        from app.main import create_app

        app = create_app(self.db_path)
        client = TestClient(app)
        self.ready.set()
        while True:
            item = self.request_q.get()
            if item is None:
                break
            req_id, method, path, body = item
            try:
                started = time.monotonic()
                r = client.request(method, path, json=body)
                elapsed = time.monotonic() - started
                payload = {"status": r.status_code, "json": r.json() if r.content else None,
                           "headers": dict(r.headers), "elapsed": elapsed}
            except Exception:  # pragma: no cover
                payload = {"error": traceback.format_exc()}
            self.response_q.put((req_id, payload))


class Cluster:
    def __init__(self, db_path: str, size: int = 2):
        self.ctx = mp.get_context("fork")
        self.size = size
        self.request_qs = [self.ctx.Queue() for _ in range(size)]
        self.response_q = self.ctx.Queue()
        self.ready = [self.ctx.Event() for _ in range(size)]
        self.workers = [
            Worker(db_path, self.request_qs[i], self.response_q, self.ready[i]) for i in range(size)
        ]
        self.next_id = 0
        self.pending = {}

    def start(self):
        for w in self.workers:
            w.start()
        for ev in self.ready:
            assert ev.wait(20), "子进程未就绪"

    def stop(self):
        for q in self.request_qs:
            q.put(None)
        for w in self.workers:
            w.join(timeout=3)
            if w.is_alive():
                w.terminate()
                w.join(timeout=3)

    def submit(self, worker_idx: int, method: str, path: str, body=None):
        self.next_id += 1
        rid = self.next_id
        self.request_qs[worker_idx].put((rid, method, path, body))
        return rid

    def collect(self, rids, timeout: float = 20.0):
        deadline = time.monotonic() + timeout
        while len(self.pending) < len(rids):
            remaining = deadline - time.monotonic()
            assert remaining > 0, "子进程响应超时"
            rid, payload = self.response_q.get(timeout=remaining)
            self.pending[rid] = payload
        return [self.pending.pop(rid) for rid in rids]


@pytest.fixture()
def cluster(tmp_path):
    c = Cluster(str(tmp_path / "shared.db"))
    c.start()
    try:
        yield c
    finally:
        c.stop()


def call(cluster, idx, method, path, body=None):
    rid = cluster.submit(idx, method, path, body)
    return cluster.collect([rid])[0]


def call_both(cluster, req_a, req_b):
    """两个进程同时发请求(先都入队, 再统一收集)。"""
    rid_a = cluster.submit(0, *req_a)
    rid_b = cluster.submit(1, *req_b)
    return cluster.collect([rid_a, rid_b])


def open_lot(cluster, idx, account, buy_date, batch_no, qty, cost_cents):
    r = call(cluster, idx, "POST", f"/accounts/{account}/lots",
             {"buy_date": buy_date, "batch_no": batch_no, "qty": qty, "cost_cents": cost_cents})
    assert r["status"] == 201, r


def test_sell_and_transfer_collide_on_100_shares(cluster):
    open_lot(cluster, 0, "A", "2024-01-05", 1, 100, 1000)

    # 两个进程同时受理: 一个卖 60, 一个转仓 60, 账上只有 100 股
    sell_r, transfer_r = call_both(
        cluster,
        ("POST", "/accounts/A/sells", {"qty": 60}),
        ("POST", "/transfers", {"from_account": "A", "to_account": "B", "qty": 60}),
    )
    codes = sorted([sell_r["status"], transfer_r["status"]])
    assert codes == [201, 409], (sell_r, transfer_r)
    pos_a = call(cluster, 0, "GET", "/accounts/A/position")["json"]
    sells = call(cluster, 0, "GET", "/accounts/A/sells")["json"]
    transfers = call(cluster, 0, "GET", "/transfers")["json"]
    inflight = [t for t in transfers if t["status"] == "IN_FLIGHT"]

    # 无论谁先到: 只入账一笔 60, 不会两笔都进账
    assert len(sells) + len(inflight) == 1
    if sells:
        assert pos_a["total_qty"] == 40 and pos_a["total_frozen"] == 0
        assert pos_a["total_available"] == 40
    else:
        assert inflight[0]["qty_requested"] == 60
        assert pos_a["total_qty"] == 100 and pos_a["total_frozen"] == 60
        assert pos_a["total_available"] == 40
    assert pos_a["total_available"] >= 0 and pos_a["total_frozen"] <= pos_a["total_qty"]


def test_two_sells_at_once_only_one_books(cluster):
    open_lot(cluster, 0, "A", "2024-01-05", 1, 100, 1000)
    r1, r2 = call_both(
        cluster,
        ("POST", "/accounts/A/sells", {"qty": 60}),
        ("POST", "/accounts/A/sells", {"qty": 60}),
    )
    assert sorted([r1["status"], r2["status"]]) == [201, 409], (r1, r2)
    pos_a = call(cluster, 1, "GET", "/accounts/A/position")["json"]
    sells = call(cluster, 1, "GET", "/accounts/A/sells")["json"]
    assert len(sells) == 1 and pos_a["total_qty"] == 40


def test_two_receipts_at_once_book_once(cluster):
    open_lot(cluster, 0, "A", "2024-01-05", 1, 100, 1000)
    r = call(cluster, 0, "POST", "/transfers", {"from_account": "A", "to_account": "B", "qty": 100})
    assert r["status"] == 201, r
    r1, r2 = call_both(
        cluster,
        ("POST", "/transfers/1/receipt", {"received_qty": 100}),
        ("POST", "/transfers/1/receipt", {"received_qty": 100}),
    )
    assert sorted([r1["status"], r2["status"]]) == [200, 200], (r1, r2)
    assert sum(1 for r in (r1, r2) if r.get("json", {}).get("replay")) == 1
    pos_b = call(cluster, 0, "GET", "/accounts/B/position")["json"]
    assert pos_b["total_qty"] == 100  # 只入账一次
    pos_a = call(cluster, 0, "GET", "/accounts/A/position")["json"]
    assert pos_a["total_qty"] == 0 and pos_a["total_frozen"] == 0


def test_two_transfers_at_once_only_one_inflight(cluster):
    open_lot(cluster, 0, "A", "2024-01-05", 1, 1000, 1000)

    r1, r2 = call_both(
        cluster,
        ("POST", "/transfers", {"from_account": "A", "to_account": "B", "qty": 400}),
        ("POST", "/transfers", {"from_account": "A", "to_account": "B", "qty": 400}),
    )
    assert sorted([r1["status"], r2["status"]]) == [201, 409], (r1, r2)

    pos_a = call(cluster, 1, "GET", "/accounts/A/position")["json"]
    transfers = call(cluster, 1, "GET", "/transfers")["json"]
    inflight = [t for t in transfers if t["status"] == "IN_FLIGHT"]
    assert len(transfers) == 1 and len(inflight) == 1
    assert inflight[0]["qty_requested"] == 400
    assert pos_a["total_frozen"] == 400 and pos_a["total_available"] == 600


def test_receiver_sells_during_check(cluster):
    # B 先通过一笔已完成转仓拥有 100 股已到账股份
    open_lot(cluster, 0, "A", "2024-01-05", 1, 200, 1000)
    r = call(cluster, 0, "POST", "/transfers", {"from_account": "A", "to_account": "B", "qty": 100})
    assert r["status"] == 201, r
    tid = r["json"]["transfer_id"]
    r = call(cluster, 0, "POST", f"/transfers/{tid}/receipt", {"received_qty": 100})
    assert r["status"] == 200, r

    # 第二笔转仓在途; 进程0 发起核对并模拟耗时 1.5 秒, 进程1 同时卖 B 已到账股份
    r = call(cluster, 0, "POST", "/transfers", {"from_account": "A", "to_account": "B", "qty": 100})
    assert r["status"] == 201, r
    transfer2 = r["json"]["transfer_id"]
    frozen_before = call(cluster, 1, "GET", "/accounts/A/position")["json"]["total_frozen"]
    assert frozen_before == 100

    rid_check = cluster.submit(0, "POST", f"/transfers/{transfer2}/check", {"hold_ms": 1500})
    time.sleep(0.2)  # 核对已开始、正在"托管方处理"
    rid_sell = cluster.submit(1, "POST", "/accounts/B/sells", {"qty": 50})
    sell_r, check_r = cluster.collect([rid_sell, rid_check])

    assert sell_r["status"] == 201, sell_r
    assert sell_r["elapsed"] < 1.2, f"转入方卖出被核对阻塞了 {sell_r['elapsed']:.2f}s"
    assert check_r["status"] == 200, check_r
    assert check_r["json"]["check_result"] == "VERIFIED"

    pos_a = call(cluster, 1, "GET", "/accounts/A/position")["json"]
    pos_b = call(cluster, 1, "GET", "/accounts/B/position")["json"]
    # 核对不动冻结; B 卖的是已到账 100 股里的 50 股
    assert pos_a["total_frozen"] == 100
    assert pos_b["total_qty"] == 50 and pos_b["total_available"] == 50
    # 转仓仍在途, 之后签收照常入账
    r = call(cluster, 0, "POST", f"/transfers/{transfer2}/receipt", {"received_qty": 100})
    assert r["status"] == 200 and r["json"]["status"] == "RECEIVED"
    pos_b = call(cluster, 0, "GET", "/accounts/B/position")["json"]
    assert pos_b["total_qty"] == 150


def test_ledger_busy_reports_503_and_changes_nothing(cluster, tmp_path):
    open_lot(cluster, 0, "A", "2024-01-05", 1, 100, 1000)

    import sqlite3

    holder = sqlite3.connect(str(tmp_path / "shared.db"))
    holder.isolation_level = None
    holder.execute("BEGIN IMMEDIATE")
    try:
        r = call(cluster, 1, "POST", "/transfers", {"from_account": "A", "to_account": "B", "qty": 60})
        assert r["status"] == 503, r
        assert r["headers"].get("retry-after") == "1"
        assert "暂忙" in r["json"]["detail"]
    finally:
        holder.execute("ROLLBACK")
        holder.close()

    pos_a = call(cluster, 0, "GET", "/accounts/A/position")["json"]
    assert pos_a["total_qty"] == 100 and pos_a["total_frozen"] == 0
    transfers = call(cluster, 0, "GET", "/transfers")["json"]
    assert transfers == []
    # 锁释放后可正常受理
    r = call(cluster, 1, "POST", "/transfers", {"from_account": "A", "to_account": "B", "qty": 60})
    assert r["status"] == 201, r
