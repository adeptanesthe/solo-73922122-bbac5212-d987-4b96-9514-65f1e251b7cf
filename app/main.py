"""券商模拟盘 · 股票转仓 API.

规则要点:
- 单标的(SYMBOL)、两账户(TRANSFER_FROM -> TRANSFER_TO)单向转仓, 每次只挂一笔在途转仓。
- 账户用"合成买入批次"开账: 每批含买入日、批次号、股数、每股成本(整数分)。
- 扣减顺序(冻结/卖出共用): 买入日升序, 同日按批次号升序, 再按批次主键升序兜底。
- 申请转仓即按上述顺序冻结; 在途期间转出方只能卖未冻结股份, 转入方只能卖已到账股份。
- 签收按原冻结顺序转入实收股数(可为 0, 不超过申请股数), 余股解冻;
  到账批次保留原买入日、批次号、成本, 与转入方原有持仓合并后按同一顺序扣减。
- 核对是可选的预检: 核对待冻结批次的耗时期间不占账本写锁, 持仓/冻结不变,
  转入方已到账股份照常可卖, 无需等核对结束。
- 签收失败(校验不通过)时两边持仓与冻结量不变; 同一转仓重复签收只入账一次(幂等)。
- 多进程共用同一 SQLite 卷: 所有写单都以 BEGIN IMMEDIATE 开事务, 在同一把数据库写锁下
  重新读取可用股数/在途单, 后到者一定看到先到者已提交的结果; 仅当账本持续被占用时返回
  503(可重试), 失败的单整体回滚、不改账。
"""
from __future__ import annotations

import os
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from datetime import date, datetime, timezone
from typing import Iterator, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, RedirectResponse
from pydantic import BaseModel, ConfigDict, Field

SYMBOL = os.environ.get("SIMU_SYMBOL", "SIMU")
TRANSFER_FROM = os.environ.get("TRANSFER_FROM", "A")
TRANSFER_TO = os.environ.get("TRANSFER_TO", "B")
ACCOUNTS = (TRANSFER_FROM, TRANSFER_TO)
DEFAULT_DB_PATH = os.environ.get("DB_PATH", "simu.db")
DEFAULT_BUSY_TIMEOUT = float(os.environ.get("DB_BUSY_TIMEOUT", "5"))

SCHEMA = """
CREATE TABLE IF NOT EXISTS lots (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    account     TEXT NOT NULL,
    buy_date    TEXT NOT NULL,              -- ISO 日期, 字典序即时间序
    batch_no    INTEGER NOT NULL,
    qty         INTEGER NOT NULL CHECK (qty >= 0),
    frozen      INTEGER NOT NULL DEFAULT 0 CHECK (frozen >= 0),
    cost_cents  INTEGER NOT NULL,           -- 每股成本, 整数分
    origin      TEXT NOT NULL DEFAULT 'SYNTH',  -- SYNTH=合成开账, TRANSFER=转仓到账
    created_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS transfers (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    from_account  TEXT NOT NULL,
    to_account    TEXT NOT NULL,
    symbol        TEXT NOT NULL,
    qty_requested INTEGER NOT NULL,
    qty_received  INTEGER,                  -- 在途时为 NULL
    status        TEXT NOT NULL,            -- IN_FLIGHT / RECEIVED
    created_at    TEXT NOT NULL,
    received_at   TEXT,
    check_result  TEXT,                     -- 核对结论: VERIFIED / FAILED / null
    checking_at   TEXT                      -- 最近一次核对时间
);
CREATE TABLE IF NOT EXISTS transfer_lots (
    transfer_id  INTEGER NOT NULL REFERENCES transfers(id),
    lot_id       INTEGER NOT NULL REFERENCES lots(id),
    qty_frozen   INTEGER NOT NULL,
    qty_received INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (transfer_id, lot_id)
);
CREATE TABLE IF NOT EXISTS sells (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    account    TEXT NOT NULL,
    symbol     TEXT NOT NULL,
    qty        INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sell_lots (
    sell_id    INTEGER NOT NULL REFERENCES sells(id),
    lot_id     INTEGER NOT NULL REFERENCES lots(id),
    qty        INTEGER NOT NULL,
    cost_cents INTEGER NOT NULL,
    buy_date   TEXT NOT NULL,
    batch_no   INTEGER NOT NULL,
    PRIMARY KEY (sell_id, lot_id)
);
"""

# 冻结/卖出/签收共用的扣减顺序
LOT_ORDER = "buy_date ASC, batch_no ASC, id ASC"


class LedgerBusy(Exception):
    """数据库写锁在 busy timeout 内未拿到, 本次请求可安全重试。"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _is_busy(exc: sqlite3.OperationalError) -> bool:
    code = getattr(exc, "sqlite_errorcode", None)
    if code in (5, 6):  # SQLITE_BUSY / SQLITE_LOCKED
        return True
    message = str(exc).lower()
    return "locked" in message or "busy" in message


class Store:
    """SQLite 存取。

    单进程内保留一把锁只减少同进程争抢; 跨进程一致性完全靠 SQLite 的写锁:
    每个写单先 ``BEGIN IMMEDIATE`` 拿到数据库级写锁, 再读余额/在途单并校验,
    直到提交都持锁。因此两个进程(或同一进程的多个请求)共用同一个库文件时,
    后到者一定看到先到者已提交的扣减/冻结结果, 不会出现"两单都按 100 股校验、都入账"。
    """

    def __init__(self, db_path: str, busy_timeout: Optional[float] = None):
        self.db_path = db_path
        self.busy_timeout = DEFAULT_BUSY_TIMEOUT if busy_timeout is None else busy_timeout
        self.lock = threading.Lock()
        self._local = threading.local()
        directory = os.path.dirname(os.path.abspath(db_path))
        os.makedirs(directory, exist_ok=True)
        self._init_schema()

    def _init_schema(self) -> None:
        """建表 + 旧账本增量迁移; 两进程同时启动时用 busy timeout 重试。"""
        deadline = time.monotonic() + max(self.busy_timeout, 1.0)
        while True:
            try:
                with closing(self.connect()) as conn:
                    conn.executescript(SCHEMA)
                self._migrate()
                return
            except sqlite3.OperationalError as exc:
                if not _is_busy(exc) or time.monotonic() >= deadline:
                    raise
                time.sleep(0.05)

    def _migrate(self) -> None:
        """旧账本续用: 只做可重复的增量迁移, 不重建、不清空已有数据。"""
        with closing(self.connect()) as conn:
            cols = {r["name"] for r in conn.execute("PRAGMA table_info(transfers)")}
            for name in ("check_result", "checking_at"):
                if name not in cols:
                    try:
                        conn.execute(f"ALTER TABLE transfers ADD COLUMN {name} TEXT")
                    except sqlite3.OperationalError as exc:
                        # 另一进程刚加过同名列
                        if "duplicate column" not in str(exc).lower():
                            raise
            # 整个账本最多一条在途转仓的数据库级兜底。
            # 旧库里若已有重复在途单, 建索引会失败, 此时不阻断启动, 应用层校验继续兜底。
            try:
                conn.execute(
                    "CREATE UNIQUE INDEX IF NOT EXISTS ux_transfers_one_inflight"
                    " ON transfers(status) WHERE status = 'IN_FLIGHT'"
                )
            except sqlite3.IntegrityError:
                pass

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        conn.isolation_level = None  # 事务边界由 session() 显式控制
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(f"PRAGMA busy_timeout = {int(self.busy_timeout * 1000)}")
        return conn

    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self.connect()
            self._local.conn = conn
        return conn

    @contextmanager
    def session(self) -> Iterator[sqlite3.Connection]:
        """写单事务: 先拿写锁, 再读最新已提交账本并校验, 异常整体回滚。"""
        conn = self._conn()
        if not self.lock.acquire(timeout=self.busy_timeout):
            raise LedgerBusy()
        try:
            try:
                conn.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                if _is_busy(exc):
                    raise LedgerBusy() from exc
                raise
            try:
                yield conn
                if getattr(conn, "in_transaction", False):
                    try:
                        conn.execute("COMMIT")
                    except sqlite3.OperationalError as exc:
                        try:
                            conn.execute("ROLLBACK")
                        except sqlite3.Error:
                            pass
                        if _is_busy(exc):
                            raise LedgerBusy() from exc
                        raise
            except BaseException:
                if getattr(conn, "in_transaction", False):
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                raise
        finally:
            self.lock.release()

    def read(self) -> sqlite3.Connection:
        """只读查询: 自动提交模式, 每条 SELECT 都读到最新已提交快照。"""
        return self._conn()


# ---------- 请求模型 ----------

class LotIn(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={"examples": [{"buy_date": "2024-01-05", "batch_no": 1, "qty": 1000, "cost_cents": 1050}]}
    )
    buy_date: date = Field(description="买入日 YYYY-MM-DD")
    batch_no: int = Field(ge=0, description="批次号, 同日内按它升序扣减")
    qty: int = Field(gt=0, description="股数")
    cost_cents: int = Field(ge=0, description="每股成本, 整数分")


class TransferIn(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={"examples": [{"from_account": "A", "to_account": "B", "qty": 1200}]}
    )
    from_account: str
    to_account: str
    qty: int = Field(gt=0, description="申请转出股数")


class ReceiptIn(BaseModel):
    model_config = ConfigDict(json_schema_extra={"examples": [{"received_qty": 900}]})
    received_qty: int = Field(ge=0, description="实收股数, 可为 0, 不超过申请股数")


class SellIn(BaseModel):
    model_config = ConfigDict(json_schema_extra={"examples": [{"qty": 400}]})
    qty: int = Field(gt=0, description="卖出股数")


class CheckIn(BaseModel):
    model_config = ConfigDict(json_schema_extra={"examples": [{"hold_ms": 0}]})
    hold_ms: int = Field(
        default=0,
        ge=0,
        le=60000,
        description="模拟托管方核对耗时(毫秒); 等待期间不占账本写锁, 仅用于演示并发",
    )


# ---------- 视图组装 ----------

def _lot_dict(row: sqlite3.Row) -> dict:
    return {
        "lot_id": row["id"],
        "buy_date": row["buy_date"],
        "batch_no": row["batch_no"],
        "cost_cents": row["cost_cents"],
        "qty": row["qty"],
        "frozen": row["frozen"],
        "available": row["qty"] - row["frozen"],
        "origin": row["origin"],
    }


def _transfer_view(conn: sqlite3.Connection, transfer_id: int) -> dict:
    t = conn.execute("SELECT * FROM transfers WHERE id = ?", (transfer_id,)).fetchone()
    if t is None:
        raise HTTPException(404, f"转仓单 {transfer_id} 不存在")
    lines = conn.execute(
        """
        SELECT tl.lot_id, tl.qty_frozen, tl.qty_received,
               l.buy_date, l.batch_no, l.cost_cents
        FROM transfer_lots tl JOIN lots l ON l.id = tl.lot_id
        WHERE tl.transfer_id = ?
        ORDER BY l.buy_date ASC, l.batch_no ASC, l.id ASC
        """,
        (transfer_id,),
    ).fetchall()
    return {
        "transfer_id": t["id"],
        "from_account": t["from_account"],
        "to_account": t["to_account"],
        "symbol": t["symbol"],
        "qty_requested": t["qty_requested"],
        "qty_received": t["qty_received"],
        "status": t["status"],
        "created_at": t["created_at"],
        "received_at": t["received_at"],
        # 核对是可选预检, 独立字段, 不影响原有字段与签收规则
        "check_result": t["check_result"],
        "checking_at": t["checking_at"],
        "lines": [dict(line) for line in lines],
    }


def _sell_view(conn: sqlite3.Connection, sell_id: int) -> dict:
    s = conn.execute("SELECT * FROM sells WHERE id = ?", (sell_id,)).fetchone()
    if s is None:
        raise HTTPException(404, f"卖出单 {sell_id} 不存在")
    lines = conn.execute(
        "SELECT lot_id, buy_date, batch_no, qty, cost_cents FROM sell_lots WHERE sell_id = ? ORDER BY buy_date ASC, batch_no ASC, lot_id ASC",
        (sell_id,),
    ).fetchall()
    lots = [dict(line) for line in lines]
    total_cost = sum(line["qty"] * line["cost_cents"] for line in lots)
    return {
        "sell_id": s["id"],
        "account": s["account"],
        "symbol": s["symbol"],
        "qty": s["qty"],
        "lots": lots,  # 卖出回执: 所用批次与成本
        "total_cost_cents": total_cost,
        "avg_cost_cents": round(total_cost / s["qty"], 4) if s["qty"] else 0,
        "created_at": s["created_at"],
    }


def _available_lots(conn: sqlite3.Connection, account: str) -> list[sqlite3.Row]:
    return conn.execute(
        f"SELECT * FROM lots WHERE account = ? AND qty - frozen > 0 ORDER BY {LOT_ORDER}",
        (account,),
    ).fetchall()


def _available_qty(conn: sqlite3.Connection, account: str) -> int:
    row = conn.execute(
        "SELECT COALESCE(SUM(qty - frozen), 0) AS total FROM lots WHERE account = ?",
        (account,),
    ).fetchone()
    return int(row["total"])


def _recv_lines(conn: sqlite3.Connection, transfer_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        """
        SELECT tl.lot_id, tl.qty_frozen, l.buy_date, l.batch_no, l.cost_cents
        FROM transfer_lots tl JOIN lots l ON l.id = tl.lot_id
        WHERE tl.transfer_id = ?
        ORDER BY l.buy_date ASC, l.batch_no ASC, l.id ASC
        """,
        (transfer_id,),
    ).fetchall()


def _check_account(account: str) -> None:
    if account not in ACCOUNTS:
        raise HTTPException(400, f"未知账户 {account!r}, 本模拟盘仅支持账户 {list(ACCOUNTS)}")


# ---------- 应用工厂 ----------

def create_app(db_path: Optional[str] = None, busy_timeout: Optional[float] = None) -> FastAPI:
    store = Store(db_path or DEFAULT_DB_PATH, busy_timeout=busy_timeout)
    app = FastAPI(
        title="券商模拟盘 · 股票转仓 API",
        version="1.1.0",
        description=(
            f"单标的 `{SYMBOL}`, 账户 `{TRANSFER_FROM}` -> `{TRANSFER_TO}` 单向转仓, 每次只挂一笔。"
            "冻结/卖出按买入日、批次号升序扣减; 签收支持不足额且幂等。"
            "卖出与转仓以受理时(已提交)的可用股数为准; 多进程共用账本, 暂忙时返回 503 可重试。"
        ),
    )

    @app.exception_handler(LedgerBusy)
    async def on_ledger_busy(_request, _exc):
        return JSONResponse(
            status_code=503,
            content={"detail": "账本暂忙(另一进程/请求正在写账), 本次请求未受理、账本未改动, 请稍后重试"},
            headers={"Retry-After": "1"},
        )

    @app.exception_handler(sqlite3.OperationalError)
    async def on_sqlite_error(_request, exc):
        # 只读查询在别的进程提交瞬间也可能短暂取不到锁; 同样提示可重试, 不返回 500
        if _is_busy(exc):
            return JSONResponse(
                status_code=503,
                content={"detail": "账本暂忙(另一进程/请求正在写账), 本次请求未改动账本, 请稍后重试"},
                headers={"Retry-After": "1"},
            )
        return JSONResponse(status_code=500, content={"detail": f"账本读写失败: {exc}"})

    @app.get("/", include_in_schema=False)
    def root():
        return RedirectResponse("/docs")

    @app.get("/health", summary="健康检查(同时确认账本可读)")
    def health():
        conn = store.read()
        conn.execute("SELECT 1").fetchone()
        return {"status": "ok", "db_path": store.db_path}

    # ----- 开账: 合成买入批次 -----
    @app.post("/accounts/{account}/lots", status_code=201, summary="合成买入批次开账")
    def create_lot(account: str, body: LotIn):
        _check_account(account)
        with store.session() as conn:
            cur = conn.execute(
                "INSERT INTO lots (account, buy_date, batch_no, qty, cost_cents, origin, created_at)"
                " VALUES (?, ?, ?, ?, ?, 'SYNTH', ?)",
                (account, body.buy_date.isoformat(), body.batch_no, body.qty, body.cost_cents, _now()),
            )
            row = conn.execute("SELECT * FROM lots WHERE id = ?", (cur.lastrowid,)).fetchone()
            return _lot_dict(row)

    # ----- 持仓查询 -----
    @app.get("/accounts/{account}/position", summary="持仓(含冻结)查询")
    def position(account: str):
        _check_account(account)
        conn = store.read()
        rows = conn.execute(
            f"SELECT * FROM lots WHERE account = ? AND (qty > 0 OR frozen > 0) ORDER BY {LOT_ORDER}",
            (account,),
        ).fetchall()
        lots = [_lot_dict(r) for r in rows]
        return {
            "account": account,
            "symbol": SYMBOL,
            "lots": lots,
            "total_qty": sum(l["qty"] for l in lots),
            "total_frozen": sum(l["frozen"] for l in lots),
            "total_available": sum(l["available"] for l in lots),
        }

    # ----- 卖出: 按买入日/批次号升序扣减未冻结股份, 回执列出所用批次与成本 -----
    @app.post("/accounts/{account}/sells", status_code=201, summary="卖出(回执含批次与成本)")
    def sell(account: str, body: SellIn):
        _check_account(account)
        with store.session() as conn:
            # 写锁内重新读取最新已提交持仓: 可用股数以本次入账时为准
            rows = _available_lots(conn, account)
            available = _available_qty(conn, account)
            if available < body.qty:
                raise HTTPException(
                    409, f"可卖股份不足: 申请卖出 {body.qty}, 可用 {available}(在途冻结部分不可卖)"
                )
            cur = conn.execute(
                "INSERT INTO sells (account, symbol, qty, created_at) VALUES (?, ?, ?, ?)",
                (account, SYMBOL, body.qty, _now()),
            )
            sell_id = cur.lastrowid
            remaining = body.qty
            for r in rows:
                if remaining == 0:
                    break
                take = min(r["qty"] - r["frozen"], remaining)
                conn.execute("UPDATE lots SET qty = qty - ? WHERE id = ?", (take, r["id"]))
                conn.execute(
                    "INSERT INTO sell_lots (sell_id, lot_id, qty, cost_cents, buy_date, batch_no)"
                    " VALUES (?, ?, ?, ?, ?, ?)",
                    (sell_id, r["id"], take, r["cost_cents"], r["buy_date"], r["batch_no"]),
                )
                remaining -= take
            return _sell_view(conn, sell_id)

    @app.get("/accounts/{account}/sells", summary="卖出回执列表")
    def list_sells(account: str):
        _check_account(account)
        conn = store.read()
        ids = [r["id"] for r in conn.execute("SELECT id FROM sells WHERE account = ? ORDER BY id", (account,))]
        return [_sell_view(conn, sid) for sid in ids]

    # ----- 申请转仓: 冻结股份, 每次只挂一笔 -----
    @app.post("/transfers", status_code=201, summary="申请转仓(按买入日/批次号升序冻结)")
    def apply_transfer(body: TransferIn):
        if body.from_account != TRANSFER_FROM or body.to_account != TRANSFER_TO:
            raise HTTPException(400, f"仅支持 {TRANSFER_FROM} -> {TRANSFER_TO} 单向转仓")
        with store.session() as conn:
            # 写锁内判断在途单: 两进程同时申报时只有先拿到锁的一笔会被受理
            inflight = conn.execute(
                "SELECT COUNT(*) AS c FROM transfers WHERE status = 'IN_FLIGHT'"
            ).fetchone()["c"]
            if inflight:
                raise HTTPException(409, "已有在途转仓, 每次只挂一笔, 请签收后再申请")
            # 写锁内重新读取最新已提交可用股数, 冻结以本次入账时为准
            rows = _available_lots(conn, body.from_account)
            available = _available_qty(conn, body.from_account)
            if available < body.qty:
                raise HTTPException(409, f"可转股份不足: 申请 {body.qty}, 可用 {available}")
            cur = conn.execute(
                "INSERT INTO transfers (from_account, to_account, symbol, qty_requested, status, created_at)"
                " VALUES (?, ?, ?, ?, 'IN_FLIGHT', ?)",
                (body.from_account, body.to_account, SYMBOL, body.qty, _now()),
            )
            transfer_id = cur.lastrowid
            remaining = body.qty
            for r in rows:
                if remaining == 0:
                    break
                take = min(r["qty"] - r["frozen"], remaining)
                conn.execute("UPDATE lots SET frozen = frozen + ? WHERE id = ?", (take, r["id"]))
                conn.execute(
                    "INSERT INTO transfer_lots (transfer_id, lot_id, qty_frozen) VALUES (?, ?, ?)",
                    (transfer_id, r["id"], take),
                )
                remaining -= take
            return _transfer_view(conn, transfer_id)

    @app.get("/transfers", summary="转仓单列表")
    def list_transfers():
        conn = store.read()
        ids = [r["id"] for r in conn.execute("SELECT id FROM transfers ORDER BY id")]
        return [_transfer_view(conn, tid) for tid in ids]

    @app.get("/transfers/{transfer_id}", summary="转仓单详情")
    def get_transfer(transfer_id: int):
        return _transfer_view(store.read(), transfer_id)

    # ----- 核对: 只校验待冻结批次, 不动持仓/冻结, 不阻断转入方卖出 -----
    @app.post("/transfers/{transfer_id}/check", summary="核对待冻结批次(预检, 不占写锁)")
    def check_transfer(transfer_id: int, body: Optional[CheckIn] = None):
        hold_ms = (body.hold_ms if body else 0) or 0
        # 模拟托管方核对耗时: 在写锁之外等待, 期间账本可照常受理转入方卖出/转出方卖出
        if hold_ms:
            time.sleep(hold_ms / 1000)
        with store.session() as conn:
            t = conn.execute("SELECT * FROM transfers WHERE id = ?", (transfer_id,)).fetchone()
            if t is None:
                raise HTTPException(404, f"转仓单 {transfer_id} 不存在")
            if t["status"] != "IN_FLIGHT":
                raise HTTPException(409, f"转仓单 {transfer_id} 当前为 {t['status']}, 不能核对")
            lines = _recv_lines(conn, transfer_id)
            total_frozen = sum(line["qty_frozen"] for line in lines)
            problem = None
            if not lines or total_frozen != t["qty_requested"]:
                problem = f"冻结 {total_frozen} 股与申请 {t['qty_requested']} 股不符"
            else:
                for line in lines:
                    lot = conn.execute(
                        "SELECT account, frozen FROM lots WHERE id = ?", (line["lot_id"],)
                    ).fetchone()
                    if lot is None or lot["account"] != t["from_account"] or lot["frozen"] < line["qty_frozen"]:
                        problem = "冻结批次不在转出方账户或冻结量不足"
                        break
            # 核对只写结论标记, 不触碰持仓/冻结
            conn.execute(
                "UPDATE transfers SET check_result = ?, checking_at = ? WHERE id = ?",
                ("FAILED" if problem else "VERIFIED", _now(), transfer_id),
            )
            view = _transfer_view(conn, transfer_id) if not problem else None
        # 事务已提交(失败结论已落账); 再返回业务拒绝, 持仓/冻结保持原样
        if problem:
            raise HTTPException(409, f"核对失败: {problem}; 账本持仓与冻结未改动")
        view["message"] = "核对待冻结批次通过; 持仓与冻结未变动, 可继续签收"
        return view

    # ----- 签收: 按原顺序转入实收股数, 余股解冻; 幂等 -----
    @app.post("/transfers/{transfer_id}/receipt", summary="签收(不足额入账, 余股解冻, 幂等)")
    def receipt(transfer_id: int, body: ReceiptIn):
        with store.session() as conn:
            t = conn.execute("SELECT * FROM transfers WHERE id = ?", (transfer_id,)).fetchone()
            if t is None:
                raise HTTPException(404, f"转仓单 {transfer_id} 不存在")
            if t["status"] == "RECEIVED":
                # 幂等: 同一签收重送只入账一次, 直接返回已入账结果
                if body.received_qty != t["qty_received"]:
                    raise HTTPException(
                        409,
                        f"转仓单 {transfer_id} 已签收 {t['qty_received']} 股, "
                        f"与本次实收 {body.received_qty} 不一致, 持仓未变动",
                    )
                result = _transfer_view(conn, transfer_id)
                result["replay"] = True
                result["message"] = "重复签收: 已入账结果原样返回, 未重复入账"
                return result
            if body.received_qty > t["qty_requested"]:
                raise HTTPException(
                    400,
                    f"实收 {body.received_qty} 超过申请 {t['qty_requested']}, 签收被拒绝, 持仓与冻结未变动",
                )
            lines = _recv_lines(conn, transfer_id)
            remaining = body.received_qty
            for line in lines:
                take = min(line["qty_frozen"], remaining)
                remaining -= take
                # 转出方: 实收部分扣减, 该批冻结全部解除(余股解冻回可卖)
                conn.execute(
                    "UPDATE lots SET qty = qty - ?, frozen = frozen - ? WHERE id = ?",
                    (take, line["qty_frozen"], line["lot_id"]),
                )
                if take:
                    # 转入方到账批次: 保留原买入日、批次号、成本
                    conn.execute(
                        "INSERT INTO lots (account, buy_date, batch_no, qty, cost_cents, origin, created_at)"
                        " VALUES (?, ?, ?, ?, ?, 'TRANSFER', ?)",
                        (t["to_account"], line["buy_date"], line["batch_no"], take, line["cost_cents"], _now()),
                    )
                conn.execute(
                    "UPDATE transfer_lots SET qty_received = ? WHERE transfer_id = ? AND lot_id = ?",
                    (take, transfer_id, line["lot_id"]),
                )
            conn.execute(
                "UPDATE transfers SET status = 'RECEIVED', qty_received = ?, received_at = ? WHERE id = ?",
                (body.received_qty, _now(), transfer_id),
            )
            view = _transfer_view(conn, transfer_id)
            if t["check_result"]:
                view["check_result"] = t["check_result"]
            return view

    return app


app = create_app()
