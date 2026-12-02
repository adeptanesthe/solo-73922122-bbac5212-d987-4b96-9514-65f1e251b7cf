# 券商模拟盘 · 股票转仓 API

FastAPI 接单 + SQLite 存持仓。单标的(`SIMU`)、两账户(`A` → `B`)单向转仓,每次只挂一笔在途转仓。
Docker Compose 起**两个进程共用同一个 SQLite 卷/同一个账本**,接单一致性由数据库写锁保证。

## 规则

- **开账**:用合成买入批次(`POST /accounts/{account}/lots`),每批含买入日、批次号、股数、每股成本(整数分)。
- **扣减顺序**(冻结/卖出/签收共用):买入日升序,同日按批次号升序,再按批次主键兜底。
- **申请转仓**(`POST /transfers`):按上述顺序冻结股份;整个账本已有在途单时拒绝(每次只挂一笔)。
- **在途期间**:转出方只能卖未冻结股份(顺序不变);转入方只能卖已到账股份(在途股份不在其账上)。
- **卖出/冻结以入账时可用股数为准**:每个写单在拿到数据库写锁后重新读取最新已提交持仓与在途单再校验,
  所以两个进程同时卖出/转仓撞单时,后到者看到先到者已提交的扣减,不会"两笔都按 100 股入账"。
- **签收**(`POST /transfers/{id}/receipt`):按原冻结顺序转入实收股数,可为 0、最多为申请股数,余股解冻;
  到账批次保留原买入日、批次号、成本,与转入方原有持仓合并后按同一顺序扣减。
- **核对**(`POST /transfers/{id}/check`,可选预检):按原冻结顺序校验待冻结批次与申请数是否一致、批次是否在
  转出方账户;核对期间**不占账本写锁**,持仓/冻结不变,转入方已到账股份照常可卖,无需等核对结束。
  核对结论记在转仓单的 `check_result` / `checking_at` 字段;核对失败返回 409,账本持仓/冻结照旧。
- **失败与幂等**:签收校验失败(如实收 > 申请)时两边持仓与冻结照旧(事务回滚);同一转仓重复签收只入账一次,
  重送返回原结果。业务拒绝沿用原接口的 400/409;账本被另一进程长期占用时返回 **503 + `Retry-After: 1`**,
  提示可重试,失败的单不改账。
- **卖出回执**(`POST /accounts/{account}/sells`):列出所用批次(买入日、批次号、股数、每股成本)与总成本。

## 启动(两个进程共用账本)

```bash
docker compose up --build
# api-1: http://localhost:8000/docs
# api-2: http://localhost:8001/docs
```

两个服务(两个容器/两个进程)挂同一个命名卷 `simu-data`,指向同一个 `/data/simu.db`;
在任一端入账后,另一端立即可见。数据文件由 `DB_PATH` 指定,写锁等待由 `DB_BUSY_TIMEOUT`(秒,默认 5)控制。

本地开发(不用 Docker):

```bash
pip install -r requirements-dev.txt
uvicorn app.main:app --reload        # http://localhost:8000/docs
python -m pytest tests/ -v           # 含两个独立进程的多进程并发自测
./scripts/demo.sh                    # 对运行中的两个服务重放并发演示
```

旧账本可直接续用:`create_app` 启动时做可重复增量迁移(补 `check_result`/`checking_at` 列与在途单唯一索引),
不重建、不清空已有数据,原 API 字段、签收与重送规则不变。

## 在 /docs 演示:两进程撞单、两笔转仓同时申报、核对期间卖出

打开任一实例的 `/docs`(8000 与 8001 分别是两个进程),用 Try it out 试以下合成请求。
建议 8000 与 8001 交替操作,以真实跨进程;所有请求体都是 `/docs` 里可直接粘贴的示例。

**1. 开账** — `POST /accounts/{account}/lots`

| account | buy_date | batch_no | qty | cost_cents |
|---|---|---|---|---|
| A | 2024-01-05 | 1 | 100 | 1000 |
| B | 2023-12-20 | 1 | 50 | 1500 |

此时 A 只有 100 股,B 有 50 股已到账。

**2. 卖出与转仓撞单** — 8000 上 `POST /accounts/A/sells` body `{"qty":60}`,
同时在 8001 上 `POST /transfers` body `{"from_account":"A","to_account":"B","qty":60}`
→ 只有一笔 201、另一笔 409;`GET /accounts/A/position` 的 `total_available` 不会是负数,
不会出现"卖 60 又冻 60"两笔都入账。

**3. 两笔转仓同时申报** — (若上一步留下在途单,先 `POST /transfers/{id}/receipt` body `{"received_qty":0}` 退回)
8000 `POST /transfers` body `{"from_account":"A","to_account":"B","qty":50}`,
同时 8001 再发一笔同样的 `{"qty":50}` → 只有一笔 201,另一笔 409"已有在途转仓";
`GET /transfers` 只有一条 `IN_FLIGHT`。

**4. 核对期间转入方卖出** — 先完成一笔转仓让 B 有已到账股份:
`POST /transfers` body `{"from_account":"A","to_account":"B","qty":50}`,
再 `POST /transfers/{id}/receipt` body `{"received_qty":50}`(此时 B 有 100 股)。
然后新申请一笔 `{"qty":50}`,在 8000 上 `POST /transfers/{id}/check` body `{"hold_ms":2000}`
(模拟核对耗时 2 秒),在 8001 上立刻 `POST /accounts/B/sells` body `{"qty":50}`
→ 卖出立即 201(不被核对阻塞),核对 200 且 `check_result:"VERIFIED"`;
核对前后 A 的 `total_frozen` 不变,说明核对未动账。

**5. 核对后签收与幂等重送** — `POST /transfers/{id}/receipt` body `{"received_qty":50}`;
再次重送同一 body → 200 且 `replay: true`,B 持仓不重复增加。
重送不同实收数 → 409 且持仓不变。

**6. 账本暂忙** — 正常并发下请求只需等写锁几毫秒;若另一进程长时间占用写锁,
本次请求在同一把锁上最多等 `DB_BUSY_TIMEOUT` 秒,仍拿不到则 503 + `Retry-After: 1`,
响应体 `detail` 提示"账本暂忙…请稍后重试",账本未改动,稍后重发即可。

`scripts/demo.sh` 与上述步骤一一对应,用 curl 并发重放(默认打 8000 与 8001)。

## API 一览

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/accounts/{account}/lots` | 合成买入批次开账 |
| GET | `/accounts/{account}/position` | 持仓(含冻结/可用) |
| POST | `/accounts/{account}/sells` | 卖出,回执含所用批次与成本 |
| GET | `/accounts/{account}/sells` | 卖出回执列表 |
| POST | `/transfers` | 申请转仓(冻结) |
| GET | `/transfers`、`/transfers/{id}` | 转仓单查询 |
| POST | `/transfers/{id}/check` | 核对待冻结批次(预检,不动账) |
| POST | `/transfers/{id}/receipt` | 签收(不足额入账、余股解冻、幂等) |
| GET | `/health` | 健康检查(账本可读) |

账户、标的可用环境变量 `TRANSFER_FROM` / `TRANSFER_TO` / `SIMU_SYMBOL` 调整。
