# Perennial · 持久化工作流编排引擎

> 用「事件溯源 + 确定性重放」把多步骤业务跑成可恢复、可审计、可回滚的长流程。
> 进程随时可以被杀掉，重启后从事件历史继续；每一步做了什么、为什么失败、回滚到哪，全部有账可查。

---

## 1. 它解决什么问题

把"下单 → 扣库存 → 支付 → 人工审批 → 结算 → 发货"这种跨多个系统的长流程写成
一串 `try/except` 加几张状态表，几乎必然会掉进同一个坑：

| 真实痛点 | 朴素做法的结果 | Perennial 的处理 |
| --- | --- | --- |
| 进程在第 3 步崩溃 | 状态表停在中间态，没人知道第 3 步到底做没做 | 状态由事件历史推导，重启后重放到崩溃点继续 |
| 支付成功但发货失败 | 钱扣了、货没发，靠人肉查日志退款 | 逆序补偿（Saga）：`refund_card` → `release_stock` |
| 第三方接口抖动 | 立刻失败，或重试到把对方打挂 | 指数退避 + 上限重试，退避窗口内任务不可见 |
| 需要人工审批 | 加一个 `status='待审批'` 字段，然后忘记唤醒 | `signal` 步骤：可等待、可超时降级、可提前缓存 |
| worker 挂死 | 任务卡在"处理中"永远不回收 | 租约 + 心跳 + 过期回收，迟到上报被拒绝 |
| 上线改了流程 | 在途订单跑到一半报 `KeyError` | 实例固定版本，新版本只影响新实例 |
| 出了问题要复盘 | 只有一张被覆盖过的状态表 | 每条事件带序号落库，可按序重放与比对 |

一句话：**Perennial 是一台"把状态变更变成不可变事件"的机器**，
你写的是流程，它负责持久化、恢复、重试、补偿和可观测性。

### 界面

![总览](docs/console-overview.png)

实例详情页把「步骤相位（由事件重放得出）+ 事件时间线 + 信号投递」放在一屏里，
排查一个卡住的实例通常只需要看这一页：

![实例详情](docs/console-instance.png)

---

## 2. 架构

```
                       ┌──────────────────────────────────────────┐
   HTTP / 控制台  ───►  │  api.py        鉴权·作用域·限流·路由      │
                       └───────────────┬──────────────────────────┘
                                       │  命令 / 查询
                       ┌───────────────▼──────────────────────────┐
                       │  engine.py                                │
                       │   decide()  ──► 命令（纯函数，可单测）      │
                       │   _apply()  ──► 事件 + 任务行（同事务）     │
                       │   _advance_locked()：决定→追加→再决定 循环  │
                       └───────┬───────────────────────┬──────────┘
                               │                       │
              ┌────────────────▼────────┐   ┌──────────▼─────────────┐
              │ replay.py               │   │ store.py               │
              │ 事件 → 状态（纯函数）     │   │ SQLite/WAL·写锁·事务     │
              │ 无时钟·无随机·无 IO       │   │ 事件表·实例投影·任务队列  │
              └─────────────────────────┘   └──────────┬─────────────┘
                                                       │
        ┌──────────────────────────────────────────────┴───────────────┐
        │                       后台巡检（sweeper 线程）                 │
        │  定时器到期 · 活动超时 · 信号超时 · 活动租约过期回收             │
        └──────────────────────────────────────────────────────────────┘

   周边：registry.py（定义版本/审计哈希链/API Key） security.py（作用域/令牌桶）
        metrics.py（Prometheus 文本）  demo.py（示例流程与本地活动）
```

### 分层职责

| 层 | 文件 | 只做一件事 |
| --- | --- | --- |
| 接口层 | `api.py` | 认证、作用域校验、参数校验、错误码映射 |
| 编排层 | `engine.py` | 决策与落盘，事务边界在这里 |
| 重放内核 | `replay.py` | 事件折叠成状态；**纯函数，不读时钟不读库** |
| 定义/元数据 | `registry.py`、`dsl.py` | DSL 校验、版本不可变、审计链、Key 摘要 |
| 持久化 | `store.py` | 连接复用、写串行化、表结构 |
| 运行时 | `app.py`、`cli.py` | 装配、生命周期、巡检线程、命令行 |

---

## 3. 核心机制

### 3.1 实例 = 一条事件流

```
seq 1  WorkflowStarted      {workflow, version, input}
seq 2  ActivityScheduled    {step_id: validate, attempt: 1, deadline_at: ...}
seq 3  ActivityCompleted    {step_id: validate, result: {...}}
seq 4  ActivityScheduled    {step_id: reserve, attempt: 1}
seq 5  ActivityFailed       {error: "库存不足"}
seq 6  ActivityScheduled    {step_id: reserve, attempt: 2}   ← 退避后重排
seq 7  ActivityFailed       {error: "库存不足"}
seq 8  StepFailed           {...}          ← 重试耗尽
seq 9  CompensationStarted  {cursor: 2}    ← 进入 Saga
...
seq n  WorkflowFailed       {error, compensated: true}
```

实例表的 `status / output / next_due_at` 都是**投影**，可由历史重建；
唯一的事实来源是 `events` 表，只追加、不更新、不删除。

### 3.2 决策循环（一个事务内跑到稳定点）

```
replay(events) → state
loop:
    cmds = decide(state, spec, now)      # 纯函数
    if not cmds: break
    events += apply(cmds)                # 事件 + 任务行，同一事务
    state = fold(state, events.new)
commit                                  # 要么全成，要么全不成
```

好处：`活动完成 → 下一步调度 → 定时器登记` 这类连锁推进不会留下"半截状态"；
代价：一个实例的推进是串行的（同实例并发推进会被 `instances.seq` 乐观守卫挡下）。

### 3.3 活动执行：租约而不是"处理中"

worker 通过 `POST /api/worker/poll` 领取任务，服务端把任务置为 `leased` 并写入
`lease_expires_at`。三条防线：

1. **续租**：慢任务调 `heartbeat`，否则租约到期被回收重排；
2. **错主拒绝**：非持有者上报 → 409；
3. **迟到丢弃**：租约过期后才到的结果 → 409 且不写历史（对端可能已经重做，写进去就是脏数据）。

### 3.4 重试与补偿

- 重试：`retry.max_attempts` / `initial_backoff_ms` / `max_backoff_ms` / `multiplier`，
  退避通过 `visible_at` 实现（任务在窗口内对 worker 不可见），不是 sleep。
- 补偿：步骤声明 `compensate`，失败后**按完成顺序逆序**回滚，
  补偿入参是 `{input, result, error}` 信封——回滚通常需要原始凭据（如支付流水号）。
- 补偿本身也可以按 `retry` 重试；补偿失败会记录 `compensation_failed` 并继续回滚更早的步骤，
  最终实例状态仍是 `failed`，但历史里能看清哪一步没回滚掉。

### 3.5 外部输入：信号

`signal` 步骤用于人工审批 / 外部回调：

- 信号**先到也能缓存**：`SignalReceived` 事件先落库，等步骤激活时再消费（避免"审批人点得比流程快"导致信号丢失）；
- 可设 `signal_timeout_ms`，超时按 `on_error` 降级（`continue` 跳过 / 否则失败）。

### 3.6 版本固定

`(name, version)` 唯一，发布后不可变。实例启动时把版本写进 `WorkflowStarted`，
之后无论定义怎么改，在途实例都按老版本重放——这是"改流程不会炸在途订单"的前提。

---

## 4. 快速开始

### 4.1 本地（Python 3.10+）

```bash
python -m venv .venv && . .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

# 一条命令看完整生命周期（seed + 内置 worker + 巡检，跑完自动退出）
perennial demo

# 或者分开起：控制台 + worker
perennial seed                       # 写演示定义与实例，打印控制台令牌
perennial serve --port 8080          # http://127.0.0.1:8080 （令牌贴右上角）
perennial worker --worker-id w1      # 另开一个终端消费活动
```

`perennial demo` 的输出会呈现四种结局，正好覆盖四条主要路径：

| 实例 | 结局 | 展示的能力 |
| --- | --- | --- |
| A-1001 | `completed` | 全链路成功 + 信号 + 定时器 |
| A-1002 | `running` | 卡在人工审批，等人投递 `risk_approval` |
| A-1003 | `failed`（无补偿） | 库存不足 → 重试耗尽 → 直接失败 |
| BLOCKED-1004 | `failed`（已补偿） | 发货被拦截 → 退款 + 释放库存 |

### 4.2 Docker

```bash
docker compose up --build
# 首次启动自动 seed，控制台在 http://127.0.0.1:8080 ，令牌见容器日志
docker compose logs -f perennial | grep 令牌
```

### 4.3 测试与演练

```bash
pytest -q                     # 86 个单元/集成测试
python scripts/scenarios.py   # 74 项端到端故障/并发断言（自动拉起临时服务）
python scripts/bench.py       # 基础压测
```

---

## 5. API

所有接口除 `/healthz` 外都需要 `Authorization: Bearer <key>`（或 `X-API-Key`）。
交互式文档：`/docs`（OpenAPI 自动生成）。

### 定义

| 方法 | 路径 | 作用域 | 说明 |
| --- | --- | --- | --- |
| POST | `/api/definitions` | `defs:write` | 创建/更新草稿（内容不变则幂等） |
| GET | `/api/definitions` | 任一读权限 | 列出工作流与版本概况 |
| GET | `/api/definitions/{name}?version=` | 任一读权限 | 取定义（默认已发布最新版） |
| GET | `/api/definitions/{name}/versions` | 任一读权限 | 版本历史 |
| POST | `/api/definitions/{name}/publish?version=` | `defs:publish` | 发布，发布后不可变 |

### 实例

| 方法 | 路径 | 作用域 | 说明 |
| --- | --- | --- | --- |
| POST | `/api/instances` | `instances:write` | 启动实例，支持 `idempotency_key` |
| GET | `/api/instances?status=&workflow=&limit=` | `instances:read` | 列表 |
| GET | `/api/instances/{id}` | `instances:read` | 详情（含重放出的步骤相位、任务、信号） |
| GET | `/api/instances/{id}/history?since=` | `instances:read` | 事件历史（增量拉取） |
| GET | `/api/instances/{id}/state` | `instances:read` | 纯重放状态（可用于校验确定性） |
| POST | `/api/instances/{id}/signals` | `instances:write` | 投递信号 |
| POST | `/api/instances/{id}/cancel?reason=` | `instances:write` | 取消（任务作废，重复取消幂等） |

### 活动任务（worker 侧）

| 方法 | 路径 | 作用域 | 说明 |
| --- | --- | --- | --- |
| POST | `/api/worker/poll` | `worker` | 领取任务（可限定 `activities`） |
| POST | `/api/tasks/{id}/heartbeat` | `worker` | 续租 |
| POST | `/api/tasks/{id}/complete` | `worker` | 上报成功 |
| POST | `/api/tasks/{id}/fail` | `worker` | 上报失败（引擎按策略重排） |
| GET | `/api/tasks?status=` | `worker`/读 | 排查用 |

### 运维

| 方法 | 路径 | 作用域 | 说明 |
| --- | --- | --- | --- |
| GET | `/api/overview` | `instances:read` | 总览指标 |
| GET | `/metrics` | 读/`admin` | Prometheus 文本（也支持 `?token=`） |
| GET | `/api/audit`、`/api/audit/verify` | `admin` | 审计链与完整性校验 |
| GET/POST/DELETE | `/api/keys` | `admin` | Key 管理（明文只返回一次） |
| POST | `/api/admin/sweep` | `admin` | 手动巡检一次 |

### 工作流 DSL

```json
{
  "description": "订单履约",
  "output_from": "ship",
  "steps": [
    {
      "id": "reserve",
      "type": "activity",
      "activity": "reserve_stock",
      "input": {"sku": "${input.order.sku}", "qty": "${input.order.qty}"},
      "retry": {"max_attempts": 3, "initial_backoff_ms": 100, "max_backoff_ms": 2000, "multiplier": 2.0},
      "timeout_ms": 5000,
      "compensate": "release_stock",
      "on_error": "fail"
    },
    {"id": "approve", "type": "signal", "signal_name": "risk_approval", "signal_timeout_ms": 60000, "on_error": "continue"},
    {"id": "settle", "type": "timer", "duration_ms": 300},
    {"id": "ship", "type": "activity", "activity": "ship_order", "input": {"order_id": "${input.order.id}"}}
  ]
}
```

- 占位符：`${input.x}`、`${steps.<id>.result.<field>}`；整串只有一个占位符时保留原始类型。
- `type`：`activity`（默认）/ `timer` / `signal`。
- `on_error`：`fail`（有可补偿步骤则先补偿）/ `continue`（跳过继续）/ `compensate`。
- 渲染失败不会 500，而是作为步骤失败进历史（见「设计取舍」）。

---

## 6. 设计取舍

**1）用声明式 DSL 而不是"写任意 Python 代码"。**
代码即流程的框架（如直接用 asyncio）表达力强，但要保证"同一份历史重放出同一状态"，
就必须约束副作用、版本隔离、幂等。DSL 牺牲分支表达力，换来可静态校验、可跨语言 worker、
可安全重放。代价很明确：复杂条件分支需要拆成多个工作流或新增步骤类型。

**2）为什么是 SQLite + 进程级写锁。**
单机形态下 SQLite 的读并发足够，写全部串行化后实测写 p99 从秒级（busy handler 指数退避）
降到几十毫秒。上层所有写操作都经 `Store.write()`（进程内互斥 + `BEGIN IMMEDIATE`），
跨进程仍然安全（库级写锁）。要水平扩展，需要把事件表换成支持 CAS 的存储——
接口边界已经收在 `Store` 与 `_sync_instance` 的 `seq` 守卫上。

**3）乐观并发而不是分布式锁。**
`instances.seq`（= 事件条数）作为 CAS 条件：`UPDATE ... WHERE id=? AND seq=?`，
失败即说明别人已经推进过，重放后重试。整个编排层没有一把全局锁。

**4）失败要进历史，不能变成 500。**
活动上报成功但"下一步输入模板渲染不出来"时，如果直接抛错回滚，worker 会以为上报失败、
而外部世界的副作用（扣款）已经发生了。所以渲染错误被转成 `StepFailed` 事件，
走正常的 `on_error` 策略——**历史必须与外部事实一致**。这个 bug 在第一版里真实存在过。

**5）重放复杂度是 O(事件数)。**
每次推进都从头重放。对本项目量级（单实例数百条事件）足够；上万条事件时应引入
"快照 + 尾部重放"，`InstanceState` 已经是纯数据，加快照不需要改决策层。

**6）补偿不做"完美一致性"。**
补偿是**尽力而为**：补偿失败会记录并继续回滚更早的步骤，最终状态是 `failed`，
靠人工对账兜底。声称 Saga 能保证强一致是不诚实的。

---

## 7. 数据模型

| 表 | 作用 | 关键约束 |
| --- | --- | --- |
| `definitions` | 定义版本（草稿/已发布） | `PRIMARY KEY(name, version)`，发布后不可变 |
| `definition_heads` | 每个工作流的当前发布版本 | 单行指针 |
| `instances` | 实例投影 | `seq` 兼作乐观版本号，`idempotency_key` 唯一 |
| `events` | 事件流（唯一事实来源） | `PRIMARY KEY(instance_id, seq)`，只追加 |
| `activity_tasks` | 活动任务队列 | `UNIQUE(instance_id, step_id, kind, attempt)` 防重复调度 |
| `audit` | 审计哈希链 | `hash = sha256(prev_hash + body)` |
| `api_keys` | 凭据 | 只存 sha256 摘要 |

---

## 8. 验证结果

**测试（86 个，`pytest -q` 全绿）**：DSL 校验、重放确定性、重试/退避、补偿逆序、
`on_error` 分支、信号缓存/超时、定时器、取消幂等、租约回收、并发上报、并发启动、
版本固定、审计链防篡改、作用域与限流、演示脚本全生命周期。

**端到端演练（`scripts/scenarios.py`，74 项断言全部通过，耗时约 4s）**：
定义不可变、正常推进、重试恢复、补偿回滚、跳过、信号缓存、信号超时、定时器、
取消、租约错主、并发幂等启动、并发上报、版本固定、坏模板降级、鉴权、指标、重放一致性。

**压测（Windows 11 / Python 3.12 / 单 uvicorn 进程 / SQLite WAL）**：

| 场景 | 1 并发 | 4 并发 | 8 并发 |
| --- | --- | --- | --- |
| 启动实例（POST /api/instances） | 425 rps / p50 1.5ms | 535 rps / p50 5.5ms | 531 rps / p50 13.7ms |
| 端到端推进（poll+complete，3 步链） | 312 活动/s | 305 活动/s | 294 活动/s |
| 读取实例详情（含重放） | 631 rps / p50 1.1ms | 804 rps / p50 4.9ms | 657 rps / p50 12.0ms |

这是**单进程**的形态上限：加并发只涨延迟不涨吞吐，瓶颈在运行时而非编排逻辑。
写路径全部串行化，是有意用吞吐换确定性。

---

## 9. 目录结构

```
perennial/
├── src/perennial/
│   ├── api.py          # HTTP 路由（定义/实例/任务/运维）
│   ├── app.py          # 装配、生命周期、异常映射、静态控制台
│   ├── cli.py          # serve / seed / demo / worker / tick / key
│   ├── config.py       # 环境变量配置
│   ├── demo.py         # 示例工作流 + 本地活动实现
│   ├── dsl.py          # DSL 解析、校验、占位符渲染
│   ├── engine.py       # 决策 + 落盘 + 任务生命周期 + 巡检
│   ├── errors.py       # 错误码
│   ├── metrics.py      # Prometheus 文本指标
│   ├── registry.py     # 定义版本、审计哈希链、API Key
│   ├── replay.py       # 事件 → 状态（纯函数）
│   ├── security.py     # 作用域、令牌桶
│   ├── store.py        # SQLite 连接/事务/表结构
│   └── static/         # 单页控制台（原生 JS，无构建）
├── tests/              # 86 个用例
├── scripts/            # scenarios.py（演练）/ bench.py（压测）
├── docs/DESIGN.md      # 状态机与事件目录
├── Dockerfile / docker-compose.yml / Makefile
```

---

## 10. 边界与不做什么

- **不做**分布式调度（单写库）；多实例部署需把 `Store.write` 换成支持 CAS 的存储。
- **不做**任意代码分支：DSL 只有顺序 + 活动/定时器/信号，复杂编排请组合多个工作流。
- **不做**跨实例事务：每个实例独立推进，实例间协同用信号或外部事件。
- **补偿不保证强一致**：失败会留痕，需人工对账兜底。
- 内置 worker 只是演示，生产应把 worker 独立部署并用 `worker` 作用域的最小权限 Key。

---

## 11. 许可

MIT
