# 设计说明：状态机、事件目录与决策规则

本文补充 README 里没展开的实现细节，方便改代码前先理解约束。

## 1. 步骤相位（phase）

每个步骤在重放后处于一个相位，`phase` 是**派生值**，不落库。

| 相位 | 含义 | 是否终结 |
| --- | --- | --- |
| `pending` | 尚未开始 | 否 |
| `activity_scheduled` | 活动已调度（任务已入队，含重试） | 否 |
| `activity_done` | 活动成功 | 是（可补偿） |
| `activity_failed` | 活动失败但还有重试额度 | 否 |
| `timer_scheduled` | 定时器登记中 | 否 |
| `timer_fired` | 定时器到期 | 是 |
| `waiting_signal` | 等待信号 | 否 |
| `signal_done` | 信号已消费 | 是 |
| `skipped` | `on_error=continue` 跳过 | 是 |
| `failed` | 终态失败（重试耗尽 / 渲染失败 / 信号超时） | 是 |
| `compensating` | 补偿任务在途 | 否 |
| `compensated` | 补偿完成 | 是 |
| `compensation_failed` | 补偿失败（可能继续重试或放弃） | 视尝试次数 |

游标 `cursor` = 第一个非终结步骤的下标，**不存储**。
这样"推进到下一步"不需要额外事件，重放自然收敛。

## 2. 事件目录

| 事件 | 关键字段 | 副作用 |
| --- | --- | --- |
| `WorkflowStarted` | workflow, version, input, tags | 无（实例行已在事务里插入） |
| `ActivityScheduled` | step_id, activity, attempt, input, visible_at, deadline_at | 插入 `activity_tasks`（kind=activity） |
| `ActivityCompleted` | step_id, attempt, result | 任务置 completed |
| `ActivityFailed` | step_id, attempt, error | 任务置 failed |
| `ActivityTimedOut` | step_id, attempt, error | 任务置 timedout（含被租走的） |
| `TimerStarted` | step_id, fire_at | 无 |
| `TimerFired` | step_id, fired_at | 无 |
| `SignalWaitStarted` | step_id, name, deadline_at | 无 |
| `SignalReceived` | name, payload | 无（下一步决策才消费） |
| `SignalConsumed` | step_id, signal_seq, name, payload | 标记信号已消费 |
| `StepTimedOut` | step_id, error | 无（相位落到 failed） |
| `StepSkipped` | step_id, error | 无 |
| `StepFailed` | step_id, error | 无（相位落到 failed，等待路由） |
| `CompensationStarted` | step_id, error, cursor | 实例进入补偿模式 |
| `CompensationScheduled` | step_id, activity, attempt, visible_at | 插入任务（kind=compensation） |
| `CompensationCompleted` / `CompensationFailed` | step_id, attempt, result/error | 任务置 completed/failed |
| `WorkflowCompleted` | output | 实例置 completed |
| `WorkflowFailed` | step_id, error, compensated | 实例置 failed |
| `WorkflowCanceled` | reason, actor | 任务批量置 canceled |

未知事件类型在重放时被忽略（向前兼容）：老版本代码读到新事件不会崩，只是不认这个相位。

## 3. 决策规则（`engine.decide`）

```
status != running            → 无命令
compensating                 → 见 §3.2
cursor == len(steps)         → complete
phase == pending             → activity: schedule(attempt=1)
                               timer:    start_timer(now + duration)
                               signal:   wait_signal(now + timeout)
phase == activity_scheduled  → 到截止时间则 activity_timeout，否则等待
phase == activity_failed     → 还有额度则 schedule(attempt+1)，否则 route_error
phase == failed              → route_error
phase == timer_scheduled     → 到点则 fire_timer，否则等待
phase == waiting_signal      → 有可消费信号则 consume_signal；
                               超时则 signal_timeout，否则等待
```

### 3.1 `route_error`

```
on_error == "continue"   → skip_step
存在已完成的"可补偿"前置步骤 → begin_compensation
否则                      → fail
```

注意 `on_error == "compensate"` 的语义与"存在可补偿步骤"一致：
没有可补偿步骤时仍然是 `fail`（不制造空的补偿流程）。

### 3.2 补偿顺序

从最后一步向前扫：

- 遇到 `compensating` → 等待（不并发补偿，保证逆序严格有序）；
- 遇到 `compensation_failed` 且还有重试额度 → 重新调度；
- 遇到 `activity_done` 且该步骤声明了 `compensate` → 调度补偿；
- 全部扫完 → `fail`（带 `compensated: true`）。

补偿入参：`{input: 原步骤渲染后的入参, result: 该步骤结果, error: 触发补偿的错误}`。
`run_activity` 会按函数签名过滤 kwargs，所以业务补偿函数可以只声明自己关心的参数。

## 4. 并发与一致性

| 场景 | 机制 |
| --- | --- |
| 两个 worker 上报同一任务 | 写事务内先校验 `status='leased'` 且 `lease_owner` 匹配，第二个直接 409 |
| 两个请求同时启动同一 `idempotency_key` | 写事务内先查唯一键；竞态下退化为 `UNIQUE` 冲突后读已有实例 |
| 同实例并发推进 | `UPDATE instances ... WHERE id=? AND seq=?`，rowcount=0 即冲突 |
| 租约过期 | `sweep()` 批量把 `leased` 且过期的任务退回 `pending`，`attempt` 不变 |
| 活动超时 | `sweep()` 只推进 `next_due_at <= now` 的实例，避免全表扫描 |

`next_due_at` 是投影字段：取所有等待相位里最近的截止时间（活动截止 / 定时器到期 / 信号超时），
由 `_sync_instance` 每次推进后重算。没有等待中的截止时间就置 `NULL`，巡检直接跳过。

## 5. 为什么重放要纯

`replay.py` 里禁止：读时钟、读库、随机数、依赖字典以外的全局状态。
一旦引入，同一个事件序列重放两次就可能得到不同状态，"可恢复"这个前提就失效了。
时间相关的判断全部收敛到 `decide(state, spec, now)`：`now` 由调用方给，
测试因此可以用假时钟推进定时器与超时，不必 sleep。

## 6. 已知改进方向

1. **快照**：`InstanceState` 已是纯数据，序列化后存 `instance_snapshots` 即可支持大历史；
2. **多库分片**：`Store.write` 换成按 `instance_id` 分片的 CAS 存储，即可横向扩展；
3. **子工作流**：新增 `type=workflow` 的步骤，父实例等待子实例完成；
4. **定时器堆**：`next_due_at` 目前靠索引扫描，量大时改为时间轮或最小堆。
