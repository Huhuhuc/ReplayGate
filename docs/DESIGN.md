# ReplayGate 设计说明

## 1. 目标与边界

这个项目是为普通后端实习面试做的主项目：用 Go、MySQL、Redis 实现异步任务平台，
以 GameNet 的录像回放校验作为真实 CPU 负载，而不是空转任务或纯 CRUD。

**要证明的三件事**

1. 重复请求不重复创建任务（幂等创建）。
2. Worker 可在租约过期后被接管；被接管的旧 Worker 结果不能覆盖新结果（CAS + 租约 token）。
3. 失败可分类：临时错误指数退避重试，永久错误直接失败；状态、结果、审计事件不丢。

**明确不做**：用户注册登录、任意脚本执行、Kafka、Kubernetes、多地域、跨库分布式事务。

## 2. 组件与数据流

```
client --HTTP--> API
                   |-- Bearer -> tenant
                   |-- Idempotency-Key + payload hash -> MySQL unique key
                   |-- Redis token bucket (fallback: local bucket)
                   |-- validate artifact_id exists
                   v
               MySQL tasks / task_events / artifacts  <----+
                                                          |
worker --claim(SKIP LOCKED, lease token)------------------+
      --heartbeat----------------------------------------+
      --exec replay.verify -> GameNet replay subprocess
      --complete (WHERE token && lease live) / retry / fail
```

API 与 Worker 可以同进程（`all`，本机演示）或分别运行（`api`、`worker`，Compose）。
同一个镜像，两种模式。数据唯一事实来源是 MySQL；Redis 只做限流辅助，不会影响任务最终状态。

## 3. 数据模型

`tasks` 的核心列：

| 列 | 作用 |
|---|---|
| `id` | 32 位随机 hex，任务主键 |
| `tenant_id`, `task_type` | 隔离租户、固定任务类型 `replay.verify` |
| `payload` JSON | 规范化后的 `{"artifact_id":"<sha256>"}` |
| `state` | `queued / running / succeeded / failed` |
| `attempts`, `max_attempts` | 领取时 +1，用于重试上限 |
| `next_run_at` | 退避后的可领取时间 |
| `lease_owner`, `lease_token`, `lease_until` | 领取者、每次领取随机 token、租约到期时间 |
| `result`, `last_error`, `finished_at` | 结果、失败码与说明、终态时间 |
| `idempotency_key`, `request_hash` | 唯一键 `(tenant_id, idempotency_key)`；相同 key 不同请求返回 409 |
| `created_at`, `updated_at` | 审计 |

`task_events` 只追加，每次状态迁移写 `from_state/to_state/attempt/detail`；与状态更新在
同一事务。`artifacts` 保存 SHA-256 和大小，文件内容按摘要存共享卷。

## 4. 领取、提交与故障时序

### 正常领取

事务内 `SELECT ... FOR UPDATE SKIP LOCKED` 选一条 due 的 `queued` 任务，写
`state=running, attempts+1, lease_token=<new random>, lease_until=UTC_TIMESTAMP+lease`，
插入 `queued→running` 事件，提交。另一个事务用 `SKIP LOCKED` 跳过已锁的行，不会双领。

### 租约过期

工作进程被 `SIGKILL`、暂停过久或心跳丢失：

1. 另一 Worker 的领取查询包含 `state='running' AND lease_until<UTC_TIMESTAMP(6)`。
2. attempts 尚有余量：在同一事务里 `running→queued`（detail `lease_expired`），随后重新领取，
   生成新的 token，事件 `queued→running`。
3. attempts 已耗尽：`running→failed`，`last_error='lease expired after max attempts'`。

### 旧 Worker 迟到提交

旧 Worker 执行完了，却忽略租约已过期：

```sql
UPDATE tasks SET state='succeeded', result=?
WHERE id=? AND state='running' AND lease_token=?
  AND lease_until > UTC_TIMESTAMP(6)
```

当前 token 或有效期不匹配 → `RowsAffected=0` → 返回 `ErrLeaseLost`，不写事件，结果丢弃。
只有正在持有有效租约的 Worker 能写 `succeeded`；一个任务因此只有一个成功结果。

### 临时与永久失败

`replay.verify` 的失败分类：

* 可重试：`artifact_io`、`executor_unavailable`、`timeout`。
* 永久失败：`invalid_payload`、`artifact_missing`、`artifact_corrupt`、`invalid_record`（replay 非零退出）。

临时失败把任务置 `queued`，设置 `next_run_at = now + backoff`，写事件；指数退避带小抖动；
达到 `max_attempts` 则 `failed`。永久失败直接 `failed`。

### 优雅关闭

Worker 收到取消时，若正在执行则该尝试结束时不消耗更多 attempts，调用
`ReleaseTask` 把 `running` 回 `queued`（reason `worker_shutdown`）。强制终止来不及释放，
则走租约过期路径。

## 5. Idempotency-Key 语义

- 作用域：`(tenant_id, idempotency_key)` 唯一。
- 请求哈希：`sha256(task_type + "\n" + canonical_payload_json)`。
- 同 key 同 hash：返回原任务，`200`，`created=false`，不重复入队。
- 同 key 不同 hash：`409 idempotency_conflict`。
- 并发插入由唯一约束兜底，重复键的一方回查已有任务。
- **与执行幂等区分**：API 幂等只保证“一个键对应一个任务”；租约 token 才保证“成功结果只提交一次”。

## 6. 限流、准入、输入边界

- Redis Lua 使用 Redis 服务器 `TIME` 计算令牌桶，避免所有 API 实例时钟漂移；键按租户隔离。
- Redis 错误时退到进程内 bucket（可用性优先，但不放行无限制）。
- `MAX_INFLIGHT_PER_TENANT` 是 queued+running 的软配额，防止单个租户无界堆积。
- `POST /v1/artifacts` 读取 `MaxBytesReader`，空 body 拒绝；任务请求上限 64 KiB；
  `decodeStrict` 拒绝未知字段和多个 JSON 值；`replay.verify` 的 `artifact_id` 必须是小写 sha256。
- 工件内容上传后做 SHA-256 校验；Worker 执行前再次校验，防本地文件被替换。
- 不暴露任意命令或路径：Worker 只用固定参数 `<artifact path> quadtree` 调用 `replay`。

## 7. 可观测性

`GET /metrics`（API `:8080`、独立 Worker `:9091`）输出 Prometheus 文本：

- 计数：`tasks_created_total`、`tasks_succeeded_total`、`tasks_failed_total`、
  `task_retries_total`、`lease_reclaims_total`、`rate_limited_total`、
  `rate_limit_fallback_total`、`http_requests_total{status}`；
- 瞬时值：`tasks{state="queued|running|succeeded|failed"}`（查询 MySQL 聚合）；
- 直方图：`queue_wait_seconds`、`run_seconds`、`task_e2e_seconds`（0.01…60s 桶）。

日志为 JSON（`log/slog`），请求带 request id，任务日志带 task id/attempt/worker 与耗时。
`/healthz` 仅进程存活；`/readyz` Ping MySQL，并报告 Redis 是否健康。

## 8. 测试证据与面试可讲点

`go test` 覆盖的故障场景（见 `tests/store_test.go`、`tests/e2e_test.go`）：

- 同幂等键重复创建只产生一个任务、一条创建事件；
- Worker A 领取后租约过期，Worker B 领取任务得到新 token，A 提交被 `ErrLeaseLost`，
  B 提交成功并得到 `queued→running→queued→running→succeeded` 事件链；
- 重试退避期间任务不可领取；耗尽后终态 `failed`；
- 租约过期且 attempts 上限已用完时由领取者标记 `failed`；
- 真实 `replay` 通过、损坏录像/缺失文件永久失败、哈希篡改检测；
- 令牌桶（Redis + 本地降级）；
- HTTP 端到端：上传、幂等冲突、跨租户 404、Worker 执行、结果/事件/metrics。

**面试必答题**

1. *为什么 MySQL 当队列？* 状态和消息不用双写；SKIP LOCKED 足够单库小规模。代价是写入压力；
   更大规模需 MQ/Outbox 与幂等消费者。
2. *为什么不是 exactly-once？* 租约超时可能重复执行；成功提交由 token 条件更新保证只有一次。
   有外部副作用时下游必须用 `task_id` 做幂等。
3. *旧 Worker 怎么被挡住？* 完成 UPDATE 同时校验 token 与 `lease_until > now`；否则 rowcount=0。
4. *Redis 挂了怎么办？* 限流降级到本地桶并打指标；任务状态不依赖 Redis。
5. *吞吐瓶颈在哪？* 当前每 Worker 串行处理、用轮询领取，MySQL 每任务多事务；用指标与压测定界。

## 9. 后续扩展（本期未实现）

- 增加 `POST /v1/tasks/{id}/cancel`（仅 queued 可取消）、任务列表游标分页。
- 批量领取与批量状态更新、长轮询/消息通知、Worker 多节点 benchmark。
- 租户独立配额、API key 哈希存数据库与轮换。
- 对象存储/S3 工件、Prometheus + Grafana 面板、告警。
- 若有外部副作用：Outbox + 幂等下游接口，明确 retryable 分类。
