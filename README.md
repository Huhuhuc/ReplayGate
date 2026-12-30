# ReplayGate

[![CI](https://github.com/Huhuhuc/ReplayGate/actions/workflows/ci.yml/badge.svg)](https://github.com/Huhuhuc/ReplayGate/actions/workflows/ci.yml)

**通用后端项目：一个以租约、幂等和故障恢复为核心的异步任务平台。**

Go 1.23 · MySQL 8.4 · Redis 7 · HTTP/JSON · Docker Compose · Prometheus metrics

项目把「上传录像 → 创建校验任务 → Worker 领取执行 → 幂等提交结果 → 查询/审计」做成完整闭环，
并用一块真实的 GameNet 回放校验作为负载：不是只写一个 CRUD，也不是空转 `sleep`。
核心不变量是：**任务至少执行一次，结果只在仍持有有效租约时提交，且一个任务只有一个成功结果。**

```
Client
  │ HTTP
  ▼
API ──鉴权 / Idempotency-Key / 租户令牌桶(Redis)──▶ MySQL(唯一事实来源) ◀── Worker
                                                      │                     │
                                                      │  任务、事件、工件元数据   ├─ 固定租约领取
                                                      │                     ├─ 心跳续租 / 失败退避
                                                      │                     └─ GameNet replay 子进程
                                                      ▼
                                             MySQL: tasks / task_events / artifacts
```

## 为什么不是普通 CRUD

- **幂等创建**：`(tenant_id, idempotency_key)` 唯一约束；同键同请求返回原任务，同键不同请求返回 `409`。
- **崩溃可恢复**：Worker 通过 `SELECT … FOR UPDATE SKIP LOCKED` 领取任务；租约超时自动回收；
  Worker 被杀后其他 Worker 能接手。
- **旧结果不能覆盖**：每次领取生成新 `lease_token`；完成提交同时校验 token 和租约有效期，
  过期 Worker 的提交影响 0 行并被丢弃。租约只保证至少一次执行，外部副作用须带 `task_id` 做幂等。
- **状态/结果/事件同事务**：创建、领取、成功、失败、重试事件都在同一 MySQL 事务内写入，
  可审计每次状态迁移。
- **可用性细节**：Redis 令牌桶挂掉时降级为进程内令牌桶，不会静默放行；限流不是正确性路径。
- **真实负载**：`replay.verify` 校验录像文件 SHA-256，启动 GameNet `replay` 子进程做逐帧校验；
  非法录像永久失败，超时/基础设施错误可重试。

## 快速体验

### 方式 A：Docker Compose（API、Worker、MySQL、Redis）

需要能拉取 Docker Hub 的 `golang:1.23-bookworm`、`mysql:8.4`、`redis:7-alpine`。
镜像构建时会从公开的 GameNet 仓库固定提交 `02f9583` 编译 `replay`。

```powershell
docker compose -p replaygate up -d --build
python scripts\smoke_test.py --url http://127.0.0.1:8080
```

GitHub Actions 的 `test` 与 `docker-compose` 两个 job 已在 Ubuntu Runner 上通过：
后者实际执行了上面的 Dockerfile 构建、`docker compose up -d --build`、`/readyz` 等待、
HTTP 冒烟和 Worker 指标检查（[首次绿灯运行](https://github.com/Huhuhuc/ReplayGate/actions/runs/52747994194)）。

服务与端口：

| 服务 | 宿主机端口 | 说明 |
|---|---:|---|
| `api` | 8080 | HTTP API，`GET http://127.0.0.1:8080/metrics` |
| `worker` | 9091 | Worker 指标 `/metrics`；容器内 4 并发 Worker |
| `mysql` | 3307 | MySQL 8.4（容器内 3306） |
| `redis` | 6380 | Redis 7（容器内 6379） |

示例 API Key：`tenant-a:dev-key-a`、`tenant-b:dev-key-b`（仅本地演示；部署前务必改掉）。

### 方式 B：本机 Go + 容器化 MySQL/Redis（本机实测使用的方式）

前置：Go 1.23+、Docker、一个可用的 GameNet `replay` 二进制（Linux 编译或 Windows 的 `replay.exe`）。
下面的路径假设 GameNet 和 ReplayGate 在同级目录，且 GameNet 已构建。

```powershell
docker compose -p replaygate up -d mysql redis

$env:REPLAY_BIN = "..\GameNet\build\replay.exe"
$env:ARTIFACT_DIR = ".\data\artifacts"
$env:LISTEN_ADDR = "127.0.0.1:8080"
go run .\cmd\replaygate all
```

另开终端：

```powershell
python scripts\smoke_test.py --url http://127.0.0.1:8080
```

默认 `MYSQL_DSN` 连接 `127.0.0.1:3307`，默认 `REDIS_ADDR` 是 `127.0.0.1:6380`，
与实际 Compose 端口一致。`all` 把 API 和 Worker 放在一个进程里，适合本机演示；
`api` / `worker` 子命令可用同一镜像拆开部署。

## API

认证：`Authorization: Bearer <token>`，也支持 `X-API-Key`。所有任务查询按租户隔离。

### 1. 上传工件

```powershell
curl.exe -X POST http://127.0.0.1:8080/v1/artifacts `
  -H "Authorization: Bearer dev-key-a" `
  -H "Content-Type: application/octet-stream" `
  --data-binary "@testdata/sample.gn"
```

返回 `201`：`{"id":"<sha256>","size":4606,"created":true}`。默认上限 1 MiB，超出返回 `413`。
内容按 SHA-256 寻址，重复上传不会生成第二份文件。

### 2. 创建任务（必须带 Idempotency-Key）

```powershell
curl.exe -X POST http://127.0.0.1:8080/v1/tasks `
  -H "Authorization: Bearer dev-key-a" `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: my-first-task" `
  -d '{"type":"replay.verify","payload":{"artifact_id":"<上一步返回的 id>"}}'
```

新任务返回 `202`：

```json
{"task":{"id":"<32位hex>","type":"replay.verify","state":"queued","attempts":0,
  "max_attempts":3},"created":true}
```

同一 Idempotency-Key + 同一请求返回 `200` 与原任务（`created:false`）；同一键配不同 payload
（或 artifact_id）返回 `409 idempotency_conflict`。

### 3. 查询与事件

| 请求 | 响应 |
|---|---|
| `GET /v1/tasks/{id}` | `{"task":{... "result":{"verified":true,"replay_output":"PASS replay 100 ticks, 1 rooms"}}}` |
| `GET /v1/tasks/{id}/events` | `{"events":[{"from_state":null,"to_state":"queued","attempt":0}, ...]}` |
| `GET /healthz` | 进程存活 |
| `GET /readyz` | MySQL 可用性；Redis 不可用时显示 `unavailable_fallback` 但限流会退到本地 |
| `GET /metrics` | Prometheus 文本格式 |

Worker 成功后的典型事件链：`queued -> running -> succeeded`；
租约过期重领：`running -> queued (lease_expired) -> running -> ...`。

## 数据表

- `tasks`：任务 ID、租户、类型、payload、状态、`attempts/max_attempts`、`next_run_at`、
  `lease_owner/lease_token/lease_until`、`result`、`last_error`、幂等键与请求哈希、时间戳。
  关键索引：唯一 `(tenant_id, idempotency_key)`；领取索引 `(state, next_run_at, id)`。
- `task_events`：只追加的迁移审计（`from_state`, `to_state`, `attempt`, `detail`）。
- `artifacts`：SHA-256、大小、创建时间；文件内容存本地共享卷，API 与 Worker 共用 `ARTIFACT_DIR`。

## 关键算法

### 领取

```sql
SELECT ... FROM tasks
WHERE (state='queued' AND next_run_at <= UTC_TIMESTAMP(6))
   OR (state='running' AND lease_until < UTC_TIMESTAMP(6))
ORDER BY next_run_at, id
LIMIT 1 FOR UPDATE SKIP LOCKED;
```

一个事务内：过期任务先回 `queued`（或 attempts 已耗尽时标记 `failed`），再把它置为
`running`、`attempts+1`、生成新的 `lease_token`、设 `lease_until`，写事件后提交。

### 成功提交

```sql
UPDATE tasks SET state='succeeded', result=?
WHERE id=? AND state='running' AND lease_token=?
  AND lease_until > UTC_TIMESTAMP(6);
```

`RowsAffected()==1` 才插入 `succeeded` 事件并提交；否则返回 `ErrLeaseLost`，结果丢弃。
这模拟的是 Worker 崩溃/卡顿后，旧租约仍持有旧结果但已被其他 Worker 接管的情形。

### 重试与永久失败

- 可重试：`timeout`、`executor_unavailable`、`artifact_io` 等基础设施错误；
  指数退避（`RETRY_BASE` 起步，封顶 `RETRY_MAX`，带小抖动），`attempts` 达到 `max_attempts` 后 `failed`。
- 永久错误：`invalid_record`（replay 返回非零）、`invalid_payload`、`artifact_missing`、`artifact_corrupt`
  等，直接 `failed`，不浪费重试。
- 心跳：Worker 每 `HEARTBEAT_INTERVAL` 续租；续租失败/租约丢失会取消正在执行的子进程。

### 限流与准入

- Redis Lua 令牌桶（按租户）：默认 5 rps、突发 20；超限返回 `429` 和 `Retry-After: 1`。
- Redis 不可用：每个 API 进程用本地令牌桶继续限流并记录 `rate_limit_fallback_total`。
- 每租户在途任务数软上限（`MAX_INFLIGHT_PER_TENANT`，默认 200）；超过返回 `429 queue_full`。
- 工件 1 MiB、任务请求 64 KiB、任务执行 30 s 超时；任务类型只允许固定的 `replay.verify`。

## 配置

| 变量 | 默认（本机） | 说明 |
|---|---|---|
| `MYSQL_DSN` | `replaygate:replaygate@tcp(127.0.0.1:3307)/replaygate?...` | MySQL DSN；Compose 的 API/Worker 指向 `mysql:3306` |
| `REDIS_ADDR` | `127.0.0.1:6380` | Redis 地址 |
| `API_KEYS` | `tenant-a:dev-key-a,tenant-b:dev-key-b` | `tenant:token` 逗号分隔，仅演示用 |
| `REPLAY_BIN` | `replay` | GameNet replay 可执行文件 |
| `ARTIFACT_DIR` | `./data/artifacts` | API 与 Worker 必须共享 |
| `LEASE_DURATION` / `HEARTBEAT_INTERVAL` | `20s` / `5s` | 租约与续租 |
| `WORKER_CONCURRENCY` | `4` | 并发领取的 Worker 数（`all`/`worker`） |
| `MAX_ATTEMPTS` | `3` | 任务最大尝试次数 |
| `RETRY_BASE` / `RETRY_MAX` | `2s` / `60s` | 退避 |
| `TASK_TIMEOUT` | `30s` | replay 子进程超时 |
| `RATE_LIMIT_RPS` / `RATE_LIMIT_BURST` | `5` / `20` | 每租户令牌桶 |
| `MAX_INFLIGHT_PER_TENANT` | `200` | 每租户 queued+running 上限 |
| `MAX_ARTIFACT_BYTES` | `1048576` | 工件大小上限 |
| `LISTEN_ADDR` | `:8080` | API 监听 |
| `WORKER_METRICS_ADDR` | 空 | 仅 `worker` 模式的指标监听，Compose 用 `:9091` |

## 测试与实测

本机 Windows 11 + Go 1.23.4 + Docker Desktop 的 MySQL 8.4/Redis 7；GameNet 的 Windows
`build/replay.exe` 作为 replay 校验器。以下为 2026-12-30 一次实测，不代表生产容量。

### 自动化测试

```powershell
$env:TEST_MYSQL_DSN = "replaygate:replaygate@tcp(127.0.0.1:3307)/replaygate?parseTime=true&loc=UTC&charset=utf8mb4"
$env:TEST_REDIS_ADDR = "127.0.0.1:6380"
$env:TEST_REPLAY_BIN = "..\GameNet\build\replay.exe"
go test -v ./...
```

9 项测试全通过：

- 幂等创建：重复同键返回同任务、仅一条创建事件
- 租约竞争：过期后第二个 Worker 接管并换 `lease_token`；旧 Worker 完成提交被拒（`ErrLeaseLost`）
- 重试退避与耗尽后 `failed`
- 过期租约达到最大次数后 `failed`
- 真实 GameNet replay 成功 / 非法录像为永久错误 / 工件缺失与篡改检测
- Redis 令牌桶与 Redis 故障的本地降级
- HTTP 全链路：上传、Idempotency-Key 冲突、跨租户隔离、Worker 执行、事件链、metrics

无外部依赖的 HTTP 烟雾测试（脚本使用标准库 `urllib`）：

```powershell
python scripts\smoke_test.py --url http://127.0.0.1:8080
```

### 并发短测

`load_test.py` 先上传一个 4,606 字节录像，16 个并发客户端各创建一个任务，随后并行轮询到终态；
本机 `all` 模式、4 个 Worker 并发、`WORKER_POLL_INTERVAL=50ms`、为压测放开限流。

```powershell
python scripts\load_test.py --url http://127.0.0.1:8080 --tasks 100 --concurrency 16
```

实测输出：

```
tasks=100  succeeded=100  failed=0  wall=9.54s
create throughput=58.2/s  p50=244.07ms  p95=283.98ms  p99=288.39ms
e2e (create start → 观察到终态) throughput=10.5/s  p50=4321.77ms  p95=7839.51ms  p99=8058.25ms
```

口径说明：e2e 包括排队等待、4 个 Worker 轮流执行、客户端每 100 ms 轮询的观测延迟和 HTTP
请求开销；不是纯 `replay` 计算时间。任务普遍约 10 ms 级别。单个任务上的 100 并发创建会先从
连接池/MySQL 事务吞吐上得到限制。本次没有调 MySQL durability 参数，也没有用原生 Linux 容器跑
压力测试；结果只用于回归对比，不用于声称 QPS/容量。

## 设计取舍与已知限制

- **MySQL 当队列**：状态、队列、事件只有一个存储，避免 MySQL 与 Redis/MQ 双写丢失或重复通知；
  代价是数据库承担队列写入压力。规模更大时会引入 MQ，但需要 Outbox/幂等消费，而不是直接双写。
- **至少一次 vs 恰好一次**：本系统不声称端到端 exactly-once。租约超时可能使同一任务执行两次；
  replay 校验是纯计算、没有外部副作用，成功结果由租约 token 的 CAS 只允许提交一次。
- **轮询领取**：Worker 每 `WORKER_POLL_INTERVAL` 检查一次；低延迟高吞吐时可以换成长轮询或消息通知，
  当前实现以可解释、可测试为先。
- **单机范围**：未验证多 Worker 节点跨主机时钟/网络分区；时间比较使用 MySQL 的 `UTC_TIMESTAMP(6)`，
  领取用行锁，但仍属于单 MySQL 小规模设计。
- **API Key 是静态配置**，不是完整用户体系；没有取消任务、列表分页、Web 管理台。
- **工件存储是本地共享目录**，不是对象存储；容器重建需保留 `artifacts` 卷。
- **replay 子进程**只接受固定参数、固定任务类型，限制输入大小和超时；未做 OS 级沙箱，
  不应直接对不可信公网开放。
- 限流使用固定全局限额，没有为每个租户配置独立配额；在途任务配额是软限制（并发下可能轻微超限）。

## 目录

```
cmd/replaygate/main.go      命令行：all / api / worker / migrate
internal/config             环境变量配置
internal/model              任务与事件模型
internal/store              MySQL 状态机、租约领取、重试、事件
internal/worker             并发 Worker、心跳、错误分类、退避
internal/executor           replay.verify：哈希校验 + GameNet replay 子进程
internal/httpapi            鉴权、幂等创建、上传、查询、就绪、metrics
internal/ratelimit          Redis Lua 令牌桶 + 本地降级
internal/metrics            无外部依赖的 Prometheus 文本指标
tests/                      MySQL/Redis/HTTP/worker 端到端测试 + 租约故障测试
scripts/smoke_test.py       HTTP 冒烟
scripts/load_test.py        创建 + 完成延迟短测
docs/DESIGN.md              设计取舍、故障时序、扩展路线
.github/workflows/ci.yml    GitHub Actions：Go + MySQL + Redis + 真 replay
```

更详细的设计与面试可讲点见 [docs/DESIGN.md](docs/DESIGN.md)。
