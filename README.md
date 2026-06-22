# FastAPI AI 视频任务骨架

这是一个基于 FastAPI 的异步任务最小可用骨架，用来模拟 AI 视频生成 SaaS 的任务提交、进度查询、自动重试、幂等提交、同类型任务并发限制、SSE 进度推送和取消任务。

## 技术选型

- FastAPI：提供 HTTP API 和 OpenAPI 文档。
- SQLAlchemy Async + MySQL：任务记录持久化到本地 MySQL，测试也跑 MySQL。
- 纯 asyncio 后台任务：本题重点是异步任务架构骨架，不引入 Celery/Redis 可以减少本地启动成本，便于现场说明和修改。
- asyncio.Semaphore：按 `task_type` 建立同类型任务并发限制。默认 `JOB_CONCURRENCY_LIMIT=1`，模拟一块 GPU 同一时间只能跑一个同类型任务。
- SSE：任务进度是服务端到客户端的单向推送，SSE 比 WebSocket 更轻，浏览器原生支持。

## 本地启动

先创建 MySQL 数据库：

```powershell
mysql -uroot -p -e "CREATE DATABASE IF NOT EXISTS fastapi_jobs DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;"
```

安装依赖：

```powershell
python -m pip install -r requirements-dev.txt
```

设置数据库连接并启动服务：

```powershell
$env:DATABASE_URL="mysql+aiomysql://root:你的密码@127.0.0.1:3306/fastapi_jobs"
uvicorn app.main:create_app --factory --reload
```

服务启动后访问：

- API 文档：http://127.0.0.1:8000/docs
- SSE 地址：`GET /jobs/{job_id}/events`

## 接口说明

### 提交任务

`POST /jobs`

Headers：

| 名称 | 必填 | 说明 |
| --- | --- | --- |
| `Content-Type` | 是 | 固定为 `application/json` |
| `Idempotency-Key` | 否 | 幂等 key。重复提交同一个 key 会返回已存在的任务 |

Body：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `source_url` | string | 是 | 视频或素材地址；当前实现只保存字段，不真实下载 |
| `task_type` | string | 否 | 任务类型，默认 `default`；同类型任务会受并发限制 |
| `parameters` | object | 否 | 处理参数，例如清晰度、模板等 |
| `client_request_id` | string | 否 | 请求体里的幂等 id；不传 `Idempotency-Key` 时可用它做幂等 |

注意：`Idempotency-Key` 和 `client_request_id` 至少传一个。

示例：

```powershell
curl -X POST http://127.0.0.1:8000/jobs `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: demo-key-001" `
  -d "{\"source_url\":\"https://example.com/video.mp4\",\"task_type\":\"video\",\"parameters\":{\"quality\":\"high\"},\"client_request_id\":\"client-001\"}"
```

返回重点字段：

| 字段 | 说明 |
| --- | --- |
| `job_id` | 任务 id，后续查询、取消、订阅进度都用它 |
| `status` | 当前状态 |
| `progress` | 进度百分比 |
| `attempts` | 已实际执行次数，包含首次执行和重试 |

### 查询单个任务

`GET /jobs/{job_id}`

Path 参数：

| 名称 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `job_id` | string | 是 | 提交任务时返回的任务 id |

示例：

```powershell
curl http://127.0.0.1:8000/jobs/{job_id}
```

### 查询任务列表

`GET /jobs`

Query 参数：

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `status` | string | 否 | 无 | 按状态筛选，可选 `PENDING`、`RUNNING`、`RETRYING`、`SUCCESS`、`FAILED`、`CANCELLED` |
| `page` | integer | 否 | `1` | 页码 |
| `page_size` | integer | 否 | `10` | 每页数量 |

示例：

```powershell
curl "http://127.0.0.1:8000/jobs?status=RUNNING&page=1&page_size=10"
```

### 取消任务

`POST /jobs/{job_id}/cancel`

Path 参数：

| 名称 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `job_id` | string | 是 | 要取消的任务 id |

示例：

```powershell
curl -X POST http://127.0.0.1:8000/jobs/{job_id}/cancel
```

### 订阅任务进度

`GET /jobs/{job_id}/events`

这是 SSE 推送接口，会持续返回任务进度事件。

Path 参数：

| 名称 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `job_id` | string | 是 | 要订阅的任务 id |

示例：

```powershell
curl -N http://127.0.0.1:8000/jobs/{job_id}/events
```

事件格式示例：

```text
event: job.update
data: {"job_id":"...","status":"RUNNING","progress":25}
```

## 状态机与重试

任务初始状态为 `PENDING`，进入后台执行后变为 `RUNNING`。处理阶段依次为：

1. `download`，进度 25
2. `transcribe`，进度 50
3. `ai_analysis`，进度 75
4. `render`，进度 100

每个阶段默认等待 2 秒，并按 `JOB_FAILURE_PROBABILITY` 模拟失败，默认 30%。失败后进入 `RETRYING`，按指数退避重试，最多 `JOB_MAX_RETRIES=3` 次；仍失败则标记 `FAILED`。成功则标记 `SUCCESS`。调用取消接口后任务标记 `CANCELLED`。

## 配置项

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DATABASE_URL` | `mysql+aiomysql://root:password@127.0.0.1:3306/fastapi_jobs` | MySQL 连接串 |
| `JOB_STAGE_DURATION_SECONDS` | `2.0` | 每个模拟阶段耗时 |
| `JOB_FAILURE_PROBABILITY` | `0.3` | 每阶段失败概率 |
| `JOB_MAX_RETRIES` | `3` | 最大重试次数 |
| `JOB_RETRY_BACKOFF_SECONDS` | `1.0` | 重试基础退避秒数 |
| `JOB_CONCURRENCY_LIMIT` | `1` | 同类型任务最大并发 |
| `JOB_LIST_PAGE_SIZE` | `10` | 默认分页大小 |

## 测试

```powershell
pytest -q
```

测试会创建一个独立的 MySQL 测试库并自动清理，覆盖：

- 提交任务后能查询到任务，并最终成功
- 重复 `Idempotency-Key` 不重复创建任务
- 同一个 `Idempotency-Key` 即使请求体变化，也返回第一次创建的任务
- 取消正在运行的任务后状态变为 `CANCELLED`
- 失败后按配置重试，并记录实际执行次数

运行测试前先设置本地 MySQL 连接串：

```powershell
$env:DATABASE_URL="mysql+aiomysql://root:你的密码@127.0.0.1:3306/fastapi_jobs"
pytest -q
```

## 已完成的加分项

- 同类型任务并发限制：用每个 `task_type` 一个 `asyncio.Semaphore` 实现
- 进度实时推送：提供 `GET /jobs/{job_id}/events` SSE 接口
- 取消任务：提供 `POST /jobs/{job_id}/cancel`，支持中断正在跑或等待中的任务
- 可观测性：关键生命周期会输出带 `job_id` 的日志，例如 `=======JOB_START=======`、`=======STAGE_START=======`、`=======JOB_RETRY=======`、`=======JOB_SUCCESS=======`

## AI 工具使用说明

本项目由 Codex 辅助完成：先从题目 PDF 提取需求，再设计 FastAPI 架构、编写测试、实现服务代码和 README。核心设计决策包括数据库选型、幂等语义、信号量并发限制和 SSE 推送。

## 如果再给我半天

我会把纯 `asyncio` 后台任务替换为 Celery + Redis，并用队列路由隔离不同 `task_type`；把同类型并发限制升级为 Redis 分布式锁或 worker 级别资源池；增加 Alembic 迁移、结构化日志、OpenTelemetry trace、SSE 断线续传、任务恢复扫描和 Docker Compose。当前设计更适合单进程 MVP，服务重启后未完成任务不会自动恢复，这是生产化前最需要补的地方。
