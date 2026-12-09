# Box Elephant M3a：运行时核心（harness、run 队列、worker、流式、运行 API）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让一个已发布的 agent（模型 + MCP 工具 + skill）能通过 LangGraph Server 线格式的 API 被运行：排队、由 worker 执行、流式输出、断线续流、取消、超时、worker 崩溃后从 checkpoint 恢复。

**Architecture:** 新增子包 `runtime`。`runs` 表就是队列，worker 用 `FOR UPDATE SKIP LOCKED` 领取，Redis 只做唤醒、取消通知和事件缓冲。每个 run 现场用 `create_agent` 构图（不缓存），checkpoint 写入 `langgraph-checkpoint-postgres`。worker 把 `graph.astream` 的输出写进每个 run 一条的 Redis Stream，API 进程读出来推 SSE。人工审批和子 agent 不在本计划内，见 M3b（`2026-12-08-m3b-hitl-subagents.md`）；本计划对用到这些功能的 agent 配置一律拒绝运行。

**Tech Stack:** 在 M2 基础上新增 langgraph（转为直接依赖）、langgraph-checkpoint-postgres、psycopg（binary + pool）、langchain-mcp-adapters；开发依赖新增 langgraph-sdk。

**Spec:** `docs/superpowers/specs/2026-12-07-box-elephant-design.md`（本计划实现 5.2、6.3 的运行部分、6.4 除子 agent 和审批之外的部分、6.5、6.6、6.8 的运行 API、6.10 中的崩溃恢复 / thread 串行 / 续流 / Redis 降级 / SDK 兼容测试）。遗留事项见 `2026-12-08-m2-followups.md`、`2026-12-08-m1-followups.md`，处理结果见文末对照表。

## 已验证的库行为（写计划前用最小样例实测）

版本：langchain 1.5.2、langchain-core 1.9.2、langgraph 1.2.25、langgraph-checkpoint 4.3.2、langgraph-checkpoint-postgres 3.2.1、langgraph-prebuilt 1.1.3、langchain-mcp-adapters 0.3.2、mcp 1.30.0、langgraph-sdk 0.4.14、psycopg 3.3.9。样例在仓库外运行，已删除。

1. `create_agent` 构图一次约 4 毫秒，所以不做图缓存。
2. 自定义的 `context`（`astream(..., context=...)`）不进 checkpoint：在 checkpoint 三张表的全部列里搜不到 context 里的值。
3. `config["metadata"]` 里的自定义键会写进每个 checkpoint 的 metadata，可用来判断“这个 run 是否已经开始写状态”。
4. 执行中取消任务后，`astream(None, config)` 从最近的 checkpoint 继续；被打断的工具会再执行一次（至少一次语义）。
5. 线程里有未完成的工具调用（取消、报错、中断后）时再送新输入，LangGraph 会丢弃挂起的任务，历史里留下没有结果的 tool call；用 `before_agent` 钩子返回 `[RemoveMessage(REMOVE_ALL_MESSAGES), *补齐后的消息]` 可以把缺失的 `ToolMessage` 补在正确位置。
6. `get_chat_model` 返回的 `RunnableWithFallbacks` 可以直接交给 `create_agent`：`bind_tools` 会分别作用到主模型和备用模型，流式模式下回退照常生效。（测试用的假模型，`bind_tools` 必须带 `-> Runnable` 返回标注，否则回退包装不会转发它。）
7. `UsageMetadataCallbackHandler` 放进 `config["callbacks"]` 后，流式调用和嵌套图里的模型调用都会被累计。
8. `convert_mcp_tool_to_langchain_tool(None, tool, connection=...)` 每次工具调用新建一个 MCP 会话并在调用结束时关闭；`connection["httpx_client_factory"]` 可注入受防护的 HTTP 客户端；转换后改 `tool.name` 不影响实际调用的 MCP 工具名。MCP server 不可达时异常会直接抛出，需要 `ToolErrorMiddleware` 转成错误 `ToolMessage`。
9. `ModelCallLimitMiddleware(run_limit=n, exit_behavior="end")` 到上限后追加一条说明消息并正常结束。
10. `httpx.ASGITransport` 会等应用返回后才交出响应体，测不了 SSE；流式测试必须起真实的 HTTP 服务。
11. 工具函数的 `runtime` 参数要标注为 `ToolRuntime[RunContext, Any]`，裸写 `ToolRuntime` 会在每次调用时触发 pydantic 序列化警告。

## Global Constraints

- M2 计划的 Global Constraints 全部继续适用（许可、不出现内部系统名称和本机配置、不按具体名字分支、`ProjectScoped` + 隔离用例、`SessionDep` + `project_scope`、密钥不外泄、租户 URL 只走 `guarded_client`、不执行租户代码、`errors` 模块、以安装版本的源码为准、`uv add` 不写版本号、ruff / mypy 零错误且不用 `# type: ignore`、测试不出网、环境变量前缀 `BE_`）。
- **不得在持有 SQLAlchemy 会话或连接时等待模型调用、MCP 调用、图执行或 Redis 的阻塞读。** 先读完、关掉会话，再做慢操作。
- **worker 侧的队列函数是唯一不带 `Scope` 的数据入口**，只允许出现在 `runtime/queue.py`。worker 领到 run 后用该 run 的 `project_id` 构造 `Scope`，此后加载 agent、模型、MCP server、skill 一律走各模块带作用域的 service。
- **worker 对 run 的每次写入都带条件 `worker_id = 自己 AND status = 'running'`**；影响行数为 0 表示所有权已丢失，立刻放弃，不再写任何东西。
- run 的 `context`（转发凭据）只允许出现在：`runs.context_enc`（加密）和进程内的 `RunContext`。不得进入 checkpoint、事件流、日志、异常信息、`runs.error`。
- 子图的 `checkpointer` 参数永远不传（保持 `None`）。不得传 `True`（M3b 的验证样例证明它会让并行调用互相覆盖）。
- HTTP 客户端的生命周期：模型客户端按 run 创建、run 结束时关闭；MCP 客户端按工具调用创建和关闭。不得缓存或跨 run 共享。
- 运行 API 的线格式以 `langgraph-sdk` 0.4.14 的源码为准。不支持的请求字段不得静默忽略其语义，按 Task 6 的规则返回 422。
- 每个 Task 结束时全量检查必须通过：`cd server && uv run pytest -q && uv run ruff check . && uv run ruff format --check . && uv run mypy src`。

### 模型分配

Task 1、4 用 sonnet 实现；Task 2、3、5、6、7 用 opus 实现。审查一律用 opus。

## Review Focus

设计文档没有明说、但真实使用一定会遇到的输入。每条的测试已写进对应任务。

1. **`Last-Event-ID` 是乱码、或对应的事件已被裁剪 / 已过期**：格式不对返回 422；流已过期且 run 已结束时只回一个 `end` 事件就关闭，不能一直挂着（Task 6）。
2. **MCP 工具名不合模型厂商的规则**：拼上前缀后超过 64 个字符，或含 `[a-zA-Z0-9_-]` 之外的字符，该工具不挂载，其余工具照常可用，不能让整次模型调用被厂商拒绝（Task 3）。
3. **输入不是预期的形状**：`input.messages` 缺失、为空、不是数组、超过 100 条，或 `input` 里带了 `messages` 以外的状态键（如 `jump_to`）→ 422（Task 6）。
4. **agent 依赖的资源运行不了**：模型 / MCP server / skill 已归档、密钥解不开、缺少必需的转发 context 键 → run 以 `error` 结束且错误信息说得清是哪个资源，不含密钥；同一 thread 之后还能再跑（Task 3、5）。
5. **Redis 不可用**：创建 run 照常成功并最终被执行；流式端点回一个 `error` 事件后关闭，不会无限等待（Task 5、6）。

---

## File Structure

```
server/src/box_elephant/
├── settings.py               新增 worker / 流 / 超时相关配置项
├── redis.py                  新增 get_blocking_redis（阻塞读专用）
├── body_limit.py             响应开始后不再计数
├── app.py                    挂载运行 API、lifespan（role=all 时启动 worker）
├── cli.py                    serve --role all|api|worker；migrate 后建 checkpoint 表
├── tenancy/scope.py          接受 X-Api-Key 请求头
├── gateway/providers.py      显式 timeout / max_retries
├── gateway/service.py        close_chat_model 公开；构造中途失败时关闭已建客户端；test_model 修复
├── agents/schemas.py         Limits 增加 compact_at_tokens
└── runtime/
    ├── models.py             Thread、Run
    ├── schemas.py            线格式的请求 / 响应模型
    ├── checkpoint.py         psycopg 连接池 + AsyncPostgresSaver 单例
    ├── queue.py              建 thread / run、领取、心跳、结束、释放、清扫、取消
    ├── events.py             Redis Stream 读写、JSON 序列化、SSE 编码
    ├── tools.py              MCP 工具、skill 工具
    ├── harness.py            RunContext、自写的两个 middleware、build_agent
    ├── worker.py             Worker：主循环、执行、心跳、取消监听、清扫
    └── routes.py             /api/lg/* 运行 API；/api/v1/threads、/api/v1/runs 列表

server/migrations/env.py      导入 runtime.models；autogenerate 忽略 checkpoint 表
server/tests/
├── conftest.py               checkpoint 表初始化；live_app、worker fixture
├── fakes.py                  ScriptedChatModel
├── llm_fixture.py            本地的 OpenAI 兼容假服务（跨进程测试用）
└── runtime/                  test_queue、test_harness、test_events、test_worker、
                              test_run_api、test_sdk_compat、test_recovery、isolation_runtime
```

---

### Task 1：遗留事项与地基

建议模型：sonnet

**Files:**
- Modify: `server/pyproject.toml`、`server/uv.lock`
- Modify: `server/src/box_elephant/settings.py`、`redis.py`、`body_limit.py`、`tenancy/scope.py`、`gateway/providers.py`、`gateway/service.py`
- Modify: `server/tests/conftest.py`、`test_body_limit.py`、`test_isolation_structure.py`、`tenancy/test_scope.py`、`gateway/test_get_chat_model.py`、`test_health.py`

**Interfaces:**
- 依赖：`uv add langgraph langgraph-checkpoint-postgres "psycopg[binary,pool]" langchain-mcp-adapters`，`uv add --dev langgraph-sdk`。
- Produces（`settings.py`，括号内是默认值）：`role: Literal["all","api","worker"]`（`all`）、`worker_concurrency: int`（10）、`poll_interval_seconds: float`（5）、`heartbeat_interval_seconds: float`（10）、`heartbeat_timeout_seconds: float`（60）、`sweep_interval_seconds: float`（30）、`run_max_attempts: int`（3）、`run_timeout_seconds: float`（3600）、`stream_ttl_seconds: int`（600）、`stream_maxlen: int`（10000）、`checkpoint_pool_size: int`（10）、`model_timeout_seconds: float`（120）、`mcp_tool_timeout_seconds: float`（60）。校验：`heartbeat_timeout_seconds` 必须大于 `heartbeat_interval_seconds` 的两倍，否则启动报错 `BE_HEARTBEAT_TIMEOUT_SECONDS must be more than twice BE_HEARTBEAT_INTERVAL_SECONDS`。
- Produces（`redis.py`）：`get_blocking_redis() -> Redis`（`lru_cache`），`socket_timeout = poll_interval_seconds + 20`，`socket_connect_timeout=1`。`BLPOP`、`XREAD BLOCK`、Pub/Sub 只用它；现有 `get_redis()` 的 1 秒超时不变。`conftest._clear_caches` 同步清理。
- Produces（`body_limit.py`）：`limited_receive` 在响应已开始（`started` 为真）后不再累计、不再抛错，原样返回消息。
- Produces（`scope.py`）：`project_scope` 在没有 `Authorization` 头且有 `X-Api-Key` 头时，按 `Bearer <值>` 走 API key 路径。两者都有时以 `Authorization` 为准。
- Produces（`gateway/providers.py`）：三个 builder 都显式传单请求超时 `get_settings().model_timeout_seconds` 和 `max_retries=MODEL_MAX_RETRIES`（模块常量，值 2）。参数名以安装版本为准（ChatAnthropic 的超时字段是 `default_request_timeout`）。
- Produces（`gateway/service.py`）：
  ```python
  async def get_chat_model(db, scope, model_id, params=None, *, secrets: list[str] | None = None) -> ChatModel
  async def close_chat_model(chat: ChatModel) -> None      # 原 _close，改为公开
  ```
  - `secrets` 给出时，把本次解密出的密钥追加进去（调用方用来给错误信息脱敏）。
  - 构造备用模型时抛异常：先关闭已经建好的模型客户端，再向上抛。
  - `test_model`：`db.commit()` 之后的阶段不变；之前的构造阶段改为 `except SQLAlchemyError: raise`，其余 `except Exception` 一律转成 `ok=false`（信息先 `redact` 再截断到 300 个字符）。

- [ ] **Step 1：写失败的测试**

`tests/test_body_limit.py` 追加：
- `test_oversized_body_after_response_start_is_not_an_error`：直接驱动 `BodyLimitMiddleware`，内层应用先 `send` 响应头再连续 `receive` 超过上限的请求体 → 不抛异常，内层应用收到全部消息。

`tests/tenancy/test_scope.py` 追加：
- `test_x_api_key_header`：只带 `X-Api-Key: be_…` 请求 `GET /api/v1/models` → 200；值无效 → 401；同时带一个无效的 `Authorization: Bearer be_bad` 和有效的 `X-Api-Key` → 401。

`tests/test_isolation_structure.py` 追加：
- `test_no_websocket_routes_or_mounts`：递归遍历 `app.routes`，不存在 WebSocket 路由，也不存在 `Mount`。断言信息写明：新增这两类入口的里程碑必须先把鉴权和作用域检查扩展到它们，再放开这条断言。

`tests/gateway/test_get_chat_model.py` 追加：
- `test_builders_set_timeout_and_retries`（参数化三种厂商类型，不打补丁）：返回对象的单请求超时等于 `model_timeout_seconds`，`max_retries == 2`。
- `test_secrets_collector`：`secrets=[]` 传入后包含主模型和备用模型的明文密钥。
- `test_failed_fallback_build_closes_primary`：主模型 builder 返回一个记录 `close()` 调用的假客户端持有者，备用模型 builder 抛 `RuntimeError` → 异常向上抛出，主模型客户端已关闭。
- `test_test_endpoint_builder_error_is_ok_false`：builder 抛 `RuntimeError("boom <密钥明文>")` → `POST /models/{id}/test` 返回 200、`ok` false、`error` 不含密钥明文。

`tests/test_health.py` 追加：
- `test_heartbeat_settings_are_validated`：`heartbeat_interval_seconds=10, heartbeat_timeout_seconds=15` → `ValidationError`，信息含 `more than twice`。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/test_body_limit.py tests/tenancy/test_scope.py tests/test_isolation_structure.py tests/gateway/test_get_chat_model.py tests/test_health.py -q`
Expected: 新增测试 FAIL。

- [ ] **Step 3：实现**

- [ ] **Step 4：运行全量检查**（见 Global Constraints），全部通过。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "chore: M2 follow-ups, runtime settings and dependencies"
```

---

### Task 2：Thread / Run 表、checkpointer、队列服务

建议模型：opus

**Files:**
- Create: `server/src/box_elephant/runtime/{__init__,models,schemas,checkpoint,queue,routes}.py`
- Create: `server/migrations/versions/<自动生成>_runtime.py`
- Modify: `server/migrations/env.py`、`server/src/box_elephant/cli.py`、`app.py`
- Modify: `server/tests/conftest.py`、`server/tests/isolation.py`
- Create: `server/tests/runtime/{__init__,test_queue,isolation_runtime}.py`

**Interfaces:**
- Consumes: `get_engine`、`get_sessionmaker`、`get_redis`、`crypto.encrypt_secret / decrypt_secret`、`errors`、`project_scope`、`scoped`、`SessionDep`、`agents.models.Agent`。
- Produces（表，均为 `IdMixin, ProjectScoped, Base`）：

  | 类 / 表 | 列 |
  |---|---|
  | `Thread` / `threads` | `agent_id: uuid \| None`（FK `agents.id`）、`status: str`（CHECK 名 `status`：`idle`、`busy`、`interrupted`、`error`；默认 `idle`）、`interrupts: list[dict]`（JSONB，默认 `[]`，M3b 使用）、`meta: dict`（JSONB，列名 `metadata`，默认 `{}`）、`updated_at`（带时区，默认 now）。索引 `(project_id, updated_at)` |
  | `Run` / `runs` | `thread_id`（FK `threads.id` CASCADE）、`agent_id`（FK `agents.id`）、`agent_version: int`、`status: str`（CHECK 名 `status`：`pending`、`running`、`success`、`error`、`cancelled`、`interrupted`、`timeout`；默认 `pending`）、`kwargs: dict`（JSONB：`{"input": …, "command": …}`）、`context_enc: str \| None`、`stream_modes: list[str]`（JSONB）、`stream_subgraphs: bool`、`multitask_strategy: str`、`meta: dict`（列名 `metadata`）、`worker_id: str \| None`、`heartbeat_at`、`attempts: int`（默认 0）、`cancel_requested: bool`（默认 false）、`started_at`、`finished_at`、`error: str \| None`、`usage: dict`（JSONB，默认 `{}`）、`catalog_hashes: dict`（JSONB，默认 `{}`）、`updated_at` |

  `runs` 的索引：`(thread_id, created_at)`；部分索引 `ix_runs_pending` 于 `(created_at, id) WHERE status = 'pending'`；**部分唯一索引 `uq_runs_thread_id_running` 于 `(thread_id) WHERE status = 'running'`**（同一 thread 至多一个 running，由数据库兜底）。
  `thread.id` 就是 LangGraph 的 `thread_id`，只由服务端用 `uuid4` 生成。
  `tests/isolation.py` 的 `CHILD_TABLES` 加入 `"runs": "threads"`。
- Produces（`checkpoint.py`）：
  ```python
  def checkpoint_dsn(database_url: str) -> str            # "postgresql+asyncpg://…" → "postgresql://…"
  async def get_checkpointer() -> AsyncPostgresSaver      # 进程内单例，首次调用时建池
  async def setup_checkpointer() -> None                  # 用一条独立连接执行 saver.setup()
  async def close_checkpointer() -> None
  ```
  连接池参数 `autocommit=True, prepare_threshold=0, row_factory=dict_row`，`max_size=checkpoint_pool_size`。
  `cli.migrate()` 在 Alembic 升级之后、同一把 advisory lock 之内调用 `setup_checkpointer()`。
  `migrations/env.py` 加 `include_name`，让 autogenerate 忽略 `checkpoints`、`checkpoint_blobs`、`checkpoint_writes`、`checkpoint_migrations` 四张表。
- Produces（`queue.py`）：
  ```python
  ACTIVE = ("pending", "running")
  WAKE_KEY = "be:wake"
  CANCEL_CHANNEL = "be:cancel"
  MAX_QUEUED_PER_THREAD = 100

  @dataclass(frozen=True)
  class RunSpec:
      agent_id: uuid.UUID
      agent_version: int
      input: dict[str, Any] | None
      command: dict[str, Any] | None          # M3b 之前恒为 None
      context: dict[str, str]
      stream_modes: list[str]
      stream_subgraphs: bool
      multitask_strategy: Literal["enqueue", "reject"]
      metadata: dict[str, Any]

  @dataclass(frozen=True)
  class ClaimedRun:
      id: uuid.UUID; project_id: uuid.UUID; org_id: uuid.UUID; thread_id: uuid.UUID
      agent_id: uuid.UUID; agent_version: int; kwargs: dict[str, Any]
      context_enc: str | None; stream_modes: list[str]; stream_subgraphs: bool
      attempts: int; started_at: datetime; usage: dict[str, int]; worker_id: str

  # API 侧（带 Scope）
  async def create_thread(db, scope, metadata: dict[str, Any]) -> Thread
  async def get_thread(db, scope, thread_id: uuid.UUID, *, lock: bool = False) -> Thread
  async def list_threads(db, scope, *, limit: int, offset: int, status: str | None = None,
                         metadata: dict[str, Any] | None = None) -> Sequence[Thread]
  async def create_run(db, scope, thread_id: uuid.UUID, spec: RunSpec) -> Run
  async def get_run(db, scope, thread_id: uuid.UUID, run_id: uuid.UUID) -> Run
  async def list_runs(db, scope, *, thread_id: uuid.UUID | None, limit: int, offset: int,
                      status: str | None = None) -> Sequence[Run]
  async def request_cancel(db, scope, thread_id: uuid.UUID, run_id: uuid.UUID) -> Run
  async def wake() -> None

  # worker 侧（不带 Scope，各自开短事务）
  async def claim(worker_id: str) -> ClaimedRun | None
  async def heartbeat(worker_id: str) -> dict[uuid.UUID, bool]     # 仍归自己的 run → cancel_requested
  async def finish(run: ClaimedRun, status: str, *, error: str | None, usage: dict[str, int],
                   catalog_hashes: dict[str, str]) -> bool          # False = 所有权已丢失
  async def release(run: ClaimedRun) -> bool                        # 回到 pending，attempts - 1
  async def sweep() -> list[tuple[uuid.UUID, str]]                  # (run_id, 新状态)
  def worker_scope(run: ClaimedRun) -> Scope                        # role "member"，Principal(None, None)
  ```
  规则：
  - `get_thread` / `get_run` 取不到抛 `NotFound("thread not found")` / `NotFound("run not found")`；`get_run` 先经 `scoped()` 取 thread。
  - `create_run`：对 thread 行 `FOR UPDATE`。thread 已绑定别的 agent → `Conflict("thread is bound to another agent")`；未绑定则绑定。`reject` 策略且 thread 上有 `ACTIVE` 的 run → `Conflict("thread is busy")`。pending 数已达 `MAX_QUEUED_PER_THREAD` → `Conflict("too many queued runs")`。插入 run（`context` 非空时 `encrypt_secret(json.dumps(context))`），thread 置 `busy` 并更新 `updated_at`，**提交**，然后 `wake()`。
  - `wake`：`LPUSH be:wake 1` 加 `LTRIM be:wake 0 99`。Redis 报错只记日志，不向上抛。
  - `claim`：一条语句完成。候选是 `status = 'pending'`，且同一 thread 上不存在 `running` 的 run，也不存在更早（按 `(created_at, id)`）的 `pending` run；按 `(created_at, id)` 取第一条，`FOR UPDATE SKIP LOCKED`。更新为 `running`，写 `worker_id`、`heartbeat_at = now()`、`attempts + 1`、`started_at = coalesce(started_at, now())`。撞上唯一索引（`IntegrityError`）视为没领到，返回 `None`。
  - `heartbeat`：`UPDATE runs SET heartbeat_at = now() WHERE worker_id = :w AND status = 'running' RETURNING id, cancel_requested`。
  - `finish`：`status` 取 `success`、`error`、`cancelled`、`timeout`、`interrupted` 之一。带所有权条件更新 run（写 `finished_at`、`error`、`usage`、`catalog_hashes`，清空 `context_enc` 和 `worker_id`）。同一事务里更新 thread：还有 `ACTIVE` 的 run → `busy`；否则 `success`、`cancelled` → `idle`，`error`、`timeout` → `error`，`interrupted` → `interrupted`。提交后 `wake()`（让排在后面的 run 立刻被领走）。
  - `release`：带所有权条件把 run 改回 `pending`，`worker_id` 置空，`attempts - 1`；保留 `context_enc`。提交后 `wake()`。
  - `sweep`：`status = 'running' AND heartbeat_at < now() - heartbeat_timeout` 的 run：`attempts >= run_max_attempts` → `error`（`error = "worker lost; max attempts exceeded"`，清空 `context_enc`，按 `finish` 的规则更新 thread），否则 → `pending`。提交后 `wake()`。
  - `request_cancel`：`pending` → 直接置 `cancelled`（清空 `context_enc`，更新 thread）；`running` → 置 `cancel_requested` 并 `PUBLISH be:cancel <run_id>`（Redis 报错只记日志）；已结束 → `Conflict("run is not active")`。
- Produces（`schemas.py`，本任务只需 thread 部分）：`ThreadOut`：`{thread_id, created_at, updated_at, metadata, status, values, interrupts}`；`interrupts` 在本计划内恒为 `{}`，`values` 由 Task 6 填充（本任务返回 `null`）。
- Produces（`routes.py`，本任务只需三个路由，全部依赖 `project_scope`；`app.py` 挂载）：

  | 方法与路径 | 请求体 | 成功 | 失败 |
  |---|---|---|---|
  | `POST /api/lg/threads` | `{metadata?}` | 200 `ThreadOut` | 带 `thread_id` 或 `if_exists` → 422 `{"detail": "unsupported field: <名字>"}`；`metadata` 序列化后超过 16 KiB → 422 |
  | `GET /api/lg/threads/{thread_id}` | — | 200 `ThreadOut` | 404 |
  | `GET /api/v1/threads` | 查询参数 `limit`（默认 50，1 到 200）、`offset` | 200 `[{id, agent_id, status, created_at, updated_at}]`，按 `updated_at` 降序 | |

- 隔离用例（`isolation_runtime.py`）：`threads`，`create` 用 `POST /api/lg/threads`，`item` 为 `GET /api/lg/threads/{id}`，`list_url` 为 `/api/v1/threads`。
- Produces（`conftest.py`）：`_env` 在 Alembic 升级后调用 `setup_checkpointer()`；会话结束时 `close_checkpointer()`；`_cleanup` 的 TRUNCATE 排除 `checkpoint_migrations`。

- [ ] **Step 1：写失败的测试**

`tests/runtime/test_queue.py`（辅助函数 `make_agent(client)` 复用 `tests/agents/helpers.py`；worker 侧函数直接调用）：
- `test_create_run_binds_thread_and_marks_busy`：`runs.status == "pending"`，`thread.agent_id` 已写，`thread.status == "busy"`，`be:wake` 列表长度为 1。
- `test_context_is_encrypted_at_rest`：`context={"user_token": "Bearer abc"}` → `context_enc` 以 `v1:` 开头，`runs` 行的任何列都不含 `Bearer abc`。
- `test_thread_cannot_switch_agent`：第二个 agent 的 run → `Conflict("thread is bound to another agent")`。
- `test_reject_strategy_when_busy`、`test_enqueue_strategy_when_busy`、`test_queue_cap`（第 101 个 pending → `Conflict("too many queued runs")`）。
- `test_claim_sets_ownership`：`status == "running"`、`worker_id`、`attempts == 1`、`started_at` 非空。
- `test_claim_is_fifo_per_thread_and_skips_busy_threads`：thread A 上两个 run、thread B 上一个：依次 `claim` 得到 A1、B1，再 `claim` 得到 `None`；`finish(A1)` 后得到 A2。
- `test_concurrent_claims_never_run_two_on_one_thread`：一个 thread 上 5 个 run，20 个并发 `claim` → 恰好一个非空。
- `test_unique_index_blocks_second_running_row`：直接 UPDATE 第二个 run 为 `running` → `IntegrityError`。
- `test_heartbeat_reports_cancel_flag_and_only_own_runs`。
- `test_finish_requires_ownership`：用另一个 `worker_id` 的 `ClaimedRun` 调 `finish` → 返回 `False`，行未变。
- `test_finish_clears_context_and_updates_thread`（参数化）：`success → idle`、`cancelled → idle`、`error → error`、`timeout → error`、`interrupted → interrupted`；还有排队的 run 时 thread 保持 `busy`；`context_enc` 为空。
- `test_release_returns_run_to_queue`：`status == "pending"`，`attempts == 0`，`context_enc` 仍在。
- `test_sweep_requeues_stale_run`：把 `heartbeat_at` 改到 2 分钟前 → `pending`，再 `claim` 后 `attempts == 2`。
- `test_sweep_fails_run_after_max_attempts`：`attempts == 3` 的陈旧 run → `error`，`error == "worker lost; max attempts exceeded"`，`context_enc` 为空，thread 为 `error`。
- `test_cancel_pending_run`、`test_cancel_running_run_sets_flag_and_publishes`（订阅 `be:cancel` 收到 run id）、`test_cancel_finished_run_is_conflict`。
- `test_wake_and_cancel_survive_redis_outage`：把 `get_redis` 指向关闭的端口 → `create_run` 和 `request_cancel` 照常成功。
- `test_get_run_from_other_project_is_not_found`。
- `test_checkpoint_dsn`：`postgresql+asyncpg://u:p@h:5432/d` → `postgresql://u:p@h:5432/d`。
- `test_checkpointer_roundtrip`：`get_checkpointer()` 两次是同一对象；用它跑一个两节点的最小 `StateGraph`，`aget_tuple` 取得到状态。

`tests/test_migrations.py` 追加：
- `test_autogenerate_ignores_checkpoint_tables`：对已升级的库做 autogenerate 比较，差异为空。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime tests/test_migrations.py -q`
Expected: FAIL，模块不存在。

- [ ] **Step 3：实现**，生成迁移 `uv run alembic revision --autogenerate -m "runtime"`，人工补上两个部分索引的 `postgresql_where`，并核对两个 CHECK。

- [ ] **Step 4：运行全量检查**，全部通过（包括隔离结构测试）。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(runtime): threads, runs, checkpointer and run queue"
```

---

### Task 3：Harness —— 从 agent 版本到可运行的图

建议模型：opus

**Files:**
- Create: `server/src/box_elephant/runtime/{tools,harness}.py`
- Modify: `server/src/box_elephant/agents/schemas.py`
- Modify: `server/tests/fakes.py`、`server/tests/agents/test_agent_config.py`
- Create: `server/tests/runtime/test_harness.py`

**Interfaces:**
- Consumes: `agents.service.get_agent / get_version`、`AgentConfig`、`gateway.service.get_chat_model / close_chat_model`、`mcp_servers.service.get_server / resolve_headers`、`skills.service.load_skill_version / list_files / read_skill_file`、`outbound.guarded_client`、`crypto.redact`、`get_sessionmaker`。
- Produces（`agents/schemas.py`）：`Limits.compact_at_tokens: int = 100_000`（1_000 到 2_000_000）。已存的版本配置没有这个键，按默认值读出。
- Produces（`tests/fakes.py`）：
  ```python
  class ScriptedChatModel(BaseChatModel):
      fn: Callable[[list[BaseMessage]], AIMessage]     # 由消息历史决定回复，重放时结果一致
      def bind_tools(self, tools, **kwargs) -> Runnable[LanguageModelInput, AIMessage]   # 返回 self，记录 tools 到 self.bound
  ```
  `_generate` 和 `_astream` 都实现：流式时正文逐字符出块，最后一块带 `tool_calls`；每次调用报告 `usage_metadata`（input 3、output 2）和 `response_metadata={"model_name": "scripted"}`。
- Produces（`tools.py`）：
  ```python
  TOOL_NAME = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")
  MCP_MAX_RESPONSE_BYTES = 8 * 1024 * 1024
  SKILL_FILE_MAX_CHARS = 100_000

  def mcp_tool_name(server_name: str, tool_name: str) -> str | None
  def mcp_tools(server: McpServer, mount: McpMount, headers: dict[str, str]) -> list[BaseTool]

  @dataclass(frozen=True)
  class LoadedSkill:
      name: str; description: str; instructions: str
      version_id: uuid.UUID; reference_files: list[str]

  def skills_prompt(skills: list[LoadedSkill]) -> str
  def skill_tools(skills: list[LoadedSkill]) -> list[BaseTool]
  ```
  - `mcp_tool_name`：`f"mcp__{server_name}__{tool_name}"`，不匹配 `TOOL_NAME` 时返回 `None`。
  - `mcp_tools`：遍历 `server.tool_catalog`；`mount.tools` 给出时只保留其中的名字（白名单里有、目录里没有的名字直接跳过）；`mcp_tool_name` 为 `None` 的跳过并记一条 warning 日志。每个工具用 `convert_mcp_tool_to_langchain_tool(None, MCPTool(name=…, description=…, inputSchema=…), connection=…)` 构造后把 `name` 改成带前缀的名字。`connection` 为 `{"transport": "streamable_http", "url": server.url, "headers": headers, "timeout": mcp_tool_timeout_seconds, "sse_read_timeout": mcp_tool_timeout_seconds, "terminate_on_close": False, "httpx_client_factory": <工厂>}`；工厂返回 `guarded_client(headers=…, timeout=…, max_response_bytes=MCP_MAX_RESPONSE_BYTES)`。构造时不发任何网络请求。
  - `skills_prompt`：空列表返回 `""`；否则是一段固定格式的目录，每行 `- <name>: <description>`，开头说明“需要时调用 `activate_skill` 读取完整说明”。
  - `skill_tools`：空列表返回 `[]`；否则两个工具：
    - `activate_skill(name: str) -> str`：返回该 skill 的 `instructions`，末尾列出 `reference_files`。名字不在已挂载列表里时返回 `Unknown skill: <name>. Available: <逗号分隔的名字>`（普通返回值，不抛错）。
    - `read_skill_file(skill: str, path: str, runtime: ToolRuntime[RunContext, Any]) -> str`：`path` 必须在该 skill 的 `reference_files` 里（只含 `references/` 下的文件），否则返回 `File not found: <path>`。用 `get_sessionmaker()` 开一个短会话、以 `runtime.context.scope` 调 `skills.service.read_skill_file`。不是合法 UTF-8 → 返回 `File is not text: <path>`。超过 `SKILL_FILE_MAX_CHARS` 截断并在末尾注明 `[truncated]`。
- Produces（`harness.py`）：
  ```python
  @dataclass
  class RunContext:                      # 作为图的 context 传入；不进 checkpoint
      scope: Scope
      run_id: uuid.UUID
      forward: Mapping[str, str]         # run 的 context（明文）
      usage: UsageMetadataCallbackHandler
      usage_base: int                    # 此前各次尝试已用的 token 总数
      token_limit: int                   # 顶层 agent 的 max_tokens_per_run
      secrets: list[str]                 # 模型密钥、MCP 请求头的值、forward 的值；用于脱敏
      interrupt_paths: dict[str, list[str]] = field(default_factory=dict)   # M3b 使用

      def tokens_used(self) -> int       # usage_base + usage 里各模型 total_tokens 之和

  class BuildError(Exception): ...       # 信息可以原样给租户看，不含密钥

  @dataclass
  class BuiltAgent:
      graph: CompiledStateGraph[Any, RunContext, Any, Any]
      context: RunContext
      catalog_hashes: dict[str, str]     # mcp server id → catalog_hash
      async def aclose(self) -> None     # 关闭本次构造的全部模型客户端

  class DanglingToolCallsMiddleware(AgentMiddleware[Any, RunContext, Any]): ...
  class TokenBudgetMiddleware(AgentMiddleware[Any, RunContext, Any]): ...

  async def build_agent(
      db: AsyncSession, scope: Scope, agent_id: uuid.UUID, version: int, *,
      run_id: uuid.UUID, forward: Mapping[str, str], usage_base: int = 0,
      checkpointer: BaseCheckpointSaver[Any],
  ) -> BuiltAgent
  ```
  `build_agent` 的规则：
  - 只读数据库；调用方在它返回后关闭会话，再运行图。
  - 顶层 agent 用 `agents.service.get_agent`（已归档 → `BuildError("agent is archived")`），版本用 `get_version`。
  - 依赖不可用时抛 `BuildError`，信息分别为：`model is archived or missing: <id>`、`mcp server is archived or missing: <id>`、`skill is archived or missing: <id>`、`secret cannot be decrypted`、`missing context key: <key>` / `invalid context value: <key>`（来自 `resolve_headers` 的 `Invalid.detail`）。
  - **本计划内**：配置里 `subagents` 非空、`ask_user` 为真、或任一 MCP 挂载的 `require_approval` 非空 → `BuildError("this agent uses features that are not available yet: <subagents | ask_user | require_approval>")`。宁可拒绝运行，也不在没有审批的情况下执行要求审批的工具。M3b 移除这条。
  - 任何一步失败时，已建好的模型客户端要先关闭。
  - 组装：`create_agent(model=<get_chat_model 的返回值>, tools=[*MCP 工具, *skill 工具], system_prompt=<system_prompt 与 skills_prompt 以空行相连>, middleware=[…], context_schema=RunContext, checkpointer=checkpointer, name=<agent 名>)`。
  - middleware 顺序固定为：
    1. `DanglingToolCallsMiddleware()`
    2. `SummarizationMiddleware(model=<主模型>, trigger=("tokens", limits.compact_at_tokens))`；主模型指 `RunnableWithFallbacks.runnable`，没有回退时就是模型本身。
    3. `ModelCallLimitMiddleware(run_limit=limits.max_steps, exit_behavior="end")`
    4. `TokenBudgetMiddleware()`
    5. `ToolErrorMiddleware(on_error)`：`on_error` 返回 ``Tool `<name>` failed: <异常类名>``，并记一条带堆栈的 warning 日志。不把异常信息原文交给模型。
  - `DanglingToolCallsMiddleware.before_agent`：历史里存在没有对应 `ToolMessage` 的 tool call 时，在该 `AIMessage` 之后紧跟着补上 `ToolMessage(content="Tool call was not completed.", status="error", tool_call_id=…, name=…)`，返回 `{"messages": [RemoveMessage(id=REMOVE_ALL_MESSAGES), *补齐后的完整列表]}`；没有缺失时返回 `None`。
  - `TokenBudgetMiddleware.before_model`（声明可跳转到 `end`）：`runtime.context.tokens_used() >= runtime.context.token_limit` 时返回 `{"jump_to": "end", "messages": [AIMessage("Token limit exceeded for this run (<已用>/<上限>).")]}`。
  - `secrets` 收集：模型密钥（经 `get_chat_model(..., secrets=…)`）、每个 MCP server 解析出的请求头的值、`forward` 的全部值。

- [ ] **Step 1：写失败的测试**

`tests/agents/test_agent_config.py` 追加：
- `test_compact_at_tokens_default_and_bounds`：默认 100_000；999 和 2_000_001 校验失败；不含该键的旧配置能通过 `model_validate`。

`tests/runtime/test_harness.py`（用 `patch_provider` 把 `openai` 换成 `ScriptedChatModel`；用 `mcp_server` fixture；`checkpointer` 用 `get_checkpointer()`；每个测试用新的 `thread_id`）：
- `test_plain_reply`：`ainvoke` 后最后一条消息是脚本给的回复。
- `test_system_prompt_includes_skill_catalog`：模型收到的第一条消息含 agent 的 `system_prompt`、skill 的名字和描述，不含 skill 正文。
- `test_mcp_tool_roundtrip`：模型调用 `mcp__<server>__echo` → 历史里有 `status == "success"` 的 `ToolMessage`，内容含回显文本。
- `test_mcp_whitelist`：`tools: ["echo"]` → 绑定到模型的工具名里没有 `mcp__<server>__add`；白名单含目录里不存在的名字时照常构造。
- `test_forward_header_reaches_mcp_server`：`forward` 规则 + `forward={"user_token": "Bearer abc"}` → `mcp_server.last_headers["authorization"] == "Bearer abc"`。
- `test_one_mcp_session_per_tool_call`：一次运行里调用两次工具 → 构造图时 `mcp_server` 没有收到请求；运行后工厂创建的客户端全部已关闭。
- `test_unusable_tool_names_are_skipped`：直接把库里的 `tool_catalog` 改成含 `"bad name!"` 和一个 60 个字符的名字 → 这两个不在绑定的工具里，`echo` 仍在。
- `test_mcp_server_down_becomes_tool_error`：`mcp_server.stop()` 后调用工具 → `ToolMessage.status == "error"`，内容形如 ``Tool `mcp__…__echo` failed: …``，运行正常结束。
- `test_activate_skill_and_read_file`：`activate_skill` 返回正文并列出 `references/guide.md`；`read_skill_file` 返回文件内容；`scripts/run.sh` 和不存在的路径返回 `File not found: …`；未挂载的 skill 名返回 `Unknown skill: …`；二进制文件返回 `File is not text: …`。
- `test_read_skill_file_truncates`：150_000 个字符的文件 → 返回长度不超过 100_000 加注记，末尾是 `[truncated]`。
- `test_max_steps_ends_gracefully`：脚本无限调用工具，`max_steps: 3` → 模型被调用 3 次，最后一条消息含 `limit`，没有抛异常。
- `test_token_budget_ends_gracefully`：`usage_base` 设成等于上限 → 模型一次都没被调用，最后一条消息以 `Token limit exceeded` 开头。
- `test_dangling_tool_calls_are_patched`：运行到工具阻塞时取消任务，再对同一 thread 送新输入 → 模型下一次收到的历史里，那个 tool call 后面紧跟一条 `status == "error"` 的 `ToolMessage`，之后才是新的用户消息。
- `test_fallback_model_is_used_in_streaming`：主模型抛 `RETRIABLE_ERRORS[0]` 的实例，备用模型正常 → `astream(stream_mode="messages")` 能收到备用模型的 token。
- `test_build_errors`（参数化）：模型归档、MCP server 归档、skill 归档、agent 归档、`secret_enc` 改成 `v1:garbage`、缺少必需的 context 键 → `BuildError`，信息如上，且不含任何密钥明文。
- `test_unavailable_features_are_refused`（参数化）：配置含子 agent、`ask_user: true`、`require_approval: ["*"]` → `BuildError`，信息含对应的功能名。
- `test_failed_build_closes_models`：模型建好后 skill 加载失败 → 模型客户端的 `close` 已被调用。
- `test_aclose_closes_all_models`、`test_secrets_are_collected`、`test_catalog_hashes_recorded`。
- `test_context_is_not_checkpointed`：`forward={"k": "FORWARD-MARKER"}` 运行后，checkpoint 三张表里搜不到 `FORWARD-MARKER`（按 `thread_id` 取行，对 `to_jsonb(行)::text` 和 bytea 列各查一次）。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime/test_harness.py tests/agents/test_agent_config.py -q`
Expected: FAIL，模块不存在。

- [ ] **Step 3：实现**

- [ ] **Step 4：运行全量检查**，全部通过。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(runtime): harness builds an agent graph from a pinned version"
```

---

### Task 4：事件流 —— Redis Stream、序列化、SSE

建议模型：sonnet

**Files:**
- Create: `server/src/box_elephant/runtime/events.py`
- Create: `server/tests/runtime/test_events.py`

**Interfaces:**
- Consumes: `get_redis`、`get_blocking_redis`、`get_settings`。
- Produces：
  ```python
  EVENT_ID = re.compile(r"^\d{1,20}-\d{1,20}$")
  MAX_EVENT_BYTES = 4 * 1024 * 1024
  READ_BLOCK_MS = 15_000

  @dataclass(frozen=True)
  class StoredEvent:
      id: str            # Redis Stream 条目 ID，也是 SSE 的 id
      event: str         # "metadata" | "values" | "updates" | "messages" | "custom" | "error" | "end"，
                         # 子图事件形如 "values|tools:<task id>|…"
      data: str          # JSON 文本

  class StreamUnavailable(Exception): ...

  def stream_key(run_id: uuid.UUID) -> str                        # "be:run:<id>:events"
  def jsonable(obj: Any) -> Any
  def event_name(mode: str, ns: tuple[str, ...]) -> str            # ns 非空时用 "|" 拼在后面
  class EventWriter:
      def __init__(self, run_id: uuid.UUID) -> None
      async def write(self, event: str, data: Any) -> None
      async def close(self, status: str, error: dict[str, str] | None = None) -> None
  async def write_end(run_id: uuid.UUID, status: str, error: dict[str, str] | None = None) -> None
  def read_events(run_id: uuid.UUID, last_id: str | None) -> AsyncIterator[StoredEvent | None]
  def sse(event: StoredEvent) -> bytes
  def sse_comment(text: str) -> bytes
  ```
  规则：
  - `jsonable`：pydantic 模型（含 LangChain 消息）→ `model_dump(mode="json")`；`langgraph.types.Interrupt` → `{"id", "value", "response_schema"}`（值递归处理，`response_schema` 为空时省略该键）；dataclass → 按字段递归；`dict` / `list` / `tuple` / `set` 递归（键转成字符串）；`str`、`int`、`float`、`bool`、`None` 原样；其余 `str(obj)`。
  - `EventWriter.write`：`XADD <key> MAXLEN ~ stream_maxlen * event <event> data <json>`。序列化后超过 `MAX_EVENT_BYTES` 的事件丢弃并记日志。`RedisError` 不向上抛，每个 writer 只记一次日志。
  - `EventWriter.close` / `write_end`：`error` 给出时先写一条 `error` 事件（数据为 `{"error": <类名>, "message": <信息>}`），再写 `end` 事件（数据为 `{"run_id", "status"}`），最后 `EXPIRE <key> stream_ttl_seconds`。
  - `read_events`：用 `get_blocking_redis()` 的 `XREAD BLOCK READ_BLOCK_MS COUNT 100`，从 `last_id`（缺省 `0-0`）之后读；每个条目产出一个 `StoredEvent`；一次阻塞超时没读到东西产出一个 `None`（调用方借此发心跳、查 run 状态）。`RedisError` 转成 `StreamUnavailable`。它不知道流何时结束，由调用方在读到 `end` 后停止迭代。
  - `sse`：`id: <id>\nevent: <event>\ndata: <data>\n\n`（UTF-8）。`data` 是单行 JSON，不需要分行。
  - 本模块的写入是逐条 `await`，不做批量。在代码里留一行 `ponytail:` 注释，写明上限（每个 token 一次 Redis 往返）和升级路径（pipeline 合并写入）。

- [ ] **Step 1：写失败的测试**

`tests/runtime/test_events.py`：
- `test_jsonable`：`AIMessageChunk`、带 `tool_calls` 的 `AIMessage`、`(AIMessageChunk, {"langgraph_node": "model"})` 元组、`Interrupt(value={"a": 1}, id="x")`、嵌套 dataclass、`uuid.UUID`、`datetime`、`set` → `json.dumps` 不报错，消息的 `type` 字段保留，元组变成两元素数组。
- `test_event_name`：`("values", ())` → `values`；`("updates", ("tools:abc", "tools:def"))` → `updates|tools:abc|tools:def`。
- `test_write_then_read_in_order`：写 5 条 → `read_events(None)` 依次读到 5 条，ID 递增且匹配 `EVENT_ID`。
- `test_read_resumes_after_last_id`：从第 2 条的 ID 之后读 → 得到第 3 到第 5 条。
- `test_read_follows_live_writes`：先开始读，再写 → 读到新事件。
- `test_idle_tick`：把 `READ_BLOCK_MS` 打补丁成 100，没有新事件 → 产出 `None`。
- `test_close_writes_error_then_end_and_sets_ttl`：事件顺序、`end` 的数据、键的 TTL 在 `(0, stream_ttl_seconds]` 内。
- `test_maxlen_bounds_stream`：`stream_maxlen=50`，写 2000 条 → `XLEN` 远小于 2000（近似裁剪，断言小于 400）。
- `test_oversized_event_is_dropped`：把 `MAX_EVENT_BYTES` 打补丁成 100 → 大事件不入流，后续事件照常写入。
- `test_write_survives_redis_outage`：`get_redis` 指向关闭的端口 → `write` 和 `close` 不抛异常。
- `test_read_raises_stream_unavailable`：`get_blocking_redis` 指向关闭的端口 → `StreamUnavailable`。
- `test_sse_encoding`：字节内容与上面的格式完全一致；`data` 里的非 ASCII 字符按 UTF-8 输出。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime/test_events.py -q`
Expected: FAIL，模块不存在。

- [ ] **Step 3：实现**

- [ ] **Step 4：运行全量检查**，全部通过。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(runtime): run event stream on Redis with SSE encoding"
```

---

### Task 5：Worker

建议模型：opus

**Files:**
- Create: `server/src/box_elephant/runtime/worker.py`
- Modify: `server/src/box_elephant/cli.py`、`app.py`
- Modify: `server/tests/conftest.py`
- Create: `server/tests/runtime/test_worker.py`

**Interfaces:**
- Consumes: Task 2 的 `queue`（worker 侧函数、`worker_scope`、`CANCEL_CHANNEL`、`WAKE_KEY`）、Task 3 的 `build_agent / BuildError / BuiltAgent`、Task 4 的 `EventWriter / write_end / jsonable / event_name`、`get_checkpointer`、`crypto.decrypt_secret / redact`。
- Produces：
  ```python
  class Worker:
      worker_id: str                                  # "<主机名>:<pid>:<8 位随机十六进制>"
      def __init__(self) -> None
      async def run(self) -> None                     # 一直运行到 stop()
      async def stop(self) -> None                    # 停止领取；释放正在执行的 run；等后台任务结束

  async def execute(run: ClaimedRun, reason: Callable[[], str | None]) -> None
  ```
  `Worker.run` 启动四个协程：
  - **主循环**：并发槽（`worker_concurrency`）有空位时调 `queue.claim`；领到就起一个任务执行并立刻再领；领不到就 `BLPOP be:wake`，超时 `poll_interval_seconds`（`get_blocking_redis()`）。`BLPOP` 报错时 `sleep(poll_interval_seconds)`。无论哪种方式醒来都再去领取，所以 Redis 不可用时自动退化成轮询。
  - **心跳**：每 `heartbeat_interval_seconds` 调一次 `queue.heartbeat`。返回里 `cancel_requested` 为真的 → 以原因 `cancel` 取消对应的本地任务；本地在跑但返回里没有的 → 以原因 `lost` 取消。
  - **取消监听**：订阅 `be:cancel`，收到的 run id 在本地则以原因 `cancel` 取消。连接断开后 `sleep(poll_interval_seconds)` 重连。
  - **清扫**：每 `sweep_interval_seconds` 调一次 `queue.sweep`，对变成 `error` 的 run 调 `write_end(run_id, "error", {"error": "WorkerLost", "message": "worker lost; max attempts exceeded"})`。
  - `stop()`：以原因 `shutdown` 取消全部本地任务并等待它们结束。

  `execute` 的流程（`reason()` 返回这次取消的原因，没被取消时为 `None`）：
  1. `writer = EventWriter(run.id)`，写 `metadata` 事件：`{"run_id": <id>, "attempt": <attempts>}`。
  2. 解密 `context_enc`；开一个会话调 `build_agent(…, usage_base=<run.usage 的 input_tokens + output_tokens>)`，随即关闭会话。解密失败或 `BuildError` → 以 `error` 结束，错误信息是异常信息本身。
  3. `config = {"configurable": {"thread_id": str(run.thread_id)}, "metadata": {"be_run_id": str(run.id)}, "callbacks": [context.usage]}`。读 `state = await graph.aget_state(config)`，判断起点（thread 还没有 checkpoint 时 `state.metadata` 为空，按“还没开始”处理）：
     - `state.metadata` 里的 `be_run_id` 不等于本 run 的 id → 还没开始，输入是 `run.kwargs["input"]`。
     - 相等且 `state.next` 为空 → 上一次尝试已经跑完，只差落状态：跳过执行，按成功结束。
     - 相等且 `state.next` 非空 → 输入是 `None`（从 checkpoint 继续）。此时若 `values` 在 `run.stream_modes` 里，先写一条 `values` 事件，内容是 `state.values`。
  4. 在 `asyncio.timeout(run_timeout_seconds - (now - run.started_at))` 内迭代 `graph.astream(输入, config, context=…, stream_mode=<内部模式列表>, subgraphs=True, durability="async")`。内部模式由 `run.stream_modes` 映射而来（`messages-tuple` → `messages`，其余同名）。每个 `(ns, mode, chunk)`：`ns` 非空且 `run.stream_subgraphs` 为假时跳过；否则 `writer.write(event_name(mode, ns), jsonable(chunk))`。
  5. 结果判定：正常结束 → `success`；`TimeoutError`（来自第 4 步的超时）→ `timeout`；`CancelledError` 且原因是 `cancel` → `cancelled`；原因是 `shutdown` → 调 `queue.release`，不写结束事件；原因是 `lost` → 什么都不写；其他异常 → `error`，`error = redact(f"{类名}: {信息}", *context.secrets)` 截断到 2000 个字符。
  6. 收尾（放在 `finally` 里并用 `asyncio.shield` 保护，取消不能打断它）：`await built.aclose()`；`usage` 为 `run.usage` 加上本次尝试的四类 token（`input_tokens`、`output_tokens`、`cache_read_tokens`、`cache_write_tokens`，后两项取自 `input_token_details` 的 `cache_read` 和 `cache_creation`）；`queue.finish(…)` 返回 `True` 时才 `writer.close(status, error)`。`error` 事件的数据是 `{"error": <类名>, "message": <脱敏后的信息>}`。
- Produces（`cli.py`）：`serve` 增加 `--role {all,api,worker}`，给出时写入 `os.environ["BE_ROLE"]`。`worker` 角色不起 HTTP 服务：迁移后 `asyncio.run` 运行一个 `Worker`，收到 SIGTERM / SIGINT 时调 `stop()`。文件末尾加 `if __name__ == "__main__": main()`。
- Produces（`app.py`）：`create_app()` 增加 lifespan：`role == "all"` 时启动一个 `Worker` 任务；关闭时 `worker.stop()`、`close_checkpointer()`、释放 SQLAlchemy engine、关闭两个 Redis 客户端。
- Produces（`conftest.py`）：
  ```python
  @pytest_asyncio.fixture(loop_scope="session")
  async def worker(app) -> AsyncIterator[Worker]     # 启动一个进程内 Worker，测试结束时 stop()

  def fast_worker_settings(monkeypatch) -> None      # poll 0.2、heartbeat 0.2 / 1.0、sweep 0.2，并清设置缓存
  async def wait_for_status(db, run_id, *statuses, timeout=10.0) -> Run
  ```

- [ ] **Step 1：写失败的测试**

`tests/runtime/test_worker.py`（`ScriptedChatModel` + `patch_provider`；run 用 `queue.create_run` 创建；事件用 `read_events` 收集到 `end`）：
- `test_run_succeeds`：状态 `success`；checkpoint 里是 `[human, ai]`；`runs.usage == {"input_tokens": 3, "output_tokens": 2, "cache_read_tokens": 0, "cache_write_tokens": 0}`；`context_enc` 为空；thread 为 `idle`；`catalog_hashes` 含所挂 MCP server 的 hash。
- `test_event_sequence`：`stream_modes=["values", "messages-tuple"]` → 第一条是 `metadata`（`attempt == 1`），最后一条是 `end`（`status == "success"`），中间有 `values` 和 `messages`，没有 `updates`；每条 `messages` 的数据是两元素数组。
- `test_subgraph_events_are_filtered_by_flag`：直接给 `execute` 喂一个带嵌套图的假 `BuiltAgent`（打补丁替换 `build_agent`）→ `stream_subgraphs=False` 时没有带 `|` 的事件名，为真时有。
- `test_forward_context_reaches_mcp_and_is_wiped`。
- `test_runs_on_one_thread_are_serial_and_ordered`：同一 thread 连续建 3 个 run，启动两个 `Worker` → 运行期间每 20 毫秒查一次库，从未出现两行 `running`；第三个 run 的模型看到了前两轮的消息。
- `test_runs_on_different_threads_run_concurrently`：两个 thread 各一个会阻塞的 run → 两个同时处于 `running`。
- `test_cancel_running_run`：工具阻塞时 `request_cancel` → 2 秒内状态 `cancelled`，流以 `end`（`status == "cancelled"`）结束，thread 为 `idle`。
- `test_cancel_is_noticed_by_heartbeat_when_pubsub_is_lost`：把 `PUBLISH` 打补丁成空操作 → 仍在心跳间隔内被取消。
- `test_cancelled_thread_accepts_next_run`：取消后同一 thread 再建 run → `success`，模型收到的历史里被打断的 tool call 已补上错误结果。
- `test_run_timeout`：`run_timeout_seconds=0.5`，工具阻塞 → `timeout`，thread 为 `error`。
- `test_build_error_fails_run_with_clear_message`：归档模型后建 run → `error`，`runs.error == "model is archived or missing: <id>"`，流里有 `error` 事件再接 `end`；恢复可用的 agent 版本后同一 thread 的下一个 run 成功。
- `test_model_error_is_redacted`：模型抛 `RuntimeError("bad key sk-test-123")`，该值就是厂商密钥 → `runs.error` 和 `error` 事件都不含 `sk-test-123`。
- `test_error_message_never_contains_forward_values`：工具抛的异常信息里带 forward 的值 → 不出现在 `runs.error` 里。
- `test_lost_run_is_resumed_from_checkpoint`：脚本为“先调工具 `quick`，再调会阻塞的工具 `slow`”。直接调用 `execute`，在 `slow` 阻塞时以原因 `lost` 取消；把 `heartbeat_at` 改旧并 `sweep`；再 `claim` + `execute` 并放行 → 状态 `success`，`attempts == 2`，`quick` 只执行过一次，`slow` 开始过两次；事件里有两条 `metadata`（`attempt` 为 1 和 2），第二条之后紧跟一条 `values`，其消息数等于崩溃前已落盘的条数。
- `test_finished_but_unrecorded_run_is_not_rerun`：图跑完后、`finish` 之前以 `lost` 取消（给 `queue.finish` 打补丁，让它第一次阻塞）；清扫并重新领取 → `success`，模型调用次数没有增加。
- `test_zombie_worker_cannot_overwrite`：run 被清扫并由第二个 worker 完成后，放行第一个 `execute` → 行内容不变，流里只有一个 `end`。
- `test_graceful_stop_releases_runs`：`worker.stop()` 时工具在阻塞 → run 回到 `pending` 且 `attempts == 0`；新 worker 启动后完成它。
- `test_usage_accumulates_across_attempts`。
- `test_run_executes_when_redis_is_down`：`get_redis` 和 `get_blocking_redis` 指向关闭的端口，创建 run → 状态最终 `success`（设计文档 6.10 的 Redis 降级测试）。
- `test_wake_makes_claim_immediate`：`poll_interval_seconds=30` 时创建 run → 1 秒内进入 `running`。
- `test_role_all_starts_worker_in_lifespan`：用 lifespan 上下文驱动 `create_app()`（`BE_ROLE=all`）→ 创建的 run 被执行；`BE_ROLE=api` 时 run 停在 `pending`。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime/test_worker.py -q`
Expected: FAIL，模块不存在。

- [ ] **Step 3：实现**

- [ ] **Step 4：运行全量检查**，全部通过。新增测试整体耗时应在 60 秒内；超出时检查是否有测试在等默认的 5 秒轮询。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(runtime): worker with heartbeat, cancellation, timeout and crash recovery"
```

---

### Task 6：运行 API（LangGraph Server 线格式的子集）

建议模型：opus

**Files:**
- Modify: `server/src/box_elephant/runtime/{routes,schemas}.py`
- Modify: `server/tests/conftest.py`
- Create: `server/tests/runtime/test_run_api.py`

**Interfaces:**
- Consumes: Task 2 的 `queue`、Task 4 的 `read_events / sse / sse_comment / write_end / StreamUnavailable / EVENT_ID / jsonable`、`get_checkpointer`、`agents.service`。
- Produces（`conftest.py`）：
  ```python
  @pytest_asyncio.fixture(loop_scope="session")
  async def live_app(app) -> AsyncIterator[str]     # 在测试的事件循环里用 uvicorn 起真实 HTTP 服务，返回 "http://127.0.0.1:<端口>"
  ```
  服务与测试共用事件循环（数据库引擎和 Redis 客户端绑定在这个循环上），不安装信号处理器。
- Produces（路由，前缀 `/api/lg`，全部依赖 `project_scope`；Task 2 已有的两个 thread 路由在此补全）：

  | 方法与路径 | 请求 | 成功 | 失败 |
  |---|---|---|---|
  | `GET /info` | — | 200 `{"version": <包版本>, "flags": {"assistants": true, "crons": false, "langsmith": false}}` | |
  | `GET /assistants/{assistant_id}` | — | 200 `AssistantOut` | 404 `assistant not found` |
  | `POST /assistants/search` | `{limit?, offset?, graph_id?, name?, metadata?}` | 200 `[AssistantOut]` | |
  | `GET /threads/{thread_id}` | — | 200 `ThreadOut`（`values` 取自最新 checkpoint） | 404 |
  | `POST /threads/search` | `{limit?, offset?, status?, metadata?}` | 200 `[ThreadOut]`（`values` 为 `null`） | |
  | `GET /threads/{thread_id}/state` | — | 200 `ThreadStateOut` | 404 |
  | `POST /threads/{thread_id}/runs` | `RunCreate` | 200 `RunOut` | 404；409；422 |
  | `POST /threads/{thread_id}/runs/stream` | `RunCreate` | 200 SSE | 404；409；422 |
  | `GET /threads/{thread_id}/runs` | 查询参数 `limit`、`offset`、`status` | 200 `[RunOut]`（按创建时间降序） | 404 |
  | `GET /threads/{thread_id}/runs/{run_id}` | — | 200 `RunOut` | 404 |
  | `GET /threads/{thread_id}/runs/{run_id}/stream` | 请求头 `Last-Event-ID`；查询参数 `stream_mode`（可重复）、`cancel_on_disconnect` | 200 SSE | 404；422 |
  | `POST /threads/{thread_id}/runs/{run_id}/cancel` | 查询参数 `wait`、`action` | 204 | 404；409 `run is not active`；`wait=1` 或 `action=rollback` → 422 |

  另有管理路由 `GET /api/v1/runs`（查询参数 `limit` 默认 50、`offset`、`status`、`thread_id`）→ `[{id, thread_id, agent_id, agent_version, status, attempts, created_at, started_at, finished_at, usage, error}]`，按创建时间降序。
- 映射规则：
  - `assistant_id`：是 UUID 就按 id 取，否则按名字取；只认未归档且 `kind == "hosted"` 的 agent。
  - `AssistantOut`：`{assistant_id, graph_id: <agent 名>, name, description, config: {"configurable": {}}, context: {}, metadata: {}, version: <current_version>, created_at, updated_at: <created_at>}`。`search`：`graph_id` 按名字精确匹配，`name` 按子串匹配（转义 `%` 和 `_`），`metadata` 非空时返回 `[]`；`limit` 默认 10、上限 100。
  - `RunOut`：`{run_id, thread_id, assistant_id, created_at, updated_at, status, metadata, multitask_strategy}`。
  - `ThreadStateOut`：`{values, next, tasks, metadata, created_at, checkpoint: {thread_id, checkpoint_ns: "", checkpoint_id, checkpoint_map: null}, parent_checkpoint: null, interrupts}`。用 `get_checkpointer().aget_tuple` 读，不构图：`values` 只含 `messages`（取自 `channel_values`，经 `jsonable`）；没有 checkpoint 时 `values == {}`、`checkpoint_id` 为 `null`。本计划内 `next`、`tasks`、`interrupts` 恒为空数组。
- `RunCreate` 的校验（不符合一律 422，`detail` 说明原因）：
  - `assistant_id` 必填，找不到 → 404 `assistant not found`。
  - `input` 必须是只含 `messages` 一个键的对象，`messages` 是 1 到 100 个元素的数组。`command` 在本计划内不支持：给出即 `unsupported field: command`。
  - `config` 只允许是 `{"configurable": {"agent_version": <≥1 的整数>}}` 的子集；该版本不存在 → `agent version not found`；出现其他键 → `unsupported field: config.<键>`。
  - `context`：字符串到字符串的对象，最多 50 个键，键匹配 `^[a-zA-Z0-9_.-]{1,100}$`，值最长 8192 个字符。
  - `stream_mode`：字符串或数组，元素只能是 `values`、`updates`、`messages-tuple`、`custom`，默认 `["values"]`；去重。其他值 → `unsupported stream_mode: <值>`。
  - `stream_subgraphs`：布尔，默认 false。`multitask_strategy`：`enqueue`（默认）或 `reject`，其他值 → 422。`on_disconnect`：`continue`（默认）或 `cancel`。
  - `metadata`：对象，序列化后不超过 16 KiB。
  - 给出即拒绝（值非空时返回 `unsupported field: <名字>`）：`checkpoint`、`checkpoint_id`、`interrupt_before`、`interrupt_after`、`webhook`、`after_seconds`、`on_completion`、`if_not_exists`（值为 `create` 时）、`durability`（值为 `exit` 时）。
  - 其余未知字段忽略（SDK 会带上 `stream_resumable`、`feedback_keys` 之类不影响语义的字段）。
- SSE 的行为（创建并流式、加入已有 run 两个端点共用）：
  - 响应头：`Content-Type: text/event-stream`、`Cache-Control: no-store`、`X-Accel-Buffering: no`、`Content-Location: /threads/<thread_id>/runs/<run_id>`、`Location: /threads/<thread_id>/runs/<run_id>/stream`。这两个路径相对于运行 API 的根（不带 `/api/lg`），因为 `langgraph-sdk` 会把它拼在自己的 base URL 后面去重连。
  - `Last-Event-ID` 给出但不匹配 `EVENT_ID` → 422 `invalid Last-Event-ID`。
  - 加入端点的 `stream_mode` 必须是该 run 的 `stream_modes` 的子集，否则 422；省略表示全部。
  - 从 `Last-Event-ID` 之后（没有则从头）迭代 `read_events`：`metadata`、`error`、`end` 一律转发；其他事件只转发模式在所请求集合内的（事件名的 `|` 之前部分；`messages-tuple` 对应事件名 `messages`）。转发 `end` 后结束。
  - 读到 `None`（15 秒内没有新事件）：发一条 `: heartbeat` 注释；用一个短会话查 run 状态，若已结束（流已过期或 Redis 丢了数据）→ 发一条不带 `id` 的 `end` 事件（数据同上）后结束。
  - `StreamUnavailable`：发一条不带 `id` 的 `error` 事件，数据 `{"error": "StreamUnavailable", "message": "event stream is unavailable"}`，然后结束。
  - 生成响应体期间不持有数据库会话。
  - 客户端断开：`on_disconnect == "cancel"`（创建端点）或 `cancel_on_disconnect` 为真（加入端点）且 run 仍在 `ACTIVE` → 调 `request_cancel`。
  - 取消一个 `pending` 的 run 后，路由调用 `write_end(run_id, "cancelled")`，让已经连上的流结束。

- [ ] **Step 1：写失败的测试**

`tests/runtime/test_run_api.py`（普通请求用 `client`；SSE 用 `httpx.AsyncClient(base_url=live_app)` 的流式接口；辅助函数 `read_sse(response) -> list[(id, event, data)]`；需要事件时直接用 `EventWriter` 写，不依赖 worker）：
- `test_info`、`test_assistant_get_by_id_and_by_name`、`test_archived_or_external_agent_is_not_an_assistant`、`test_assistants_search`（`graph_id` 精确、`name` 子串、`metadata` 非空返回空、`limit` 上限）。
- `test_threads_search_filters_status_and_metadata`。
- `test_thread_state_before_any_run`：`values == {}`，`checkpoint.checkpoint_id` 为 null。
- `test_create_background_run`：200，`status == "pending"`，`assistant_id` 是 agent 的 id，`multitask_strategy == "enqueue"`；库里 `stream_modes == ["values"]`。
- `test_run_uses_requested_agent_version`：`config.configurable.agent_version: 1` 而当前版本是 2 → 库里 `agent_version == 1`；版本 9 → 422 `agent version not found`。
- `test_input_validation`（参数化，Review Focus 第 3 条）：`input` 缺失、`{}`、`{"messages": []}`、`{"messages": "hi"}`、101 条消息、`{"messages": [...], "jump_to": "end"}` → 422。
- `test_unsupported_fields`（参数化）：`command`、`checkpoint_id`、`interrupt_before`、`webhook`、`after_seconds`、`if_not_exists: "create"`、`durability: "exit"`、`config: {"recursion_limit": 5}`、`config.configurable.thread_id`、`stream_mode: "events"`、`multitask_strategy: "rollback"` → 422，`detail` 含字段名或值。
- `test_harmless_unknown_fields_are_ignored`：带 `stream_resumable: true`、`feedback_keys: []` → 200。
- `test_context_validation`：51 个键、键含空格、值 8193 个字符、值不是字符串 → 422。
- `test_reject_strategy_returns_409`、`test_thread_bound_to_other_agent_returns_409`。
- `test_stream_headers_and_replay`：先用 `EventWriter` 写 `metadata`、3 条 `values`、`end`，再 `GET …/stream` → 响应头如上；收到 5 条事件，`id` 与 Redis 条目 ID 一致，随后连接关闭。
- `test_stream_resumes_after_last_event_id`：带第 2 条的 ID 重连 → 只收到之后的事件；两段拼起来与完整回放逐条相等（不重不漏）。
- `test_stream_follows_live_events`：连上之后再写事件 → 实时收到。
- `test_join_filters_by_stream_mode`：流里有 `values`、`updates`、`messages` → `stream_mode=values` 只收到 `metadata`、`values`、`end`；请求该 run 没有的模式 → 422。
- `test_invalid_last_event_id`（参数化：`abc`、`1-`、`$`、`0-0; DROP`）→ 422（Review Focus 第 1 条）。
- `test_expired_stream_of_finished_run_ends_immediately`：run 已是 `success` 且流的键不存在，`READ_BLOCK_MS` 打补丁成 100 → 收到一条不带 `id` 的 `end` 后连接关闭，整个请求在 2 秒内完成。
- `test_stream_reports_redis_outage`：`get_blocking_redis` 指向关闭的端口 → 收到 `error` 事件（`StreamUnavailable`）后连接关闭（Review Focus 第 5 条）。
- `test_heartbeat_comment_on_idle_stream`：run 仍为 `running` 且没有新事件 → 收到 `: heartbeat`。
- `test_create_and_stream_returns_run_location`：`POST …/runs/stream` 的 `Content-Location` 能解析出 `run_id`，库里有对应的 `pending` 行。
- `test_disconnect_cancels_when_requested`：`on_disconnect: "cancel"`，读到 `metadata` 后关闭连接 → run 变为 `cancelled`（它还在 `pending`）；默认 `continue` 时 run 不受影响。
- `test_cancel_endpoint`：`pending` → 204 且已连上的流收到 `end`（`cancelled`）；已结束的 run → 409；`wait=1` → 422；`action=rollback` → 422。
- `test_runs_list_and_get`、`test_admin_runs_list`。
- `test_run_routes_are_invisible_from_other_project`：B 的客户端访问 A 的 thread 下全部 run 路由（建 run、取 run、列表、stream、cancel、state）均为 404；`GET /api/v1/runs` 不含 A 的 run。
- `test_api_key_and_x_api_key_can_use_run_api`。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime/test_run_api.py -q`
Expected: FAIL。

- [ ] **Step 3：实现**

- [ ] **Step 4：运行全量检查**，全部通过（结构测试会检查新路由都依赖 `project_scope`）。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(runtime): LangGraph-Server-compatible run API with resumable SSE"
```

---

### Task 7：端到端 —— SDK 兼容、进程级崩溃恢复、文档

建议模型：opus

**Files:**
- Create: `server/tests/llm_fixture.py`
- Create: `server/tests/runtime/{test_sdk_compat,test_recovery}.py`
- Modify: `server/tests/conftest.py`（注册 `tests.llm_fixture`）
- Modify: `README.md`

**Interfaces:**
- Consumes: `live_app`、`worker`、`mcp_server`、`langgraph_sdk.get_client`。
- Produces（`tests/llm_fixture.py`，写法照 `mcp_fixture.py`：后台线程里的 uvicorn，`127.0.0.1` 随机端口）：session 级 fixture `llm`，实现 `POST /v1/chat/completions`（非流式和 `stream: true` 两种，支持 `tool_calls`，流式末尾带 usage）。接口：
  ```python
  llm.url: str                                   # 作为 openai_compatible 厂商的 base_url
  llm.script(fn: Callable[[list[dict[str, Any]]], dict[str, Any]]) -> None
        # fn 收到请求里的 messages，返回 {"content": str, "tool_calls": [{"id", "name", "arguments": dict}]}
  llm.requests: list[dict[str, Any]]             # 收到的请求体
  llm.hold_from(n: int) -> None                  # 从第 n 个请求（从 1 计）起阻塞，直到 release()
  llm.release() -> None
  llm.reset() -> None                            # 每个测试开始时调用
  ```
  它存在的唯一理由是跨进程：子进程里的 worker 用不了 `patch_provider`。

- [ ] **Step 1：写失败的测试**

`tests/runtime/test_sdk_compat.py`（`get_client(url=live_app + "/api/lg", api_key=<项目的 API key>)`；模型走 `llm` fixture；agent 挂 `mcp_server`；进程内 `worker`）：
- `test_main_flow`：`assistants.search()` 能找到 agent → `threads.create()` → `runs.stream(thread_id, <agent 名>, input={"messages": [{"role": "user", "content": "hi"}]}, stream_mode=["values", "messages-tuple"])`，脚本为“先调 `echo`，再回复 `done`”。断言：第一条事件是 `metadata` 且带 `run_id`；`messages` 事件拼出的文本是 `done`；最后一条 `values` 的消息类型序列是 `human, ai, tool, ai`；出现了 `end`。随后 `threads.get_state()` 的 `values.messages` 有 4 条；`threads.get()` 的 `status == "idle"`；`runs.get()` 的 `status == "success"`。
- `test_background_run_and_join_stream`：`runs.create()` 后 `runs.join_stream()` 能读到直到 `end` 的事件；run 结束后再次 `join_stream()` 能完整回放。
- `test_cancel`：`llm.hold_from(1)` 后建 run，`runs.cancel()`，`runs.get()` 最终为 `cancelled`。
- `test_second_turn_sees_history`：同一 thread 第二次 `runs.stream` → `llm.requests[-1]["messages"]` 含第一轮的用户消息和回复。
- `test_sdk_reconnects_with_last_event_id`：用 SDK 的 `runs.stream` 读到一半时连接被掐断。做法：测试内用 `asyncio.start_server` 起一个转发到 `live_app` 的 TCP 代理，SDK 连代理；代理对第一条连接在转发完两个完整的 SSE 事件（按 `\n\n` 计）后关闭两端，之后的连接原样转发；`llm.hold_from(2)` 保证断开时 run 还没结束，断开后再 `release()`。断言：SDK 不抛异常，收到的事件 ID 序列没有重复，且与事后 `join_stream` 完整回放的一致。

`tests/runtime/test_recovery.py`：
- `test_run_survives_worker_process_kill`（设计文档 6.10 的崩溃恢复测试）：
  1. 不启动进程内 worker。用 `subprocess` 启动 `[sys.executable, "-m", "box_elephant.cli", "serve", "--role", "worker"]`，环境变量在当前环境基础上加 `BE_POLL_INTERVAL_SECONDS=0.2`、`BE_HEARTBEAT_INTERVAL_SECONDS=0.3`、`BE_HEARTBEAT_TIMEOUT_SECONDS=1.5`、`BE_SWEEP_INTERVAL_SECONDS=0.3`。
  2. 脚本为“第一次请求调 `echo`，第二次请求回复 `done`”，`llm.hold_from(2)`。
  3. 通过 API 建一个流式 run，等到 `len(llm.requests) == 2`（工具已执行并落了 checkpoint，第二次模型调用被卡住）。
  4. `SIGKILL` 子进程并等它退出。此时 run 仍是 `running`。
  5. 用同样的短间隔设置启动进程内 `Worker`，`llm.release()`。
  6. 断言：run 最终 `success`，`attempts == 2`；`llm.requests` 里“只含一条用户消息”的请求恰好一个（第一次模型调用没有重做）；最终状态里 `ToolMessage` 恰好一条；从头回放事件流得到两条 `metadata`（`attempt` 1 和 2），第二条之后紧跟一条 `values`。
  子进程在 `finally` 里确保被杀掉。
- `test_worker_role_process_exits_cleanly_on_sigterm`：启动 worker 子进程，让一个 run 卡在模型调用上，发 `SIGTERM` → 进程在 10 秒内以 0 退出，run 回到 `pending`。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime/test_sdk_compat.py tests/runtime/test_recovery.py -q`
Expected: FAIL（`llm` fixture 不存在）。前六个任务正确的话，实现 fixture 后这些测试应当直接通过；不通过说明前面的任务有缺陷，回到对应任务修，不要在测试里绕。

- [ ] **Step 3：实现 fixture；补 README**

`README.md` 增加一节 “Running agents”，内容限于：
- 进程角色：`box-elephant serve --role all|api|worker`，任何时候至少要有一个 worker。
- 用 `langgraph-sdk` 连接的三行示例（`get_client(url="http://localhost:8000/api/lg", api_key="be_…")`）。
- 一段说明：worker 崩溃后 run 会从最近的 checkpoint 继续，崩溃时正在执行的工具可能被再执行一次，工具需要自行保证幂等。
- 新增环境变量的表（名字、默认值、一句话含义）。

- [ ] **Step 4：手工冒烟**

起 `deploy/compose.dev.yaml` 和服务（默认 `--role all`）。用 curl：初始化 → 建 `openai_compatible` 厂商和模型（指向一个真实可用或本地的兼容服务；没有的话指向不通的端口，预期 run 以 `error` 结束且信息清楚）→ 建 agent → `POST /api/lg/threads` → `curl -N` 请求 `POST /api/lg/threads/{id}/runs/stream`，看到 `metadata` 和 `end` 事件 → 带 `Last-Event-ID` 再请求 `GET …/runs/{run_id}/stream`，只回放之后的事件。结束后 `down -v`。

- [ ] **Step 5：运行全量检查**，全部通过。

- [ ] **Step 6：Commit**

```bash
git add -A
git commit -m "test(runtime): SDK compatibility and process-level crash recovery; docs"
```

---

## 给 M3b 的接口（本计划交付，M3b 消费）

| 用途 | 入口 |
|---|---|
| 构图 | `runtime.harness.build_agent`、`RunContext`（`interrupt_paths` 字段已预留）、`BuildError`、`BuiltAgent` |
| 工具工厂 | `runtime.tools.mcp_tools`、`skill_tools`、`mcp_tool_name` |
| 建 run、结束 run | `queue.create_run`（`RunSpec.command` 已预留）、`queue.finish`（已接受 `interrupted`） |
| 待处理中断的存放处 | `threads.interrupts`（JSONB，已建列）、`threads.status` 的 `interrupted`、`runs.status` 的 `interrupted` |
| 执行 | `worker.execute` 第 3 步的起点判断、第 5 步的结果判定 |
| 事件 | `events.jsonable`（已处理 `Interrupt`）、`EventWriter` |
| 线格式 | `schemas.ThreadOut.interrupts`、`ThreadStateOut.tasks / interrupts / next`、`RunCreate` 的 `command` |
| 测试工具 | `ScriptedChatModel`、`llm` fixture、`live_app`、`worker`、`wait_for_status`、`read_sse` |

## 遗留事项对照

**M2 遗留（`2026-12-08-m2-followups.md`）**

| 条目 | 处理 |
|---|---|
| `get_chat_model` 返回 `RunnableWithFallbacks` | 纳入。实测可直接交给 `create_agent`，流式下回退生效（Task 3 有测试） |
| 模型 HTTP 客户端无人关闭；备用模型构造失败时主模型客户端泄漏 | 纳入。Task 1 公开 `close_chat_model` 并修复构造失败路径；Task 3 的 `BuiltAgent.aclose`、Task 5 的收尾负责关闭 |
| openai SDK 默认超时 600 秒、重试 2 次 | 纳入。Task 1 在 builder 里显式设置 |
| 调 `mcp_servers.service.refresh` 前不得有未提交写入 | 关闭。运行时不调用 `refresh`，只读已存的工具目录 |
| 归档语义不一致，运行时如何报错 | 纳入。统一为拒绝运行：任何被固定引用的模型 / MCP server / skill / agent 已归档，run 以 `error` 结束并指明资源（Task 3、5） |
| 请求体上限中间件在响应开始后抛错 | 纳入。Task 1 |
| `guarded_client` 不能跨厂商 / 跨租户共享 | 关闭。没有长生命周期客户端：模型客户端按 run，MCP 客户端按工具调用（Global Constraints） |
| skill 文件若解压到磁盘需拒绝 Windows 风格路径 | 关闭。不解压到磁盘，`read_skill_file` 直接读库 |
| `POST /models/{id}/test` 构造异常返回 500（M3） | 纳入。Task 1 |
| MCP 超大响应表现为超时（观察） | 保持观察。运行时的表现是该次工具调用在 `mcp_tool_timeout_seconds` 后得到错误 `ToolMessage` |
| 其余标注 M6、M7、观察的条目 | 不属于 M3，原样留给对应里程碑 |

**M1 遗留（`2026-12-08-m1-followups.md`）**

| 条目 | 处理 |
|---|---|
| M3 / M4：结构测试覆盖 WebSocket 路由和静态挂载 | M3 部分关闭：M3 不新增这两类入口，Task 1 加一条断言保证它们不存在。M4 加静态挂载时必须把这条断言换成真正的覆盖 |
| 应用关闭时释放连接（M6） | 提前完成。Task 5 加了 lifespan，顺手释放 engine 和 Redis |
| 其余条目 | 不属于 M3 |

## 本计划相对设计文档的取舍（需产品负责人知悉）

1. **不缓存编译好的图**（设计文档 6.4 写的是按版本和 `catalog_hash` 缓存）。每个 run 现场构图：实测一次约 4 毫秒，而模型客户端和 MCP 请求头本来就必须按 run 创建。`catalog_hash` 改为记在 `runs.catalog_hashes` 上。
2. **MCP 会话按工具调用建立**（6.3 写的是按 run）。隔离性更强，也是适配库的默认行为；代价是每次工具调用多三到四个 HTTP 往返。量大后再做按 run 的会话。
3. **运行时不拉取工具目录**，用注册 / 刷新时存下的那份。目录里有而白名单里没有的工具不挂载；白名单里有而目录里没有的名字被忽略。
4. **运行 API 挂在 `/api/lg` 下**，不在根路径。SSE 响应里的 `Location` 按 SDK 的拼接方式给相对路径。
5. **`thread_id` 只由服务端生成**。checkpoint 表没有 `project_id`，客户端自带 id 会让跨租户的 id 冲突变得可探测。
6. **run 状态保留 `cancelled`**（LangGraph Server 把取消记为 `interrupted`）。`interrupted` 留给等待人工输入。
7. **worker 只产出 run 创建时请求的流模式**；加入已有流时只能再收窄。没有请求 `values` 的 run，崩溃恢复后也不会补发 `values`。
8. **流的末尾有一条 `end` 事件**，取消正在排队的 run、清扫判死 run 时也会补写。这是 `langgraph-sdk` 0.4.14 文档化的形态。
9. **不支持的请求字段返回 422** 而不是忽略：`checkpoint`、`interrupt_before/after`、`webhook`、`after_seconds`、`if_not_exists=create`、`multitask_strategy` 的 `interrupt / rollback`、取消的 `wait` 和 `rollback`、旧式 `messages` 流模式等。无状态 run（不带 thread）、`runs.wait`、`runs.join`、thread 的删除和复制都不做。
10. **`max_steps` 的含义是一次 run 内的模型调用次数**；到上限、或 token 用到 `max_tokens_per_run` 时，run 以一条说明消息正常结束（`success`），不记为错误。不单独设工具调用上限（配置里没有对应字段）。
11. **新增配置项 `limits.compact_at_tokens`**（默认 100_000）：上下文压缩的触发点。平台不知道 `openai_compatible` 模型的上下文窗口，需要一个可调的值。
12. **工具执行抛出的异常只把异常类名交给模型**，不带原始信息，避免把内部细节或凭据带进对话。
13. **依赖许可**：`langgraph-checkpoint-postgres` 依赖 psycopg（LGPL-3.0），超出“MIT / Apache / BSD”的范围。设计文档已点名使用这个库；psycopg 以未修改的依赖形式使用，判定可接受。若不能接受，替代方案是自己用 asyncpg 实现 checkpoint saver。
14. **同一 thread 上最多排队 100 个 run**，超出返回 409。
15. **API key 也可以放在 `X-Api-Key` 请求头里**，这是 `langgraph-sdk` 和现成聊天前端的默认做法。

## 已知上限

- 事件逐条写 Redis，不合并。高并发长输出时每个 token 一次往返。
- 流按条数裁剪（`BE_STREAM_MAXLEN`），不按字节。很长的对话加 `values` 模式会让单个流占用较多内存；超过 4 MiB 的单个事件被丢弃。带着已被裁掉的 `Last-Event-ID` 重连时，中间的事件静默缺失。
- worker 被暂停超过心跳超时后恢复（僵尸）时，在它下一次心跳发现所有权丢失之前，可能与新的持有者同时执行同一个 run，工具可能被执行两次。
- `cancelled` 或 `error` 的 run 留下的未完成 tool call，由下一次运行补成错误结果；被取消时正在执行的工具不会被回滚。
