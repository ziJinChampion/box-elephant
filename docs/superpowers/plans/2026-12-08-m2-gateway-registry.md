# Box Elephant M2：Gateway 模型配置与注册中心 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让一个 project 能配置模型厂商和模型、注册 MCP server、上传 skill、发布带版本的 agent，并为 M3 的运行时提供“按 id 取模型对象 / 取 agent 版本 / 取 skill 内容 / 解析 MCP 请求头”这四个进程内入口。

**Architecture:** 在 M1 的 tenancy 之上新增四个子包：`gateway`、`mcp_servers`、`skills`、`agents`，各自是 models / schemas / service / routes 四个文件。两个横切模块先行：`crypto`（密钥加密）和 `outbound`（带 SSRF 防护的出站 HTTP 客户端）。所有资源表继承 `ProjectScoped`，路由只通过 `project_scope` 取作用域。本里程碑不运行 agent，不执行任何租户代码。

**Tech Stack:** 在 M1 基础上新增 cryptography、httpx（转为运行时依赖）、langchain、langchain-openai、langchain-anthropic、mcp、pyyaml、python-multipart。

**Spec:** `docs/superpowers/specs/2026-12-07-box-elephant-design.md`（本计划实现 5.4 的密钥与 SSRF 部分，6.1 的 registry 表，6.2、6.3 的注册部分，6.11 的厂商接入、密钥、回退）。M1 遗留事项见 `docs/superpowers/plans/2026-12-08-m1-followups.md`。

## Global Constraints

- 依赖只能是 MIT / Apache-2.0 / BSD 类许可。不得引入 `langgraph-api` 或任何需要 license key 的组件。
- 仓库内（含提交信息、注释、测试数据）不得出现任何原内部系统的名称、域名、业务概念；不得提交本机路径或本机 Docker 配置。
- 代码里不得按具体的 org 名、project 名、agent 名、MCP server 名、模型名做分支。
- 所有新表继承 `ProjectScoped`，并注册隔离用例（Task 1 建立的机制）；跨 project 访问一律 404。
- 每个路由用 `SessionDep` 取会话，用 `project_scope` 取作用域。本里程碑的资源 owner 和 member 都能增删改查，API key 也可以。
- **密钥永不出现在任何响应、日志、异常信息里。** 响应里只暴露“是否已设置”或请求头的名字。
- **租户提供的每一个 URL，都只能通过 `box_elephant.outbound.guarded_client()` 去请求。** 不得直接构造 `httpx.AsyncClient` 或使用其他 HTTP 库访问租户地址。
- **平台不执行租户代码。** skill 的 `scripts/` 只存不跑；MCP 只支持 streamable HTTP，不支持 stdio。
- 注册中心的资源（厂商、模型、MCP server、skill、agent）删除一律是归档：置 `archived_at`，列表和按 id 查询都不再返回，名字可被复用。归档时清空其密钥列。
- 名字唯一性用部分唯一索引：`(project_id, name) WHERE archived_at IS NULL`。
- 业务错误用 Task 1 建立的 `box_elephant.errors`，由应用级处理器映射成 HTTP 响应，路由里不写 `try/except` 转换。
- 第三方库的调用方式以**已安装版本的源码**为准。计划里写的库 API 是意图；与安装版本不符时按意图改用正确的 API，并在报告里说明。
- `uv add <包名>` 不写版本号，提交 `uv.lock`。`ruff check .`、`ruff format --check .`、`mypy src` 零错误，不用 `# type: ignore`。
- 测试不出网。模型用可脚本化的假模型，MCP 用测试内启动的本地 server。
- 环境变量前缀 `BE_`。

### 模型分配

Task 1、5 用 sonnet 实现；Task 2、3、4、6 用 opus 实现。审查一律用 opus。

## Review Focus

设计文档没有明说、但真实使用一定会遇到的输入。每条的测试已写进对应任务。

1. **名字是空白、Unicode、超长或含分隔符**：模型名、MCP server 名、agent 名会拼进工具名和对外端点，必须按各任务给出的正则拒绝，返回 422（Task 3、4、5、6）。
2. **上传的不是 zip、是空文件、是截断的 zip**：返回 422，不能是 500（Task 5）。
3. **MCP server 返回巨大的工具列表**：超过 500 个工具或目录序列化后超过 1 MB，标记为 error 并保留上一份目录，不能把它存进库（Task 4）。
4. **URL 里带用户名密码，或不是 http / https**：`https://user:pass@host/`、`file:///etc/passwd`、`gopher://…` 一律 422（Task 2、3、4）。
5. **`BE_SECRET_KEY` 被换掉后，库里的密钥解不开**：列表接口不受影响；用到密钥的操作返回明确的错误而不是 500（Task 2、3、4）。

---

## File Structure

```
server/src/box_elephant/
├── errors.py                 NotFound / Conflict / Invalid / TooLarge 及应用级处理器
├── crypto.py                 密钥加解密
├── outbound.py               SSRF 防护：地址判定、解析校验、GuardedTransport、guarded_client
├── gateway/
│   ├── models.py             ModelProvider、Model
│   ├── schemas.py
│   ├── providers.py          厂商类型 → LangChain chat model 的构造函数表、可重试异常
│   ├── service.py            CRUD、get_chat_model、test_model
│   └── routes.py
├── mcp_servers/
│   ├── models.py             McpServer
│   ├── schemas.py
│   ├── client.py             fetch_tools：连接远程 MCP server 拉工具目录
│   ├── service.py            CRUD、refresh、resolve_headers
│   └── routes.py
├── skills/
│   ├── models.py             Skill、SkillVersion、SkillFile
│   ├── schemas.py
│   ├── parser.py             zip 校验与 SKILL.md 解析
│   ├── service.py
│   └── routes.py
└── agents/
    ├── models.py             Agent、AgentVersion
    ├── schemas.py            AgentConfig 及请求响应模型
    ├── service.py            发布、引用解析与固定、激活、load_agent_version
    └── routes.py

server/tests/
├── conftest.py               新增：自动导入 isolation_*.py；32 位以上的测试密钥
├── isolation.py              IsolationCase 增加 table 字段
├── fakes.py                  假 chat model
├── mcp_fixture.py            测试内的本地 MCP server
├── test_errors.py、test_crypto.py、test_outbound.py
├── gateway/、mcp_servers/、skills/、agents/   各含 test_*.py 和 isolation_*.py
└── tenancy/isolation_api_keys.py   由 test_api_keys_isolation.py 改名
```

---

### Task 1：M1 遗留事项与公共错误类型

建议模型：sonnet

**Files:**
- Create: `server/src/box_elephant/errors.py`、`server/tests/test_errors.py`
- Modify: `server/src/box_elephant/app.py`、`db.py`、`redis.py`、`settings.py`、`tenancy/scope.py`、`tenancy/service.py`、`tenancy/models.py`
- Create: `server/migrations/versions/<自动生成>_m1_followups.py`
- Rename: `server/tests/tenancy/test_api_keys_isolation.py` → `server/tests/tenancy/isolation_api_keys.py`
- Modify: `server/tests/conftest.py`、`isolation.py`、`test_isolation_behavior.py`、`test_isolation_structure.py`、`tenancy/test_scope.py`、`tenancy/test_setup_login.py`
- Modify: `deploy/compose.dev.yaml`、`README.md`（密钥长度说明）

**Interfaces:**
- Produces（`errors.py`）：
  ```python
  class AppError(Exception):
      status_code: int
      def __init__(self, detail: str, **extra: object) -> None  # extra 并入响应体
  class NotFound(AppError)   # 404
  class Conflict(AppError)   # 409
  class Invalid(AppError)    # 422
  class TooLarge(AppError)   # 413
  def install_error_handlers(app: FastAPI) -> None
  ```
  响应体是 `{"detail": <detail>, **extra}`。`create_app()` 调用 `install_error_handlers`。tenancy 现有的异常类不动。
- Produces（`isolation.py`）：`IsolationCase` 增加必填字段 `table: str`（该用例覆盖的表名）。新增 `CHILD_TABLES: dict[str, str] = {}`，键是只能通过父资源路由访问的子表，值是父表名。删除 `register` 里的重复注册判断，重复名字直接抛 `ValueError`。
- Produces（`conftest.py`）：在收集阶段自动导入 `tests/` 下所有文件名匹配 `isolation_*.py` 的模块。`test_isolation_behavior.py` 不再手工 import。测试用的 `BE_SECRET_KEY` 改为 `"test-secret-key-0123456789abcdef-xyz"`。
- Produces（`settings.py`）：`secret_key` 少于 32 个字符时启动报错（pydantic 校验），错误信息 `BE_SECRET_KEY must be at least 32 characters`。
- Produces（`db.py`）：`get_sessionmaker()`（`lru_cache`），`get_session` 使用它。`conftest._clear_caches` 同步清理。
- Produces（`redis.py`）：`Redis.from_url(url, socket_timeout=1, socket_connect_timeout=1)`。
- Produces（`scope.py`）：`_api_key_scope` 里 `last_used_at` 的更新改在独立连接上执行（`async with get_engine().begin() as conn`），并删掉对请求会话的 `db.commit()`。
- Produces（迁移）：`invites.role` 加 CHECK `role IN ('owner','member')`（约束名 `role`）；`memberships.user_id`、`sessions.user_id`、`invites.org_id` 加索引。
- Produces（`tenancy/service.py`）：`list_api_keys` 改用 `scoped(ApiKey, scope)`，签名改为接收 `scope: Scope`。

- [ ] **Step 1：写失败的测试**

`tests/test_errors.py`（在测试内给 `app` 加临时路由，各抛一种错误）：
- `test_app_errors_map_to_status_and_body`：`NotFound("x not found")` → 404 `{"detail": "x not found"}`；`Conflict("stale", current_version=3)` → 409 `{"detail": "stale", "current_version": 3}`；`Invalid("bad")` → 422 `{"detail": "bad"}`；`TooLarge("too big")` → 413 `{"detail": "too big"}`。

`tests/test_isolation_structure.py` 追加：
- `test_every_project_scoped_table_has_isolation_case`：所有 `ProjectScoped` 表名集合 ⊆ `{case.table for case in ISOLATION_CASES} | CHILD_TABLES.keys()`，且 `CHILD_TABLES` 的每个值都是某个已注册用例的 `table`。
- `test_table_walk_is_not_vacuous`：至少检查到一张非全局表。
- `test_resource_routes_require_project_scope`：路径不以 `/api/v1/auth`、`/api/v1/orgs/`、`/api/v1/setup`、`/healthz` 开头的每个路由，其依赖树里必须有 `project_scope`。

`tests/tenancy/test_scope.py` 追加：
- `test_scoped_selects_only_own_project`：两个 project 各一把 key，`scoped(ApiKey, scope_a)` 只返回 A 的。
- `test_api_key_touch_survives_request_failure_without_committing_request_session`：用 API key 请求一个会 403 的路由后，`last_used_at` 已更新。

`tests/tenancy/test_setup_login.py` 追加：
- `test_login_fails_open_when_redis_is_down`：把 `get_redis` 换成指向一个关闭端口的客户端，正确密码登录仍返回 200，错误密码返回 401，且请求在 5 秒内返回。

`tests/test_health.py` 追加：
- `test_short_secret_key_is_rejected`：`Settings(secret_key="short", ...)` 抛 `ValidationError`，信息含 `at least 32 characters`。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/test_errors.py tests/test_isolation_structure.py tests/tenancy/test_scope.py tests/tenancy/test_setup_login.py tests/test_health.py -v`
Expected: 新增测试 FAIL（`box_elephant.errors` 不存在、`IsolationCase` 没有 `table` 等）。

- [ ] **Step 3：实现**，并生成迁移：`uv run alembic revision --autogenerate -m "m1 followups"`，人工核对包含上面列出的 CHECK 和三个索引。

- [ ] **Step 4：运行全部测试和检查**

Run: `cd server && uv run pytest -q && uv run ruff check . && uv run ruff format --check . && uv run mypy src`
Expected: 全部通过。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "chore: M1 follow-ups, shared error types, isolation case discovery"
```

---

### Task 2：密钥加密与出站 SSRF 防护

建议模型：opus

**Files:**
- Create: `server/src/box_elephant/crypto.py`、`server/src/box_elephant/outbound.py`
- Test: `server/tests/test_crypto.py`、`server/tests/test_outbound.py`
- Modify: `server/pyproject.toml`（`uv add cryptography httpx`；httpx 从 dev 组移到运行时依赖）

**Interfaces:**
- Consumes: `get_settings()`（`secret_key`、`allow_private_network`）、`errors.Invalid`。
- Produces（`crypto.py`）：
  ```python
  class SecretDecryptError(Exception)
  def encrypt_secret(plaintext: str) -> str
  def decrypt_secret(token: str) -> str
  def redact(text: str, *secrets: str) -> str   # 把 text 里出现的每个非空 secret 替换成 "***"
  ```
  - 密钥派生：HKDF-SHA256，输入 `secret_key` 的 UTF-8 字节，`info=b"box-elephant/secrets/v1"`，无 salt，长度 32，再 urlsafe base64 后作为 Fernet 密钥。
  - 密文格式：`"v1:" + Fernet 令牌`。没有 `v1:` 前缀、密钥不对、令牌损坏，一律抛 `SecretDecryptError`，异常信息固定为 `secret cannot be decrypted`，不带任何密文或密钥内容。
  - 派生出的 Fernet 对象按 `secret_key` 缓存。
- Produces（`outbound.py`）：
  ```python
  class BlockedDestination(Exception)          # 信息固定为 "destination not allowed"
  def is_public_ip(ip: str) -> bool
  def validate_outbound_url(url: str) -> str   # 返回规范化后的 URL；不合规抛 errors.Invalid
  async def resolve_checked(host: str, port: int) -> list[str]
  class GuardedTransport(httpx.AsyncBaseTransport)
  def guarded_client(**kwargs: Any) -> httpx.AsyncClient
  ```
  - `is_public_ip`：用 `ipaddress`。IPv4 映射的 IPv6 地址（`::ffff:a.b.c.d`）先还原成 IPv4 再判断。结果为 `ip.is_global` 且不是多播。
  - `validate_outbound_url`：scheme 必须是 `http` 或 `https`；必须有 host；不得带 userinfo；不得带 fragment。分别抛 `Invalid("url scheme must be http or https")`、`Invalid("url must have a host")`、`Invalid("url must not contain credentials")`、`Invalid("url must not contain a fragment")`。只做语法校验，不解析 DNS。
  - `resolve_checked`：`loop.getaddrinfo` 解析（host 是 IP 字面量时同样走这条路径）。`allow_private_network` 为 false 时，**只要有一个**解析结果不是公网地址就抛 `BlockedDestination`。解析失败抛 `BlockedDestination`。返回去重后的地址列表。
  - `GuardedTransport.handle_async_request`：
    - scheme 不是 http / https → `BlockedDestination`。
    - `allow_private_network` 为 true：原样交给内部的 `httpx.AsyncHTTPTransport`。
    - 为 false：`resolve_checked` 后，把请求 URL 的 host 换成校验过的第一个地址，`Host` 头保持原主机名（含非默认端口），并设置 `request.extensions["sni_hostname"]` 为原主机名，使 TLS 证书仍按主机名校验。这样连接的就是校验过的那个 IP，DNS 在校验后变化也不影响。
    - 构造函数接受可选的 `inner: httpx.AsyncBaseTransport`，测试用它注入 `httpx.MockTransport`。
    - 每次请求时读取 `get_settings()`，不在构造时固化开关。
  - `guarded_client(**kwargs)`：`httpx.AsyncClient(transport=GuardedTransport(), follow_redirects=False, timeout=30.0, **kwargs)`；调用方传入 `transport` 或 `follow_redirects` 时抛 `TypeError`。不跟随重定向，避免先给公网地址再 302 到内网。

- [ ] **Step 1：写失败的测试**

`tests/test_crypto.py`：
- `test_roundtrip`：`decrypt_secret(encrypt_secret("sk-abc")) == "sk-abc"`，密文以 `v1:` 开头且不含 `sk-abc`。
- `test_same_plaintext_encrypts_differently`：两次加密结果不同。
- `test_wrong_key_raises`：换 `BE_SECRET_KEY`（清缓存）后解密抛 `SecretDecryptError`，`str(exc) == "secret cannot be decrypted"`。
- `test_garbage_and_missing_prefix_raise`：`"v1:garbage"`、`"abc"`、`""` 都抛 `SecretDecryptError`。
- `test_redact`：`redact("key sk-abc failed", "sk-abc", "") == "key *** failed"`。

`tests/test_outbound.py`：
- `test_is_public_ip`（参数化）：false 的有 `127.0.0.1`、`10.0.0.1`、`172.16.0.1`、`192.168.1.1`、`169.254.169.254`、`100.64.0.1`、`0.0.0.0`、`224.0.0.1`、`::1`、`fc00::1`、`fe80::1`、`::ffff:127.0.0.1`、`::ffff:10.0.0.1`；true 的有 `8.8.8.8`、`1.1.1.1`、`2606:4700:4700::1111`。
- `test_validate_outbound_url`（参数化）：`https://user:pass@example.com/`、`file:///etc/passwd`、`gopher://example.com/`、`https:///path`、`https://example.com/#frag` 各抛 `Invalid`，`detail` 为上面对应的文案；`https://example.com/v1` 和 `http://example.com:8080/x` 通过。
- 以下用 `monkeypatch` 替换 `outbound` 内的解析函数，并用 `httpx.MockTransport` 作为 `inner`：
  - `test_guard_off_passes_request_through_unchanged`：`allow_private_network` true，请求 `http://127.0.0.1:9/x` 到达 inner，URL 未被改写。
  - `test_guard_on_blocks_private_resolution`：false，主机名解析到 `10.0.0.5` → `BlockedDestination`，inner 未被调用。
  - `test_guard_on_blocks_mixed_resolution`：解析到 `["8.8.8.8", "10.0.0.5"]` → `BlockedDestination`。
  - `test_guard_on_blocks_ip_literals_and_metadata`：`http://169.254.169.254/latest/meta-data` 和 `http://[::1]/` → `BlockedDestination`。
  - `test_guard_on_pins_validated_ip`：解析到 `93.184.216.34`，inner 收到的请求 URL host 是该 IP，`Host` 头是原主机名，`extensions["sni_hostname"]` 是原主机名。
  - `test_guard_on_preserves_non_default_port_in_host_header`：`https://api.example.com:8443/v1` → `Host: api.example.com:8443`，URL 端口仍是 8443。
  - `test_redirects_are_not_followed`：inner 返回 302 到 `http://127.0.0.1/`，客户端拿到的就是 302，inner 只被调用一次。
  - `test_resolution_failure_is_blocked`：解析抛 `gaierror` → `BlockedDestination`。
  - `test_guarded_client_rejects_transport_override`：`guarded_client(transport=...)` 和 `guarded_client(follow_redirects=True)` 抛 `TypeError`。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/test_crypto.py tests/test_outbound.py -v`
Expected: FAIL，模块不存在。

- [ ] **Step 3：实现 `crypto.py` 和 `outbound.py`**

`sni_hostname` 扩展的行为（连接 IP 时证书按该主机名校验）要在已安装的 httpx / httpcore 源码里确认；若该版本不支持，停下并报告，不要退化成不校验证书。

- [ ] **Step 4：运行全部测试和检查**

Run: `cd server && uv run pytest -q && uv run ruff check . && uv run ruff format --check . && uv run mypy src`
Expected: 全部通过。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat: secret encryption and SSRF-guarded outbound HTTP client"
```

---

### Task 3：Gateway —— 模型厂商、模型、进程内取模型

建议模型：opus

**Files:**
- Create: `server/src/box_elephant/gateway/{__init__,models,schemas,providers,service,routes}.py`
- Create: `server/migrations/versions/<自动生成>_gateway.py`
- Modify: `server/src/box_elephant/app.py`（挂载路由）、`server/migrations/env.py`（导入 models）
- Create: `server/tests/fakes.py`、`server/tests/gateway/{__init__,test_providers,test_models,test_get_chat_model,isolation_gateway}.py`
- Modify: `server/pyproject.toml`（`uv add langchain langchain-openai langchain-anthropic`）

**Interfaces:**
- Consumes: `crypto`、`outbound.guarded_client`、`outbound.validate_outbound_url`、`errors`、`project_scope`、`scoped`、`SessionDep`、`isolation.register`。
- Produces（表，均为 `IdMixin, ProjectScoped, Base`，另有 `archived_at: datetime | None`）：

  | 类 / 表 | 列 |
  |---|---|
  | `ModelProvider` / `model_providers` | `name: str`、`type: str`（CHECK，名 `type`：`openai`、`anthropic`、`openai_compatible`）、`base_url: str \| None`、`secret_enc: str \| None` |
  | `Model` / `models` | `provider_id`（FK `model_providers.id`，CASCADE，索引）、`name: str`、`model_id: str`、`fallbacks: list[str]`（JSONB，默认 `[]`，存模型 id 字符串） |

  两张表都有部分唯一索引 `(project_id, name) WHERE archived_at IS NULL`。
- 名字规则：厂商名 1 到 100 个字符，去首尾空白后不得为空。模型名匹配 `^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,99}$`（它是对外端点里的模型名）。`model_id` 1 到 200 个字符。
- 厂商类型规则：
  - `openai`、`anthropic`：必须有 `secret`，不得有 `base_url`。
  - `openai_compatible`：必须有 `base_url`（过 `validate_outbound_url`），`secret` 可选。
- Produces（`schemas.py`）：`SamplingParams`（`extra="forbid"`）：`temperature: float | None`（0 到 2）、`top_p: float | None`（0 到 1）、`max_tokens: int | None`（1 到 1_000_000）。Task 6 复用。
- Produces（`providers.py`）：
  ```python
  @dataclass(frozen=True)
  class ProviderConfig:
      type: str
      base_url: str | None
      api_key: str | None

  ProviderBuilder = Callable[[ProviderConfig, str, dict[str, Any]], BaseChatModel]
  PROVIDER_BUILDERS: dict[str, ProviderBuilder]
  RETRIABLE_ERRORS: tuple[type[Exception], ...]
  ```
  - `openai` → `ChatOpenAI(model=…, api_key=…, **params)`。
  - `anthropic` → `ChatAnthropic(model=…, api_key=…, **params)`。
  - `openai_compatible` → `ChatOpenAI(model=…, api_key=… 或 "not-needed", base_url=…, http_async_client=guarded_client(), **params)`。这是唯一会访问租户地址的类型，必须走 `guarded_client`。
  - `RETRIABLE_ERRORS`：openai 和 anthropic 两个 SDK 各自的限流、超时、连接错误、5xx 异常类。
  - 新增厂商类型 = 在这个表里加一项并加上对应的 CHECK 值，别处不改。
- Produces（`service.py`）：
  ```python
  async def get_chat_model(
      db: AsyncSession, scope: Scope, model_id: uuid.UUID, params: SamplingParams | None = None
  ) -> BaseChatModel
  async def test_model(db: AsyncSession, scope: Scope, model_id: uuid.UUID) -> TestResult
  ```
  - `get_chat_model`：按 `scoped()` 取未归档的模型及其未归档的厂商，取不到抛 `NotFound("model not found")`。解密密钥，调对应的 builder。若 `fallbacks` 非空，对每个备用模型同样构造（**不再展开备用模型自己的 fallbacks**），用 `.with_fallbacks(备用列表, exceptions_to_handle=RETRIABLE_ERRORS)` 包装。已归档的备用模型跳过。密钥解不开时抛 `Invalid("secret cannot be decrypted")`。
  - `test_model`：`get_chat_model` 后 `ainvoke("ping")`，整体超时 30 秒。返回 `TestResult(ok: bool, latency_ms: int | None, error: str | None)`。失败时 `error` 是 `"<异常类名>: <信息>"`，先用 `crypto.redact` 抹掉密钥，再截断到 300 个字符。任何异常都被捕获并体现在 `ok=False` 里。
- Produces（路由，前缀 `/api/v1`，全部依赖 `project_scope`）：

  | 方法与路径 | 请求体 | 成功 | 失败 |
  |---|---|---|---|
  | `GET /model-providers` | — | 200 `[ProviderOut]` | |
  | `POST /model-providers` | `{name, type, base_url?, secret?}` | 201 `ProviderOut` | 规则不符 422；同名 409 `{"detail": "name already exists"}` |
  | `PATCH /model-providers/{id}` | `{name?, secret?}` | 200 `ProviderOut` | 404；409 |
  | `DELETE /model-providers/{id}` | — | 204 | 还有未归档的模型 409 `{"detail": "provider has models"}` |
  | `GET /models` | — | 200 `[ModelOut]` | |
  | `POST /models` | `{provider_id, name, model_id, fallbacks?}` | 201 `ModelOut` | 厂商不存在 422 `{"detail": "provider not found"}`；fallbacks 不合规 422；同名 409 |
  | `PATCH /models/{id}` | `{name?, fallbacks?}` | 200 `ModelOut` | 404；422；409 |
  | `DELETE /models/{id}` | — | 204 | 被其他未归档模型的 fallbacks 引用 409 `{"detail": "model is used as a fallback"}` |
  | `POST /models/{id}/test` | — | 200 `{ok, latency_ms, error}` | 404 |

  - `ProviderOut`：`{id, name, type, base_url, has_secret, created_at}`。`ModelOut`：`{id, name, provider_id, model_id, fallbacks, created_at}`。
  - `fallbacks` 规则：最多 3 个；不重复；不含自己；每个都是本 project 未归档的模型。不合规时 `detail` 分别为 `too many fallbacks`、`duplicate fallback`、`model cannot be its own fallback`、`fallback model not found`。
  - `provider_id` 和 `model_id` 创建后不可改（PATCH 不接受这两个字段，`extra="forbid"`）。厂商的 `type` 和 `base_url` 同样不可改。
  - 归档厂商时清空 `secret_enc`。
- Produces（`tests/fakes.py`）：
  - `fake_model(*replies: str) -> BaseChatModel`：依次返回给定回复的假 chat model。
  - `RaisingChatModel(exc: Exception)`：`BaseChatModel` 子类，调用即抛出给定异常。
  - `patch_provider(monkeypatch, type_: str, builder: ProviderBuilder) -> None`：替换 `PROVIDER_BUILDERS[type_]`。
- 隔离用例（`isolation_gateway.py`）：`model_providers`（item 为 `DELETE /model-providers/{id}`）和 `models`（item 为 `DELETE /models/{id}`）。

- [ ] **Step 1：写失败的测试**

`tests/gateway/test_providers.py`：
- `test_create_openai_provider_hides_and_encrypts_secret`：响应 `has_secret` 为 true、不含 `secret` 或 `secret_enc`；库里 `secret_enc` 以 `v1:` 开头且不含明文。
- `test_type_rules`（参数化）：`openai` 无 secret → 422；`openai` 带 base_url → 422；`openai_compatible` 无 base_url → 422；`openai_compatible` 无 secret → 201 且 `has_secret` false；未知 type → 422。
- `test_base_url_validation`（参数化）：`https://user:pass@h/`、`file:///etc/passwd`、`gopher://h/` → 422。
- `test_name_rules`：`"   "` → 422；101 个字符 → 422；同名 → 409；归档后同名可再建。
- `test_patch_rotates_secret_and_rejects_immutable_fields`：PATCH `secret` 后库里密文变了；PATCH `type` 或 `base_url` → 422。
- `test_delete_archives_and_wipes_secret`：DELETE 后列表不含它、按 id PATCH 404、库里 `archived_at` 非空且 `secret_enc` 为空。
- `test_delete_with_models_is_409`。
- `test_api_key_can_manage_registry`：用 API key 客户端创建厂商 → 201。

`tests/gateway/test_models.py`：
- `test_create_and_list`。
- `test_model_name_rules`（参数化）：`"my model"`、`"模型"`、`""`、`"-x"`、101 个字符 → 422；`"gpt-4o"`、`"claude:latest"`、`"a.b_c"` → 201。
- `test_provider_from_other_project_is_422_provider_not_found`：与不存在的 id 响应完全相同。
- `test_fallback_rules`（参数化）：4 个 → `too many fallbacks`；重复 → `duplicate fallback`；自己（PATCH 时）→ `model cannot be its own fallback`；不存在或别的 project → `fallback model not found`。
- `test_delete_model_used_as_fallback_is_409`。
- `test_immutable_fields`：PATCH `model_id` 或 `provider_id` → 422。

`tests/gateway/test_get_chat_model.py`（用 `patch_provider`）：
- `test_returns_working_model`：`fake_model("pong")`，`ainvoke` 结果内容为 `pong`。
- `test_builder_receives_decrypted_key_base_url_and_params`：记录 builder 入参，断言 `api_key` 是明文、`base_url` 正确、`params == {"temperature": 0.2}`（未设置的字段不传）。
- `test_fallback_used_on_retriable_error`：主模型抛 `RETRIABLE_ERRORS[0]` 的实例，备用模型返回 `backup` → 结果为 `backup`。
- `test_non_retriable_error_is_not_swallowed`：主模型抛 `ValueError("boom")` → 向上抛出。
- `test_fallbacks_are_not_expanded_recursively`：A 的备用是 B，B 的备用是 C；A 和 B 都抛可重试错误 → 错误向上抛出，C 未被调用。
- `test_archived_fallback_is_skipped`。
- `test_model_from_other_project_is_not_found`。
- `test_undecryptable_secret_is_invalid_not_500`：直接把库里 `secret_enc` 改成 `v1:garbage` → `Invalid("secret cannot be decrypted")`；经 `POST /models/{id}/test` 时返回 200 且 `ok` false、`error` 含 `secret cannot be decrypted`。列表接口仍返回 200。
- `test_test_endpoint_ok`：`{"ok": true, "latency_ms": <非负整数>, "error": null}`。
- `test_test_endpoint_redacts_secret_and_truncates`：模型抛的异常信息里含密钥明文和 1000 个字符 → `error` 不含明文、长度不超过 300。
- `test_openai_compatible_builder_uses_guarded_client`：不打补丁，直接调真实 builder，断言返回对象的异步 HTTP 客户端的 transport 是 `GuardedTransport`。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/gateway -v`
Expected: FAIL，模块不存在。

- [ ] **Step 3：实现**，并生成迁移：`uv run alembic revision --autogenerate -m "gateway"`。核对 CHECK、外键、两个部分唯一索引（autogenerate 可能漏掉 `postgresql_where`，需手工补）。

- [ ] **Step 4：运行全部测试和检查**

Run: `cd server && uv run pytest -q && uv run ruff check . && uv run ruff format --check . && uv run mypy src`
Expected: 全部通过，包括隔离结构测试（新表已有用例）。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(gateway): model providers, models, in-process chat model factory"
```

---

### Task 4：MCP server 注册与工具目录

建议模型：opus

**Files:**
- Create: `server/src/box_elephant/mcp_servers/{__init__,models,schemas,client,service,routes}.py`
- Create: `server/migrations/versions/<自动生成>_mcp_servers.py`
- Modify: `server/src/box_elephant/app.py`、`server/migrations/env.py`
- Create: `server/tests/mcp_fixture.py`、`server/tests/mcp_servers/{__init__,test_mcp_servers,test_resolve_headers,isolation_mcp_servers}.py`
- Modify: `server/pyproject.toml`（`uv add mcp`）

**Interfaces:**
- Consumes: `crypto`、`outbound`、`errors`、`project_scope`、`scoped`、`SessionDep`。
- Produces（表 `mcp_servers`，类 `McpServer`，`IdMixin, ProjectScoped, Base`）：
  `name: str`、`url: str`、`auth_type: str`（CHECK 名 `auth_type`：`none`、`static_headers`、`forward`）、`headers_enc: str | None`（加密的 JSON 对象）、`forward_rules: list[dict]`（JSONB，默认 `[]`）、`tool_catalog: list[dict]`（JSONB，默认 `[]`）、`catalog_hash: str | None`、`status: str`（CHECK 名 `status`：`unknown`、`ok`、`error`；默认 `unknown`）、`last_error: str | None`、`last_refreshed_at: datetime | None`、`archived_at: datetime | None`。部分唯一索引 `(project_id, name) WHERE archived_at IS NULL`。
- 名字规则：`^[a-z0-9]([a-z0-9-]{0,62}[a-z0-9])?$`。名字会拼进工具名 `mcp__<name>__<tool>`，所以不允许下划线和大写。创建后不可改。
- 鉴权规则：
  - `none`：不得带 `headers` 或 `forward_rules`。
  - `static_headers`：`headers` 是 1 到 20 个键值对。
  - `forward`：`forward_rules` 是 1 到 20 条 `{header: str, context_key: str, required: bool = true}`；`context_key` 匹配 `^[a-zA-Z0-9_.-]{1,100}$`。
  - 请求头名字必须是合法的 HTTP token，且不区分大小写地不在禁用集内：`host`、`content-length`、`transfer-encoding`、`connection`、`upgrade`、`te`、`trailer`、`proxy-authorization`、`mcp-session-id`。违反时 422 `{"detail": "header not allowed: <名字>"}`。请求头的值不得含 CR 或 LF。
- Produces（`client.py`）：
  ```python
  @dataclass(frozen=True)
  class ToolInfo:
      name: str
      description: str
      input_schema: dict[str, Any]

  class CatalogTooLarge(Exception)
  async def fetch_tools(url: str, headers: dict[str, str]) -> list[ToolInfo]
  ```
  - 用 `mcp` SDK 的 streamable HTTP 客户端连接、`initialize`、`list_tools`（有分页游标就翻完）。
  - HTTP 连接必须经由 `guarded_client`（SDK 提供注入 httpx 客户端工厂的参数；以安装版本为准）。
  - 整体超时 20 秒。
  - 工具数超过 500，或目录序列化后超过 1 MB，抛 `CatalogTooLarge`。
- Produces（`service.py`）：
  ```python
  def catalog_hash(tools: list[ToolInfo]) -> str
  def resolve_headers(server: McpServer, context: Mapping[str, str]) -> dict[str, str]
  async def refresh(db, scope, server_id: uuid.UUID, context: Mapping[str, str] | None = None) -> McpServer
  ```
  - `catalog_hash`：工具按 `name` 排序后，`json.dumps(..., sort_keys=True, separators=(",", ":"))` 的 SHA-256 十六进制。
  - `resolve_headers`（M3 运行时也用它）：`none` → `{}`；`static_headers` → 解密后的字典；`forward` → 按规则从 `context` 取值，`required` 且缺失时抛 `Invalid("missing context key: <key>")`，非必需且缺失则跳过。解密失败抛 `Invalid("secret cannot be decrypted")`。
  - `refresh`：`resolve_headers` → `fetch_tools`。
    - 成功：写 `tool_catalog`、`catalog_hash`，`status="ok"`，`last_error=None`，`last_refreshed_at=now`。
    - 失败（连接错误、超时、协议错误、`CatalogTooLarge`、`BlockedDestination`）：**保留上一份 `tool_catalog` 和 `catalog_hash`**，`status="error"`，`last_error` 为 `"<异常类名>: <信息>"`，经 `redact` 抹掉所有请求头的值后截断到 300 个字符。不向上抛异常。
    - `Invalid`（缺少必需的 context key、密钥解不开）向上抛，不改库。
- Produces（路由）：

  | 方法与路径 | 请求体 | 成功 | 失败 |
  |---|---|---|---|
  | `GET /mcp-servers` | — | 200 `[McpServerOut]` | |
  | `GET /mcp-servers/{id}` | — | 200 `McpServerOut` | 404 |
  | `POST /mcp-servers` | `{name, url, auth_type, headers?, forward_rules?, context?}` | 201 `McpServerOut` | 422；同名 409；目的地址被拦截 422 `{"detail": "destination not allowed"}` |
  | `PATCH /mcp-servers/{id}` | `{url?, auth_type?, headers?, forward_rules?}` | 200 `McpServerOut` | 404；422 |
  | `POST /mcp-servers/{id}/refresh` | `{context?}` | 200 `McpServerOut` | 404；422 |
  | `DELETE /mcp-servers/{id}` | — | 204 | 404 |

  - `McpServerOut`：`{id, name, url, auth_type, header_names, forward_rules, tools, catalog_hash, status, last_error, last_refreshed_at, created_at}`。`header_names` 是静态请求头的名字列表（已排序）；**值永不返回**。`tools` 是 `[{name, description, input_schema}]`。
  - 创建：先校验，再做一次 `refresh`。若这次失败的原因是 `BlockedDestination`，整个创建回滚并返回 422（设计文档的 SSRF 验收条件）。其他原因的失败照常创建，`status` 为 `error`。
  - `context` 只用于当次刷新，不落库、不写日志。`forward` 类型在创建或刷新时缺少必需的 context key → 422。
  - PATCH 改了 `url` 或鉴权相关字段后自动 `refresh` 一次；`auth_type` 改变时，旧类型的数据（`headers_enc` 或 `forward_rules`）清空。
  - 归档时清空 `headers_enc`。
- Produces（`tests/mcp_fixture.py`）：session 级 fixture `mcp_server`，在 `127.0.0.1` 的随机端口上用 `mcp` SDK 起一个 streamable HTTP server（后台线程里的 uvicorn），带两个工具 `echo(text: str)` 和 `add(a: int, b: int)`。fixture 对象提供 `url`、`last_headers`（最近一次请求的请求头，小写键）、`set_tools(n: int)`（把工具数改成 n 个，用于超限测试）、`stop()` / `start()`。
- 隔离用例：`mcp_servers`（item 为 `GET /mcp-servers/{id}`）。

- [ ] **Step 1：写失败的测试**

`tests/mcp_servers/test_mcp_servers.py`：
- `test_create_fetches_catalog`：`status == "ok"`，`tools` 的名字集合是 `{"echo", "add"}`，`echo` 的 `input_schema` 里有 `text`，`catalog_hash` 是 64 位十六进制。
- `test_hash_is_stable_across_refresh`：刷新两次 hash 不变。
- `test_static_headers_reach_server_and_are_never_returned`：创建时带 `{"X-Api-Key": "s3cret"}`；`mcp_server.last_headers["x-api-key"] == "s3cret"`；响应里 `header_names == ["X-Api-Key"]`，整个响应文本不含 `s3cret`；库里 `headers_enc` 以 `v1:` 开头。
- `test_forward_rules_use_one_off_context`：规则 `{header: "Authorization", context_key: "user_token"}`，创建时带 `context: {"user_token": "Bearer abc"}` → server 收到该头；库里任何列都不含 `Bearer abc`。
- `test_forward_missing_required_context_is_422`：`{"detail": "missing context key: user_token"}`，且没有新建行。
- `test_unreachable_server_is_created_with_error_status`：指向关闭的端口 → 201，`status == "error"`，`last_error` 非空，`tools == []`。
- `test_refresh_failure_keeps_previous_catalog`：先成功，`mcp_server.stop()` 后刷新 → `status == "error"`，`tools` 和 `catalog_hash` 与之前相同；`start()` 后再刷新恢复 `ok`。
- `test_oversized_catalog_is_rejected_and_previous_kept`：`set_tools(501)` 后刷新 → `status == "error"`，`last_error` 以 `CatalogTooLarge` 开头，`tools` 仍是原来的两个。
- `test_last_error_redacts_header_values`：静态头值为 `s3cret`，让连接失败的异常信息里带上该值（打补丁让 `fetch_tools` 抛含该值的异常）→ `last_error` 不含 `s3cret`。
- `test_blocked_destination_rejects_creation`：`BE_ALLOW_PRIVATE_NETWORK=false`（清缓存）后创建指向 `mcp_server.url` 的 server → 422 `{"detail": "destination not allowed"}`，库里没有新行。
- `test_name_rules`（参数化）：`"My_Server"`、`"a__b"`、`"-a"`、`"a-"`、`""`、65 个字符、`"服务"` → 422；`"github"`、`"my-server-2"` → 201。
- `test_url_rules`（参数化）：带凭据、`file://`、`gopher://` → 422。
- `test_header_rules`（参数化）：`Host`、`content-length`、`Mcp-Session-Id`、含空格的名字 → 422 `header not allowed: …`；值含 `\r\n` → 422。
- `test_auth_type_shape_rules`：`none` 带 headers → 422；`static_headers` 无 headers → 422；`forward` 无规则 → 422。
- `test_patch_auth_type_clears_old_auth_data`：从 `static_headers` 改为 `none` 后库里 `headers_enc` 为空。
- `test_name_is_immutable`：PATCH `name` → 422。
- `test_delete_archives_and_wipes_headers`。
- `test_undecryptable_headers`：把 `headers_enc` 改成 `v1:garbage`；`GET` 仍 200 且 `header_names == []`；`refresh` → 422 `{"detail": "secret cannot be decrypted"}`。

`tests/mcp_servers/test_resolve_headers.py`：
- `none` → `{}`；`static_headers` → 解密后的字典；`forward` 必需缺失 → `Invalid`；非必需缺失 → 不含该头；context 里多余的键被忽略。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/mcp_servers -v`
Expected: FAIL，模块不存在。

- [ ] **Step 3：实现**，生成迁移 `uv run alembic revision --autogenerate -m "mcp servers"`，核对 CHECK 和部分唯一索引。

- [ ] **Step 4：运行全部测试和检查**

Run: `cd server && uv run pytest -q && uv run ruff check . && uv run ruff format --check . && uv run mypy src`
Expected: 全部通过。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(mcp): remote MCP server registry with tool catalog"
```

---

### Task 5：Skill 上传与版本

建议模型：sonnet

**Files:**
- Create: `server/src/box_elephant/skills/{__init__,models,schemas,parser,service,routes}.py`
- Create: `server/migrations/versions/<自动生成>_skills.py`
- Modify: `server/src/box_elephant/app.py`、`server/migrations/env.py`
- Create: `server/tests/skills/{__init__,test_parser,test_skills,isolation_skills}.py`
- Modify: `server/tests/isolation.py`（`CHILD_TABLES` 加两项）、`server/pyproject.toml`（`uv add pyyaml python-multipart`）

**Interfaces:**
- Consumes: `errors`、`project_scope`、`scoped`、`SessionDep`。
- Produces（表，均为 `IdMixin, ProjectScoped, Base`）：

  | 类 / 表 | 列 |
  |---|---|
  | `Skill` / `skills` | `name`、`description`、`current_version: int`、`archived_at`；部分唯一索引 `(project_id, name) WHERE archived_at IS NULL` |
  | `SkillVersion` / `skill_versions` | `skill_id`（FK CASCADE，索引）、`version: int`、`content_hash: str`、`instructions: str`（Text）、`frontmatter: dict`（JSONB）、`size_bytes: int`；`(skill_id, version)` 唯一 |
  | `SkillFile` / `skill_files` | `skill_version_id`（FK CASCADE，索引）、`path: str`、`content: bytes`（LargeBinary）、`size: int`；`(skill_version_id, path)` 唯一 |

  `CHILD_TABLES` 加入 `"skill_versions": "skills"` 和 `"skill_files": "skills"`。
- Produces（`parser.py`）：
  ```python
  MAX_ZIP_BYTES = 5 * 1024 * 1024
  MAX_UNPACKED_BYTES = 5 * 1024 * 1024
  MAX_ENTRIES = 200

  @dataclass(frozen=True)
  class ParsedSkill:
      name: str
      description: str
      instructions: str            # SKILL.md 去掉 frontmatter 后的正文
      frontmatter: dict[str, Any]
      files: dict[str, bytes]      # 规范化后的相对路径 → 内容，含 SKILL.md
      content_hash: str
      size_bytes: int

  def parse_skill_zip(data: bytes) -> ParsedSkill
  ```
  规则（违反时抛 `errors.Invalid`，`detail` 如括号内所示；体积类抛 `errors.TooLarge`）：
  - 不是合法的 zip，包括空内容和截断的文件（`not a valid zip file`）。
  - 条目数超过 `MAX_ENTRIES`（`too many files`）。
  - 解压总大小超过 `MAX_UNPACKED_BYTES`：**边读边累计，不信任 zip 头里声明的大小**，超过即停止并抛 `TooLarge("skill is too large")`。
  - 条目路径：拒绝绝对路径、含 `..` 段、含反斜杠、含 NUL、符号链接条目（`invalid path: <路径>`）。目录条目跳过。
  - 若所有条目都在同一个顶层目录下，去掉这一层。
  - 根目录必须有 `SKILL.md`（`SKILL.md not found`），必须是 UTF-8（`SKILL.md is not valid UTF-8`）。
  - `SKILL.md` 以 `---` 行开头的 YAML frontmatter，用 `yaml.safe_load` 解析，必须是映射（`invalid frontmatter`）。
  - `name` 匹配 `^[a-z0-9]([a-z0-9-]{0,62}[a-z0-9])?$`（`invalid skill name`）；`description` 是 1 到 1024 个字符的字符串（`invalid skill description`）。
  - `content_hash`：按路径排序后，对每个文件依次喂入 `路径 + "\0" + sha256(内容) 的十六进制 + "\n"`，取整体 SHA-256 十六进制。
- Produces（`service.py`，M3 也用）：
  ```python
  async def load_skill_version(db, scope, skill_id: uuid.UUID, version: int | None) -> SkillVersion  # None 表示当前版本
  async def read_skill_file(db, scope, skill_version_id: uuid.UUID, path: str) -> bytes
  ```
  取不到分别抛 `NotFound("skill not found")`、`NotFound("skill version not found")`、`NotFound("file not found")`。子表的查询一律先经 `scoped()` 取到父 `Skill`。
- Produces（路由）：

  | 方法与路径 | 请求 | 成功 | 失败 |
  |---|---|---|---|
  | `GET /skills` | — | 200 `[SkillOut]` | |
  | `GET /skills/{id}` | — | 200 `SkillOut` | 404 |
  | `POST /skills` | multipart，字段 `file` | 201 `SkillOut` | 422；413；同名 409 |
  | `POST /skills/{id}/versions` | multipart，字段 `file` | 201 `SkillVersionOut`；内容与当前版本相同时 200 并返回当前版本 | 404；422；413；`name` 与 skill 不同 422 `{"detail": "skill name mismatch"}` |
  | `GET /skills/{id}/versions` | — | 200 `[SkillVersionSummary]` | 404 |
  | `GET /skills/{id}/versions/{version}` | — | 200 `SkillVersionOut` | 404 |
  | `GET /skills/{id}/versions/{version}/files/{path:path}` | — | 200 原始字节 | 404 |
  | `DELETE /skills/{id}` | — | 204 | 404 |

  - `SkillOut`：`{id, name, description, current_version, created_at}`。
  - `SkillVersionOut`：`{skill_id, version, content_hash, instructions, files: [{path, size}], has_scripts, size_bytes, created_at}`。`has_scripts` 表示存在 `scripts/` 下的文件。
  - 上传体：流式读取，超过 `MAX_ZIP_BYTES` 即停止并返回 413 `{"detail": "skill is too large"}`，不把超限内容全部读进内存。
  - 新版本：对 skill 行 `FOR UPDATE` 后取 `current_version + 1`，并更新 skill 的 `description`。
  - 文件下载的响应头固定为 `Content-Type: application/octet-stream`、`Content-Disposition: attachment`、`X-Content-Type-Options: nosniff`。内容是租户上传的，不能让浏览器当成页面渲染。
  - `scripts/` 下的文件照常存储和下载，但平台没有任何执行它们的代码路径。
- 隔离用例：`skills`（item 为 `GET /skills/{id}`）。另在 `test_skills.py` 里直接测子路由：B 的客户端访问 A 的 `/skills/{id}/versions`、`/versions/1`、`/versions/1/files/SKILL.md` 均为 404。

- [ ] **Step 1：写失败的测试**

`tests/skills/test_parser.py`（用辅助函数 `make_zip(files: dict[str, bytes]) -> bytes` 构造）：
- `test_parses_minimal_skill`：name、description、instructions（不含 frontmatter）、`files` 的键、`size_bytes`。
- `test_strips_single_top_level_directory`：条目都在 `my-skill/` 下 → `files` 的键是去掉前缀后的路径。
- `test_hash_is_order_independent_and_content_sensitive`：条目顺序不同 hash 相同；改一个字节 hash 不同。
- `test_not_a_zip`（参数化）：`b""`、`b"hello"`、一个合法 zip 截掉后半 → `Invalid("not a valid zip file")`。
- `test_missing_skill_md`、`test_skill_md_not_utf8`、`test_invalid_frontmatter`（参数化：无 frontmatter、frontmatter 是列表、YAML 语法错误）。
- `test_name_and_description_rules`（参数化）：`"My Skill"`、`"a_b"`、`""`、65 个字符 → `invalid skill name`；description 缺失、空、1025 个字符、不是字符串 → `invalid skill description`。
- `test_unsafe_paths`（参数化）：`../evil`、`/abs/path`、`a/../../b`、`a\\b`、含 NUL → `Invalid`，`detail` 以 `invalid path:` 开头。
- `test_symlink_entry_is_rejected`。
- `test_too_many_files`：201 个条目 → `too many files`。
- `test_zip_bomb_is_stopped_by_streaming_limit`：一个 6 MB 的全零文件压成很小的 zip → `TooLarge("skill is too large")`。
- `test_yaml_is_loaded_safely`：frontmatter 含 `!!python/object/apply:os.system ["true"]` → `invalid frontmatter`，不执行。

`tests/skills/test_skills.py`：
- `test_upload_creates_skill_v1`。
- `test_duplicate_name_is_409_and_reusable_after_archive`。
- `test_new_version_advances_current_and_updates_description`。
- `test_identical_content_returns_200_without_new_version`：版本数仍为 1。
- `test_version_name_mismatch_is_422`。
- `test_oversized_upload_is_413`：6 MB 的随机字节 → 413。
- `test_not_a_zip_is_422`：上传 `b"hello"` → 422 `{"detail": "not a valid zip file"}`。
- `test_version_listing_and_detail`：`files` 含路径和大小；带 `scripts/run.sh` 时 `has_scripts` 为 true。
- `test_file_download_headers_and_bytes`：三个响应头如上，内容与上传一致；带子目录的路径（`references/guide.md`）可下载；不存在的路径 404。
- `test_child_routes_are_invisible_from_other_project`。
- `test_concurrent_version_uploads_get_distinct_versions`：两个内容不同的并发上传 → 版本号是 2 和 3，没有 500。
- `test_load_skill_version_and_read_file`：服务层两个函数的正常路径，以及跨 project 抛 `NotFound`。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/skills -v`
Expected: FAIL，模块不存在。

- [ ] **Step 3：实现**，生成迁移 `uv run alembic revision --autogenerate -m "skills"`。

- [ ] **Step 4：运行全部测试和检查**

Run: `cd server && uv run pytest -q && uv run ruff check . && uv run ruff format --check . && uv run mypy src`
Expected: 全部通过。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(skills): skill upload, validation and versioning"
```

---

### Task 6：Agent 与版本

建议模型：opus

**Files:**
- Create: `server/src/box_elephant/agents/{__init__,models,schemas,service,routes}.py`
- Create: `server/migrations/versions/<自动生成>_agents.py`
- Modify: `server/src/box_elephant/app.py`、`server/migrations/env.py`
- Create: `server/tests/agents/{__init__,test_agent_config,test_agents,test_publish_resolution,isolation_agents}.py`
- Modify: `server/tests/isolation.py`（`CHILD_TABLES` 加一项）

**Interfaces:**
- Consumes: `gateway.models.Model`、`gateway.schemas.SamplingParams`、`mcp_servers.models.McpServer`、`skills.models.Skill / SkillVersion`、`errors`、`project_scope`、`scoped`、`SessionDep`。
- Produces（表，均为 `IdMixin, ProjectScoped, Base`）：

  | 类 / 表 | 列 |
  |---|---|
  | `Agent` / `agents` | `name`、`description: str`（默认 `""`，最长 1024）、`current_version: int`、`kind: str`（CHECK 名 `kind`：`hosted`、`external`；默认 `hosted`）、`archived_at`；部分唯一索引 `(project_id, name) WHERE archived_at IS NULL` |
  | `AgentVersion` / `agent_versions` | `agent_id`（FK CASCADE，索引）、`version: int`、`config: dict`（JSONB）、`note: str`（默认 `""`，最长 500）、`created_by: uuid \| None`（FK `users.id`，SET NULL）；`(agent_id, version)` 唯一 |

  `CHILD_TABLES` 加入 `"agent_versions": "agents"`。
- 名字规则：`^[a-z0-9]([a-z0-9-]{0,62}[a-z0-9])?$`（会拼进工具名 `agent__<name>`）。创建后不可改。
- Produces（`schemas.py`，全部 `extra="forbid"`）：
  ```python
  class McpMount(BaseModel):
      server: uuid.UUID
      tools: list[str] | None = None          # None 表示全部；给出时 1..200 个不重复的非空名字
      require_approval: list[str] = []        # fnmatch 模式，最多 50 个，每个 1..200 个字符

  class SkillMount(BaseModel):
      skill: uuid.UUID
      version: int | None = None              # 发布时固定成具体版本

  class SubagentMount(BaseModel):
      agent: uuid.UUID
      version: int | None = None              # 发布时固定成具体版本
      description: str                        # 1..1024，告诉父 agent 何时委派

  class Limits(BaseModel):
      max_steps: int = 50                     # 1..500
      max_tokens_per_run: int = 200_000       # 1_000..10_000_000

  class AgentConfig(BaseModel):
      model: uuid.UUID
      system_prompt: str = ""                 # 最长 100_000
      params: SamplingParams = SamplingParams()
      mcp_servers: list[McpMount] = []        # 最多 20，server 不重复
      skills: list[SkillMount] = []           # 最多 20，skill 不重复
      subagents: list[SubagentMount] = []     # 最多 20，agent 不重复
      ask_user: bool = False
      limits: Limits = Limits()
  ```
- Produces（`service.py`）：
  ```python
  async def resolve_config(db, scope, config: AgentConfig, *, self_agent_id: uuid.UUID | None) -> AgentConfig
  async def load_agent_version(db, scope, agent_id: uuid.UUID, version: int | None) -> AgentVersion  # None 表示当前版本
  async def outdated_refs(db, scope, config: AgentConfig) -> list[OutdatedRef]
  ```
  `resolve_config` 返回所有版本都已固定的配置，存库的就是它。规则（违反抛 `Invalid`，`detail` 如括号内）：
  - `model` 是本 project 未归档的模型（`model not found: <id>`）。
  - 每个 `mcp_servers[].server` 是本 project 未归档的 MCP server（`mcp server not found: <id>`）。**不**用当前工具目录校验 `tools` 里的名字：目录会变，白名单在运行时过滤。
  - 每个 `skills[]`：skill 存在且未归档（`skill not found: <id>`）；`version` 为空则填当前版本，否则该版本必须存在（`skill version not found: <id>@<v>`）。
  - 每个 `subagents[]`：agent 存在、未归档、`kind == "hosted"`（`agent not found: <id>`）；`version` 为空则填当前版本，否则必须存在（`agent version not found: <id>@<v>`）。
  - 自身不能出现在自己的子 agent 树里（沿已固定的版本配置向下展开）：`agent cannot mount itself`。
  - 嵌套深度：被发布的 agent 是第 0 层，它挂载的是第 1 层，再往下是第 2 层；第 2 层的版本配置里不得再有子 agent（`subagent nesting too deep`）。
  - 引用了别的 project 的资源时，报错与引用不存在的 id 完全相同。
- 版本规则：
  - 创建 agent 即发布版本 1。
  - 发布新版本：对 agent 行 `FOR UPDATE`；请求里的 `base_version` 不等于 `current_version` 时抛 `Conflict("stale base_version", current_version=<当前>)`；否则插入 `current_version + 1` 并推进指针。
  - 激活（回滚）：把 `current_version` 指向一个已存在的版本，不产生新行。
  - `created_by` 取 `scope.principal.user_id`（API key 发布时为空）。
- Produces（路由）：

  | 方法与路径 | 请求体 | 成功 | 失败 |
  |---|---|---|---|
  | `GET /agents` | — | 200 `[AgentOut]` | |
  | `POST /agents` | `{name, description?, config, note?}` | 201 `AgentDetail` | 422；同名 409 |
  | `GET /agents/{id}` | — | 200 `AgentDetail` | 404 |
  | `PATCH /agents/{id}` | `{description}` | 200 `AgentOut` | 404；422 |
  | `DELETE /agents/{id}` | — | 204 | 404 |
  | `GET /agents/{id}/versions` | — | 200 `[VersionSummary]`（按版本号降序） | 404 |
  | `POST /agents/{id}/versions` | `{config, note?, base_version}` | 201 `VersionOut` | 404；422；409 |
  | `GET /agents/{id}/versions/{version}` | — | 200 `VersionOut` | 404 |
  | `POST /agents/{id}/versions/{version}/activate` | — | 200 `AgentOut` | 404 |

  - `AgentOut`：`{id, name, description, kind, current_version, created_at}`。
  - `AgentDetail`：`AgentOut` 加 `config`（当前版本的配置）和 `outdated_refs`。
  - `OutdatedRef`：`{kind: "skill" | "agent", id, pinned, current}`，列出当前版本里固定的版本号落后于对方当前版本的引用。
  - `VersionOut`：`{agent_id, version, config, note, created_by, created_at}`；`VersionSummary` 不含 `config`。
  - 已归档的 agent 仍可被旧版本的固定引用读取（`load_agent_version` 不过滤归档），但不能被新发布的配置引用。
- 隔离用例：`agents`（item 为 `GET /agents/{id}`）。另直接测子路由 `/agents/{id}/versions`、`/versions/1`、`/versions/1/activate` 跨 project 为 404。

- [ ] **Step 1：写失败的测试**

`tests/agents/test_agent_config.py`（纯 schema）：
- `test_defaults`：只给 `model` 时其余取默认值（`max_steps == 50`、`max_tokens_per_run == 200_000`、`ask_user` false）。
- `test_unknown_field_is_rejected`：顶层和各嵌套对象各一例。
- `test_bounds`（参数化）：`max_steps` 0 和 501、`max_tokens_per_run` 999、`system_prompt` 100_001 个字符、`temperature` 2.5、21 个 mcp server、`tools: []`、`tools` 含重复、`description` 为空 → 校验失败。
- `test_duplicates_rejected`：同一个 server / skill / agent 出现两次。

`tests/agents/test_agents.py`（用辅助函数建好模型、MCP server、skill）：
- `test_create_publishes_v1`：`current_version == 1`，`config.model` 正确，`outdated_refs == []`。
- `test_name_rules`（参数化）：`"My Agent"`、`"a_b"`、`"-a"`、`""`、65 个字符、`"助手"` → 422；`"support-bot"` → 201。同名 409；归档后可复用。
- `test_publish_new_version`：`base_version: 1` → 201、版本 2、`current_version == 2`；版本列表降序为 `[2, 1]`。
- `test_stale_base_version_is_409`：再用 `base_version: 1` → 409 `{"detail": "stale base_version", "current_version": 2}`。
- `test_concurrent_publish_with_same_base`：两个并发请求 → 状态码排序后是 `[201, 409]`，只多一个版本。
- `test_activate_rolls_back_without_new_version`：激活版本 1 后 `current_version == 1`，版本数不变；激活不存在的版本 404。
- `test_created_by`：cookie 发布时是该用户 id；API key 发布时为 null。
- `test_patch_description_only`：PATCH `name` → 422。
- `test_delete_archives`：列表不含它，`GET` 404。
- `test_child_routes_are_invisible_from_other_project`。

`tests/agents/test_publish_resolution.py`：
- `test_skill_and_subagent_versions_are_pinned_at_publish`：不给 `version` → 存下的配置里是对方当时的当前版本。
- `test_explicit_versions_are_kept_and_validated`：指定存在的旧版本 → 保留；指定不存在的版本 → 422 `skill version not found: <id>@9` / `agent version not found: <id>@9`。
- `test_missing_references`（参数化）：随机 UUID 的 model、mcp server、skill、subagent → 422，`detail` 分别以 `model not found:`、`mcp server not found:`、`skill not found:`、`agent not found:` 开头。
- `test_references_in_other_project_look_identical_to_missing`：用 project B 的资源 id → 与随机 UUID 的响应体相同（除 id 外）。
- `test_archived_references_are_rejected`：归档后的模型、MCP server、skill、agent 不能被新配置引用。
- `test_tool_names_are_not_validated_against_catalog`：`tools: ["does-not-exist"]` → 201。
- `test_outdated_refs_after_dependency_moves`：skill 发布新版本后，`GET /agents/{id}` 的 `outdated_refs == [{"kind": "skill", "id": …, "pinned": 1, "current": 2}]`；子 agent 同理。
- `test_agent_cannot_mount_itself`：A 的新版本直接挂载 A → 422；A 挂载 B、B 的某版本挂载了 A 的旧版本 → 同样 422 `agent cannot mount itself`。
- `test_nesting_depth`：A → B → C 可以发布；C 的被固定版本若还有子 agent D → 发布 A 时 422 `subagent nesting too deep`。
- `test_pinned_version_survives_dependency_archive`：A 固定了 B@1，之后归档 B；`load_agent_version(A)` 和 `load_agent_version(B, 1)` 仍可读。
- `test_load_agent_version`：`version=None` 取当前；指定版本；跨 project 抛 `NotFound("agent not found")`；不存在的版本抛 `NotFound("agent version not found")`。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/agents -v`
Expected: FAIL，模块不存在。

- [ ] **Step 3：实现**，生成迁移 `uv run alembic revision --autogenerate -m "agents"`。

- [ ] **Step 4：运行全部测试和检查**

Run: `cd server && uv run pytest -q && uv run ruff check . && uv run ruff format --check . && uv run mypy src`
Expected: 全部通过。

- [ ] **Step 5：手工冒烟**

起开发环境（`deploy/compose.dev.yaml`）和服务，用 curl 依次：初始化 → 建一个 `openai_compatible` 厂商（base_url 随便指向一个不通的本地端口）→ 建模型 → `POST /models/{id}/test`（预期 `ok: false`，有错误信息，不是 500）→ 建一个引用该模型的 agent → 发布第二个版本 → 激活回版本 1。结束后 `down -v`。

- [ ] **Step 6：Commit**

```bash
git add -A
git commit -m "feat(agents): agent registry with immutable pinned versions"
```

---

## 给 M3 的接口（本计划交付，M3 消费）

| 用途 | 入口 |
|---|---|
| 取模型对象（含回退） | `gateway.service.get_chat_model(db, scope, model_id, params)` |
| 取 agent 版本配置 | `agents.service.load_agent_version(db, scope, agent_id, version)` → `AgentConfig.model_validate(version.config)` |
| 取 skill 正文和文件 | `skills.service.load_skill_version`、`read_skill_file` |
| 取 MCP 请求头和工具目录 | `mcp_servers.service.resolve_headers(server, context)`、`McpServer.tool_catalog`、`McpServer.catalog_hash` |
| 访问租户地址 | `outbound.guarded_client()` |

## 本计划相对设计文档的取舍（需产品负责人知悉）

1. 厂商类型本里程碑只有 `openai`、`anthropic`、`openai_compatible` 三种。设计文档写的是“LangChain 支持的都支持”，但每加一种都要引入对应的依赖包并确认其 HTTP 客户端可注入；加一种是一处改动，按需再加。
2. 只有 `openai_compatible` 允许自定义 `base_url`，因为只有它保证走 SSRF 防护。
3. 注册中心的资源删除是归档，不做物理删除，也不扫描 JSONB 里的引用。旧 agent 版本引用了已归档资源时，运行时报错（M3 处理）。
4. skill 文件单独一张表存放，而不是设计文档里写的 `skill_versions.files` 一列。
5. `forward` 类型的 MCP server 在注册和刷新时需要调用方临时提供一次 context 才能拉到工具目录，该 context 不落库。
6. MCP server 名和 agent 名创建后不可改，且不允许下划线，因为它们会拼进工具名。
7. `BE_SECRET_KEY` 至少 32 个字符，否则拒绝启动。
8. `mcp` 依赖固定为 `<2`：mcp 2.x 改用 httpx2，而出站防护目前只支持 httpx；升级前需要先把防护移植到 httpx2。
9. 传递依赖许可：orjson（部分代码为 MPL-2.0）、certifi（MPL-2.0）、regex（CNRI-Python）不在 MIT/Apache/BSD 范围内。三者都是未经修改的传递依赖，判定可接受。
10. agent 回滚后再发布时，新版本号取 max(version)+1。设计文档写的是 current_version+1，回滚后这样会与已有版本号冲突。
11. 全局请求体上限 2 MiB（skill 上传另有上限），从 M6 提前到本里程碑。
