# Box Elephant M1：骨架、Tenancy、鉴权 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 建立 Box Elephant 仓库骨架，并交付可用的多租户身份层：首次初始化、登录、org / project / 成员管理、API key，以及后续所有模块都要经过的 project 作用域机制。

**Architecture:** 单个 Python 包 `box_elephant`，FastAPI 应用。PostgreSQL 存全部持久数据，Redis 只存临时数据（本里程碑只用于登录限速）。所有 project 级资源通过唯一的 `project_scope` 依赖取得作用域，通过 `scoped()` 取数；两个结构性测试保证新表、新路由不会漏掉作用域。

**Tech Stack:** Python 3.13、uv、FastAPI、SQLAlchemy 2（async）+ asyncpg、Alembic、pydantic-settings、redis-py（asyncio）、argon2-cffi；测试用 pytest、pytest-asyncio、httpx、testcontainers；检查用 ruff、mypy。

**Spec:** `docs/superpowers/specs/2026-12-07-box-elephant-design.md`（本计划实现其中 5.1、5.3、5.4 的鉴权部分和 6.1 的 tenancy 表）。

## Global Constraints

- 依赖只能是 MIT / Apache-2.0 / BSD 类许可。不得引入 `langgraph-api` 或任何需要 license key 的组件。
- 仓库许可证 Apache-2.0。
- 仓库内不得出现任何原内部系统的名称、域名、业务概念。
- Python 3.13；PostgreSQL 16+；Redis 7+。
- 代码里不得按具体的 org 名、project 名、用户名做分支。
- 所有 project 级资源表必须有 `project_id` 列；跨 project 访问一律返回 404（不是 403）。
- API key 和会话令牌只存 SHA-256 哈希，明文只在创建响应里出现一次。
- 密码用 argon2id 哈希。
- Redis 只放临时数据；Redis 不可用不得导致持久数据错误。
- 包管理用 `uv`；工具一律 `uv run` 执行。
- `ruff check`、`ruff format --check`、`mypy src` 零错误才算任务完成。不用 `# type: ignore` 压错误。
- 环境变量统一前缀 `BE_`。
- 依赖不手写版本号：用 `uv add <包名>` 取当前最新版，提交 `uv.lock`。

### 模型分配

每个任务标了建议的实现模型。审查一律用 opus。

## Review Focus

以下输入设计文档没有明说，但真实使用时一定会遇到。每条的测试已加到对应任务里。

1. **邮箱大小写和首尾空格**：`" Ada@Example.com "` 与 `ada@example.com` 必须是同一个账号（Task 2、3）。
2. **并发初始化**：两个 `POST /setup` 同时到达，只能有一个成功，另一个得到 409（Task 3）。
3. **失效凭据**：过期的会话 cookie、已删除的 API key、格式不对的 `Authorization` 头，都返回 401，不能是 500（Task 4）。
4. **`X-Project-Id` 异常值**：不是 UUID、不存在、属于别的 org，全部返回 404，响应体彼此相同，不泄露 project 是否存在（Task 4）。
5. **移除最后一个 owner**：org 至少保留一个 owner，移除或自我移除最后一个 owner 返回 409（Task 5）。

---

## File Structure

```
box-elephant/
├── LICENSE                         Apache-2.0 全文
├── README.md                       一段话介绍 + 开发环境启动命令
├── .gitignore
├── .github/workflows/ci.yml        ruff、mypy、pytest
├── deploy/compose.dev.yaml         本地开发用的 Postgres 和 Redis
└── server/
    ├── pyproject.toml
    ├── alembic.ini
    ├── migrations/
    │   ├── env.py                  async 引擎，target_metadata = Base.metadata
    │   └── versions/               迁移文件
    ├── src/box_elephant/
    │   ├── settings.py             Settings、get_settings
    │   ├── db.py                   Base、IdMixin、ProjectScoped、引擎、get_session
    │   ├── redis.py                get_redis
    │   ├── app.py                  create_app、/healthz
    │   ├── cli.py                  box-elephant serve / migrate
    │   └── tenancy/
    │       ├── models.py           Org、Project、User、Membership、Session、Invite、ApiKey
    │       ├── security.py         密码哈希、令牌生成与哈希、邮箱归一化
    │       ├── scope.py            Principal、Scope、OrgAccess、鉴权依赖、scoped()
    │       ├── service.py          初始化、登录、注册、邀请、成员、project 的业务逻辑
    │       ├── schemas.py          请求和响应的 pydantic 模型
    │       └── routes.py           所有 tenancy 路由
    └── tests/
        ├── conftest.py             容器、应用、客户端 fixture、每个测试后清表
        ├── factories.py            直接经 service 造数据的辅助函数
        ├── isolation.py            IsolationCase 注册表
        ├── test_health.py
        ├── test_migrations.py
        ├── test_isolation_structure.py
        ├── test_isolation_behavior.py
        └── tenancy/
            ├── test_security.py
            ├── test_setup_login.py
            ├── test_scope.py
            ├── test_api_keys.py
            └── test_orgs_projects.py
```

---

### Task 1：仓库骨架、应用启动、测试基座

建议模型：sonnet

**Files:**
- Create: `LICENSE`、`README.md`、`.gitignore`、`.github/workflows/ci.yml`、`deploy/compose.dev.yaml`
- Create: `server/pyproject.toml`、`server/alembic.ini`、`server/migrations/env.py`
- Create: `server/src/box_elephant/{__init__,settings,db,redis,app,cli}.py`
- Test: `server/tests/__init__.py`、`server/tests/tenancy/__init__.py`（测试之间用 `tests.factories` 这样的绝对导入，所以 `tests` 是包）、`server/tests/conftest.py`、`server/tests/test_health.py`

**Interfaces:**
- Produces:
  - `box_elephant.settings.Settings`（pydantic-settings，`env_prefix="BE_"`），字段：`database_url: str`、`redis_url: str`、`secret_key: str`、`base_url: str = "http://localhost:8000"`、`allow_signup: bool = False`、`allow_private_network: bool = True`、`session_ttl_hours: int = 168`。`get_settings() -> Settings`，用 `functools.lru_cache`。
  - `box_elephant.db.Base`（`DeclarativeBase`）。
  - `box_elephant.db.IdMixin`：`id: Mapped[uuid.UUID]`（主键，`default=uuid.uuid4`），`created_at: Mapped[datetime]`（`server_default=func.now()`，带时区）。
  - `box_elephant.db.ProjectScoped`：`project_id: Mapped[uuid.UUID]`，外键 `projects.id`，`ondelete="CASCADE"`，`index=True`。
  - `box_elephant.db.get_session() -> AsyncIterator[AsyncSession]`：FastAPI 依赖；请求正常结束时提交，异常时回滚。
  - `box_elephant.redis.get_redis() -> redis.asyncio.Redis`：FastAPI 依赖。
  - `box_elephant.app.create_app() -> FastAPI`。
  - CLI：`box-elephant migrate`（执行 `alembic upgrade head`）；`box-elephant serve --host --port`（先 migrate 再启动 uvicorn）。migrate 全程持有 `pg_advisory_lock(727001)`，多副本同时启动时只有一个在跑迁移。
  - 测试 fixture（`conftest.py`）：
    - `app`：已对测试容器跑完迁移的 `FastAPI` 实例。
    - `client`：`httpx.AsyncClient`，`ASGITransport(app)`，`base_url="http://test"`。
    - `db`：`AsyncSession`，供测试直接读写。
    - 每个测试结束后 `TRUNCATE` 所有表并 `FLUSHDB`。

- [ ] **Step 1：初始化仓库和项目**

在仓库根目录 `git init`。`server/` 下 `uv init --package --name box-elephant --python 3.13`，然后：

```bash
uv add fastapi "uvicorn[standard]" "sqlalchemy[asyncio]" asyncpg alembic pydantic-settings redis argon2-cffi
uv add --dev pytest pytest-asyncio httpx "testcontainers[postgres,redis]" ruff mypy
```

`pyproject.toml` 里配置：`[project.scripts] box-elephant = "box_elephant.cli:main"`；pytest `asyncio_mode = "auto"`；mypy `strict = true`；ruff `line-length = 100`。

`LICENSE` 放 Apache-2.0 全文。`.gitignore` 覆盖 `.venv/`、`__pycache__/`、`.env`、`node_modules/`、`dist/`。

`deploy/compose.dev.yaml`：`postgres:16`（端口 5432，库名、用户、密码都是 `box_elephant`）和 `redis:7`（端口 6379，启动参数 `--maxmemory 256mb --maxmemory-policy noeviction`）。

- [ ] **Step 2：写失败的测试**

`server/tests/test_health.py`：

```python
async def test_healthz_reports_dependencies(client):
    resp = await client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "postgres": "ok", "redis": "ok"}


async def test_unknown_path_is_404(client):
    resp = await client.get("/api/v1/does-not-exist")
    assert resp.status_code == 404
```

`conftest.py` 用 session 级 fixture 启动 `PostgresContainer("postgres:16")` 和 `RedisContainer("redis:7")`，把连接串写入 `BE_DATABASE_URL`（`postgresql+asyncpg://` 形式）、`BE_REDIS_URL`、`BE_SECRET_KEY="test-secret"`，清掉 `get_settings` 缓存，对容器执行 `alembic upgrade head`，再构造 `app`。

- [ ] **Step 3：运行，确认失败**

Run: `cd server && uv run pytest tests/test_health.py -v`
Expected: FAIL，`ModuleNotFoundError` 或 `box_elephant.app` 不存在。

- [ ] **Step 4：实现 `settings.py`、`db.py`、`redis.py`、`app.py`、`cli.py`、`migrations/env.py`**

`/healthz` 对 Postgres 执行 `SELECT 1`、对 Redis 执行 `PING`；任一失败时对应字段为 `"error"`，整体 `status` 为 `"degraded"`，HTTP 状态码 503。

`migrations/env.py` 用 async 引擎，从 `get_settings().database_url` 取连接串，`target_metadata = Base.metadata`。此时还没有任何表，不生成迁移文件。

- [ ] **Step 5：运行，确认通过**

Run: `cd server && uv run pytest tests/test_health.py -v && uv run ruff check . && uv run ruff format --check . && uv run mypy src`
Expected: 2 passed，其余三条命令无输出错误。

- [ ] **Step 6：CI 和 README**

`.github/workflows/ci.yml`：在 `ubuntu-latest` 上，`working-directory: server`，依次执行 `uv sync`、`uv run ruff check .`、`uv run ruff format --check .`、`uv run mypy src`、`uv run pytest`。

`README.md`：产品一句话介绍（开源的 agent 平台：注册、运行、观测、评测、改进）、开发环境启动（`docker compose -f deploy/compose.dev.yaml up -d`、`uv run box-elephant serve`）、运行测试的命令。

- [ ] **Step 7：Commit**

```bash
git add -A
git commit -m "chore: project skeleton, app startup, test harness"
```

---

### Task 2：Tenancy 数据模型与安全原语

建议模型：sonnet

**Files:**
- Create: `server/src/box_elephant/tenancy/{__init__,models,security}.py`
- Create: `server/migrations/versions/<自动生成>_tenancy.py`
- Modify: `server/migrations/env.py`（导入 `box_elephant.tenancy.models` 以注册表）
- Test: `server/tests/tenancy/test_security.py`、`server/tests/test_migrations.py`

**Interfaces:**
- Consumes: `Base`、`IdMixin`、`ProjectScoped`（Task 1）。
- Produces（`tenancy/models.py`，全部继承 `IdMixin, Base`）：

  | 类 | 表 | 列（除 `id`、`created_at` 外） |
  |---|---|---|
  | `Org` | `orgs` | `name: str` |
  | `Project` | `projects` | `org_id`（FK `orgs.id` CASCADE，索引）、`name: str`；`(org_id, name)` 唯一 |
  | `User` | `users` | `email: str`（唯一）、`password_hash: str` |
  | `Membership` | `memberships` | `org_id`（FK CASCADE）、`user_id`（FK CASCADE）、`role: str`；`(org_id, user_id)` 唯一；CHECK `role IN ('owner','member')` |
  | `Session` | `sessions` | `user_id`（FK CASCADE）、`token_hash: str`（唯一）、`expires_at: datetime` |
  | `Invite` | `invites` | `org_id`（FK CASCADE）、`email: str`、`role: str`、`token_hash: str`（唯一）、`expires_at: datetime`、`accepted_at: datetime \| None` |
  | `ApiKey` | `api_keys` | 另继承 `ProjectScoped`；`name: str`、`prefix: str`、`key_hash: str`（唯一）、`last_used_at: datetime \| None` |

- Produces（`tenancy/security.py`）：
  - `normalize_email(email: str) -> str`：去首尾空白并转小写。
  - `hash_password(password: str) -> str`、`verify_password(password: str, password_hash: str) -> bool`：argon2id，`verify_password` 对不匹配和格式损坏的哈希都返回 `False`，不抛异常。
  - `hash_token(token: str) -> str`：SHA-256 十六进制。
  - `new_token(prefix: str) -> tuple[str, str]`：返回 `(明文, 哈希)`；明文是 `prefix` 加 `secrets.token_urlsafe(32)`。
  - 常量：`SESSION_PREFIX = "bes_"`、`API_KEY_PREFIX = "be_"`、`INVITE_PREFIX = "bei_"`、`PASSWORD_MIN = 8`、`PASSWORD_MAX = 256`。

- [ ] **Step 1：写失败的测试**

`tests/tenancy/test_security.py`：

```python
from box_elephant.tenancy import security as s


def test_normalize_email_strips_and_lowercases():
    assert s.normalize_email("  Ada@Example.COM ") == "ada@example.com"


def test_password_roundtrip():
    h = s.hash_password("correct horse")
    assert h.startswith("$argon2id$")
    assert s.verify_password("correct horse", h) is True
    assert s.verify_password("wrong", h) is False


def test_verify_password_with_garbage_hash_is_false():
    assert s.verify_password("x", "not-a-hash") is False


def test_new_token_returns_plaintext_and_matching_hash():
    plain, hashed = s.new_token(s.API_KEY_PREFIX)
    assert plain.startswith("be_")
    assert len(plain) >= 40
    assert hashed == s.hash_token(plain)
    assert len(hashed) == 64


def test_tokens_are_unique():
    assert s.new_token("be_")[0] != s.new_token("be_")[0]
```

`tests/test_migrations.py`：

```python
import subprocess


def test_models_and_migrations_are_in_sync(app):
    # alembic check 在模型与迁移不一致时以非零退出
    result = subprocess.run(
        ["uv", "run", "alembic", "check"], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stdout + result.stderr


async def test_expected_tables_exist(db):
    from sqlalchemy import text

    rows = await db.execute(
        text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
    )
    assert {r[0] for r in rows} >= {
        "orgs", "projects", "users", "memberships", "sessions", "invites", "api_keys",
    }
```

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/tenancy/test_security.py tests/test_migrations.py -v`
Expected: FAIL，`box_elephant.tenancy` 不存在。

- [ ] **Step 3：实现 `models.py` 和 `security.py`，生成迁移**

```bash
uv run alembic revision --autogenerate -m "tenancy"
```

检查生成的迁移包含上表所有唯一约束、CHECK 约束、外键的 `ondelete`。

- [ ] **Step 4：运行，确认通过**

Run: `cd server && uv run pytest tests/tenancy/test_security.py tests/test_migrations.py -v && uv run mypy src`
Expected: 7 passed，mypy 无错误。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(tenancy): data model and security primitives"
```

---

### Task 3：首次初始化、登录、登出、当前用户

建议模型：sonnet

**Files:**
- Create: `server/src/box_elephant/tenancy/{service,schemas,routes}.py`
- Create: `server/src/box_elephant/tenancy/scope.py`（本任务只写 `current_user`）
- Modify: `server/src/box_elephant/app.py`（挂载 tenancy 路由，前缀 `/api/v1`）
- Create: `server/tests/factories.py`
- Test: `server/tests/tenancy/test_setup_login.py`

**Interfaces:**
- Consumes: Task 2 的模型和 `security`；`get_session`、`get_redis`、`get_settings`。
- Produces（路由）：

  | 方法与路径 | 请求体 | 成功响应 | 失败 |
  |---|---|---|---|
  | `GET /api/v1/setup` | — | 200 `{"needs_setup": bool}` | |
  | `POST /api/v1/setup` | `{email, password}` | 201 `{"user_id", "org_id", "project_id"}`，并设置会话 cookie | 已有用户 409；密码长度不合规 422 |
  | `POST /api/v1/auth/login` | `{email, password}` | 200 `{"user_id"}`，设置 cookie | 凭据错误 401 `{"detail": "invalid credentials"}`；超过限速 429 |
  | `POST /api/v1/auth/logout` | — | 204，删除会话行并清除 cookie | 未登录 401 |
  | `GET /api/v1/auth/me` | — | 200 `{"user": {"id","email"}, "orgs": [{"id","name","role","projects":[{"id","name"}]}]}` | 未登录 401 |

- Produces（会话 cookie）：名字 `be_session`，值是 `new_token(SESSION_PREFIX)` 的明文，`HttpOnly`，`SameSite=Lax`，`Path=/`，`Max-Age = session_ttl_hours * 3600`；`settings.base_url` 以 `https://` 开头时加 `Secure`。
- Produces（`service.py`）：
  - `async def run_setup(db, email: str, password: str) -> tuple[User, Org, Project]`：在事务内先 `SELECT pg_advisory_xact_lock(727002)`，再检查 `users` 是否为空；不为空抛 `SetupAlreadyDone`。创建名为 `"Default"` 的 org 和 project，用户为 `owner`。
  - `async def create_session(db, user: User, ttl_hours: int) -> str`：返回明文令牌。
  - `async def authenticate(db, email: str, password: str) -> User | None`。
  - `async def create_org_with_owner(db, user: User, org_name: str) -> tuple[Org, Project]`：建 org、名为 `"Default"` 的 project 和 owner 成员关系（Task 5 的注册也用它）。
- Produces（`scope.py`）：`async def current_user(request, db) -> User`：读 `be_session` cookie，按 `hash_token` 查 `sessions` 且 `expires_at > now()`；找不到抛 `HTTPException(401)`。
- Produces（`schemas.py`）：`Credentials(email: str, password: str)`，`password` 长度限制 `PASSWORD_MIN..PASSWORD_MAX`，`email` 经 `normalize_email` 归一化且必须含 `@`。
- Produces（`tests/factories.py`）：
  - `async def make_user(db, email="user@example.com", password="password123") -> User`
  - `async def make_org(db, owner: User, name="Org") -> tuple[Org, Project]`
  - `async def login(client, email, password="password123") -> None`（调登录接口，cookie 留在 client 上）
- 登录限速：Redis 键 `login_fail:{归一化邮箱}:{客户端 IP}`。校验密码前先在一个 MULTI/EXEC 里执行 `SET key 0 EX 900 NX` 和 `INCR` 原子地占用一次尝试，计数 > 10 返回 429；成功时 `DEL`。接受邀请（已有账号的分支）共用同一个计数。（执行中修订：原先的“先读、失败后再加一”在并发下可被绕过。）Redis 报错时放行并记一条 warning 日志（不因为 Redis 故障锁死登录）。
- 用户不存在时也执行一次 `verify_password`（对一个固定的假哈希），避免通过响应时间判断邮箱是否存在。

- [ ] **Step 1：写失败的测试**

`tests/tenancy/test_setup_login.py`，测试名和断言如下：

```python
import asyncio

CREDS = {"email": "ada@example.com", "password": "password123"}


async def test_fresh_instance_needs_setup(client):
    assert (await client.get("/api/v1/setup")).json() == {"needs_setup": True}


async def test_setup_creates_owner_default_org_and_project(client):
    resp = await client.post("/api/v1/setup", json=CREDS)
    assert resp.status_code == 201
    assert "be_session" in resp.cookies
    me = (await client.get("/api/v1/auth/me")).json()
    assert me["user"]["email"] == "ada@example.com"
    assert len(me["orgs"]) == 1
    assert me["orgs"][0]["name"] == "Default"
    assert me["orgs"][0]["role"] == "owner"
    assert [p["name"] for p in me["orgs"][0]["projects"]] == ["Default"]
    assert (await client.get("/api/v1/setup")).json() == {"needs_setup": False}


async def test_setup_twice_is_409(client):
    await client.post("/api/v1/setup", json=CREDS)
    resp = await client.post(
        "/api/v1/setup", json={"email": "b@example.com", "password": "password123"}
    )
    assert resp.status_code == 409


async def test_concurrent_setup_only_one_wins(app):
    from httpx import ASGITransport, AsyncClient

    async def attempt(i: int) -> int:
        async with AsyncClient(transport=ASGITransport(app), base_url="http://test") as c:
            r = await c.post(
                "/api/v1/setup",
                json={"email": f"u{i}@example.com", "password": "password123"},
            )
            return r.status_code

    codes = sorted(await asyncio.gather(*(attempt(i) for i in range(5))))
    assert codes == [201, 409, 409, 409, 409]


async def test_setup_rejects_short_and_overlong_password(client):
    for pw in ("short", "x" * 257):
        resp = await client.post(
            "/api/v1/setup", json={"email": "a@example.com", "password": pw}
        )
        assert resp.status_code == 422


async def test_login_is_case_and_whitespace_insensitive_on_email(client):
    await client.post("/api/v1/setup", json=CREDS)
    client.cookies.clear()
    resp = await client.post(
        "/api/v1/auth/login",
        json={"email": "  Ada@Example.COM ", "password": "password123"},
    )
    assert resp.status_code == 200


async def test_wrong_password_and_unknown_email_give_identical_401(client):
    await client.post("/api/v1/setup", json=CREDS)
    client.cookies.clear()
    wrong = await client.post(
        "/api/v1/auth/login", json={"email": "ada@example.com", "password": "nopenope"}
    )
    unknown = await client.post(
        "/api/v1/auth/login", json={"email": "ghost@example.com", "password": "nopenope"}
    )
    assert wrong.status_code == unknown.status_code == 401
    assert wrong.json() == unknown.json() == {"detail": "invalid credentials"}


async def test_login_throttled_after_10_failures(client):
    await client.post("/api/v1/setup", json=CREDS)
    client.cookies.clear()
    bad = {"email": "ada@example.com", "password": "nopenope"}
    for _ in range(10):
        assert (await client.post("/api/v1/auth/login", json=bad)).status_code == 401
    assert (await client.post("/api/v1/auth/login", json=bad)).status_code == 429
    # 限速期间正确密码也被拒
    assert (await client.post("/api/v1/auth/login", json=CREDS)).status_code == 429


async def test_logout_invalidates_session(client):
    await client.post("/api/v1/setup", json=CREDS)
    token = client.cookies["be_session"]
    assert (await client.post("/api/v1/auth/logout")).status_code == 204
    client.cookies.set("be_session", token)
    assert (await client.get("/api/v1/auth/me")).status_code == 401


async def test_me_without_cookie_is_401(client):
    assert (await client.get("/api/v1/auth/me")).status_code == 401


async def test_session_token_is_stored_hashed(client, db):
    from sqlalchemy import select
    from box_elephant.tenancy.models import Session

    await client.post("/api/v1/setup", json=CREDS)
    token = client.cookies["be_session"]
    stored = (await db.execute(select(Session.token_hash))).scalar_one()
    assert stored != token and len(stored) == 64
```

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/tenancy/test_setup_login.py -v`
Expected: FAIL，路由返回 404。

- [ ] **Step 3：实现 `schemas.py`、`service.py`、`scope.current_user`、`routes.py`，在 `app.py` 挂载路由；写 `tests/factories.py`**

- [ ] **Step 4：运行，确认通过**

Run: `cd server && uv run pytest tests/tenancy/test_setup_login.py -v && uv run ruff check . && uv run mypy src`
Expected: 11 passed，无 lint 和类型错误。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(tenancy): first-run setup, login, logout, session cookie"
```

---

### Task 4：Project 作用域、API key、隔离防线

建议模型：opus。这是全平台的安全核心，后续每个模块都依赖这里的接口。

**Files:**
- Modify: `server/src/box_elephant/tenancy/scope.py`（补全）
- Modify: `server/src/box_elephant/tenancy/{service,schemas,routes}.py`（API key 路由）
- Modify: `server/tests/factories.py`
- Create: `server/tests/isolation.py`
- Test: `server/tests/tenancy/test_scope.py`、`server/tests/tenancy/test_api_keys.py`、`server/tests/test_isolation_structure.py`、`server/tests/test_isolation_behavior.py`

**Interfaces:**
- Consumes: `current_user`（Task 3）、模型（Task 2）。
- Produces（`scope.py`）：

  ```python
  Role = Literal["owner", "member"]

  @dataclass(frozen=True)
  class Principal:
      user_id: uuid.UUID | None      # cookie 会话
      api_key_id: uuid.UUID | None   # API key；两者恰有一个非空

  @dataclass(frozen=True)
  class Scope:
      project_id: uuid.UUID
      org_id: uuid.UUID
      role: Role
      principal: Principal

  @dataclass(frozen=True)
  class OrgAccess:
      org_id: uuid.UUID
      role: Role
      user_id: uuid.UUID

  async def project_scope(request, db) -> Scope
  async def require_owner(scope: Scope = Depends(project_scope)) -> Scope
  async def org_member(org_id: uuid.UUID, user = Depends(current_user), db = ...) -> OrgAccess
  async def org_owner(access: OrgAccess = Depends(org_member)) -> OrgAccess
  def scoped(model: type[T], scope: Scope) -> Select[tuple[T]]

  AUTH_DEPENDENCIES: frozenset[Callable[..., Any]]  # {current_user, project_scope, require_owner, org_member, org_owner}
  ```

- `project_scope` 的解析规则：
  1. 有 `Authorization` 头时走 API key：必须是 `Bearer be_...` 形式，按 `hash_token` 查 `api_keys`。格式不对或查不到返回 401。得到的 `Scope.role` 固定为 `"member"`。此时忽略 `X-Project-Id` 和 cookie。
  2. 否则走 cookie：`current_user` 失败返回 401。读 `X-Project-Id` 头；缺失返回 400 `{"detail": "X-Project-Id header required"}`。
  3. 头的值不是 UUID、project 不存在、或用户不是该 project 所属 org 的成员：一律 404 `{"detail": "project not found"}`，三种情况响应体完全相同。
- `require_owner`：`scope.role != "owner"` 时 403。
- `org_member`：用户不是该 org 成员时 404 `{"detail": "org not found"}`（org 不存在时相同）。`org_owner`：不是 owner 时 403。
- `scoped(model, scope)` 返回 `select(model).where(model.project_id == scope.project_id)`。`model` 必须是 `ProjectScoped` 的子类，否则抛 `TypeError`。
- API key 的 `last_used_at`：鉴权成功后用一条条件 `UPDATE` 更新，条件是 `last_used_at IS NULL OR last_used_at < now() - interval '1 minute'`。
- Produces（路由，全部依赖 `require_owner`，且 `scope.principal.user_id` 为空时 403，即 API key 不能管理 API key）：

  | 方法与路径 | 请求体 | 成功响应 |
  |---|---|---|
  | `GET /api/v1/api-keys` | — | 200 `[{"id","name","prefix","last_used_at","created_at"}]` |
  | `POST /api/v1/api-keys` | `{"name": str}`（1 到 100 字符） | 201 `{"id","name","prefix","key"}`；`key` 是明文，仅此一次 |
  | `DELETE /api/v1/api-keys/{id}` | — | 204；不在本 project 内 404 |

  `prefix` 是明文的前 8 个字符，用于在列表里辨认。

- Produces（`tests/factories.py` 追加）：
  - `async def project_client(app, db, *, role: Role = "owner", email: str | None = None, org: Org | None = None) -> tuple[AsyncClient, Project]`：造用户（邮箱不传时随机生成）并登录。未传 `org` 时新建 org 和 project，用户按 `role` 加入；传了 `org` 时用户按 `role` 加入该 org，返回的是该 org 里最早创建的 project。client 上设置默认头 `X-Project-Id` 为返回的 project。
  - `async def api_key_client(app, owner_client: AsyncClient) -> AsyncClient`：经接口创建 key，返回只带 `Authorization` 头、不带 cookie 的 client。
- Produces（`tests/isolation.py`）：

  ```python
  @dataclass(frozen=True)
  class IsolationCase:
      name: str
      create: Callable[[AsyncClient], Awaitable[str]]   # 用 project A 的 client 创建资源，返回资源 id
      item: Callable[[str], tuple[str, str]]            # 给定 id，返回 (HTTP 方法, URL)
      list_url: str                                     # 列表接口，返回带 "id" 字段的对象数组

  ISOLATION_CASES: list[IsolationCase] = []

  def register(case: IsolationCase) -> None
  ```

  后续每个里程碑新增 project 级资源时，在各自的测试模块里 `register` 一条。本任务为 API key 注册第一条（`item` 为 `("DELETE", f"/api/v1/api-keys/{id}")`）。

- [ ] **Step 1：写失败的测试**

`tests/tenancy/test_scope.py`：

```python
import uuid
import pytest
from tests.factories import project_client

URL = "/api/v1/api-keys"


async def test_cookie_without_project_header_is_400(app, db):
    c, _ = await project_client(app, db)
    del c.headers["X-Project-Id"]
    resp = await c.get(URL)
    assert resp.status_code == 400
    assert resp.json() == {"detail": "X-Project-Id header required"}


@pytest.mark.parametrize("kind", ["garbage", "nonexistent", "other_org"])
async def test_bad_project_header_is_uniform_404(app, db, kind):
    c, _ = await project_client(app, db)
    _, other_project = await project_client(app, db)
    value = {
        "garbage": "not-a-uuid",
        "nonexistent": str(uuid.uuid4()),
        "other_org": str(other_project.id),
    }[kind]
    resp = await c.get(URL, headers={"X-Project-Id": value})
    assert resp.status_code == 404
    assert resp.json() == {"detail": "project not found"}


async def test_no_credentials_is_401(client):
    assert (await client.get(URL)).status_code == 401


@pytest.mark.parametrize(
    "header", ["Bearer", "Bearer be_doesnotexist", "Basic abc", "be_nobearer", "Bearer  "]
)
async def test_malformed_or_unknown_api_key_is_401(client, header):
    resp = await client.get(URL, headers={"Authorization": header})
    assert resp.status_code == 401


async def test_expired_session_is_401(app, db):
    from sqlalchemy import update, func
    from box_elephant.tenancy.models import Session

    c, _ = await project_client(app, db)
    await db.execute(update(Session).values(expires_at=func.now() - func.make_interval(0, 0, 0, 0, 1)))
    await db.commit()
    assert (await c.get(URL)).status_code == 401


async def test_member_role_cannot_use_owner_route(app, db):
    owner, project = await project_client(app, db)
    from box_elephant.tenancy.models import Org
    org = await db.get(Org, project.org_id)
    member, _ = await project_client(app, db, role="member", org=org)
    member.headers["X-Project-Id"] = str(project.id)
    assert (await member.get(URL)).status_code == 403


def test_scoped_rejects_unscoped_model():
    from box_elephant.tenancy.models import User
    from box_elephant.tenancy.scope import Principal, Scope, scoped

    scope = Scope(uuid.uuid4(), uuid.uuid4(), "owner", Principal(uuid.uuid4(), None))
    with pytest.raises(TypeError):
        scoped(User, scope)
```

`tests/tenancy/test_api_keys.py`：

```python
from tests.factories import api_key_client, project_client

URL = "/api/v1/api-keys"


async def test_create_returns_plaintext_once_and_stores_hash(app, db):
    from sqlalchemy import select
    from box_elephant.tenancy.models import ApiKey

    c, _ = await project_client(app, db)
    created = (await c.post(URL, json={"name": "ci"})).json()
    assert created["key"].startswith("be_")
    assert created["prefix"] == created["key"][:8]
    row = (await db.execute(select(ApiKey))).scalar_one()
    assert row.key_hash != created["key"] and len(row.key_hash) == 64
    listed = (await c.get(URL)).json()
    assert len(listed) == 1 and "key" not in listed[0]


async def test_api_key_authenticates_and_updates_last_used(app, db):
    owner, _ = await project_client(app, db)
    await owner.post(URL, json={"name": "seed"})
    key_client = await api_key_client(app, owner)
    # API key 是 member 角色，管理 key 的路由要求 owner：鉴权通过但被拒
    assert (await key_client.get(URL)).status_code == 403
    listed = (await owner.get(URL)).json()
    assert any(k["last_used_at"] is not None for k in listed)


async def test_deleted_api_key_is_401(app, db):
    owner, _ = await project_client(app, db)
    key_client = await api_key_client(app, owner)
    key_id = [k for k in (await owner.get(URL)).json()][0]["id"]
    assert (await owner.delete(f"{URL}/{key_id}")).status_code == 204
    assert (await key_client.get(URL)).status_code == 401


async def test_api_key_ignores_project_header(app, db):
    owner_a, _ = await project_client(app, db)
    _, project_b = await project_client(app, db)
    key_client = await api_key_client(app, owner_a)
    # 带着别的 project 的头也不会越权：仍然落在 key 自己的 project，得到 403 而不是别人的数据
    resp = await key_client.get(URL, headers={"X-Project-Id": str(project_b.id)})
    assert resp.status_code == 403


async def test_name_validation(app, db):
    c, _ = await project_client(app, db)
    assert (await c.post(URL, json={"name": ""})).status_code == 422
    assert (await c.post(URL, json={"name": "x" * 101})).status_code == 422
```

`tests/test_isolation_structure.py`：

```python
from fastapi.routing import APIRoute

from box_elephant.db import Base, ProjectScoped
from box_elephant.tenancy.scope import AUTH_DEPENDENCIES

# 不属于任何 project 的表。往这里加表需要在评审中说明理由。
GLOBAL_TABLES = {"orgs", "projects", "users", "memberships", "sessions", "invites", "alembic_version"}

# 不需要登录的路由。往这里加路由需要在评审中说明理由。
PUBLIC_ROUTES = {
    ("GET", "/healthz"),
    ("GET", "/api/v1/setup"),
    ("POST", "/api/v1/setup"),
    ("POST", "/api/v1/auth/login"),
    ("POST", "/api/v1/auth/signup"),
    ("POST", "/api/v1/auth/accept-invite"),
}


def _all_dependency_calls(dependant) -> set:
    calls = {dependant.call}
    for sub in dependant.dependencies:
        calls |= _all_dependency_calls(sub)
    return calls


def test_every_table_is_project_scoped_or_explicitly_global(app):
    for mapper in Base.registry.mappers:
        table = mapper.local_table.name
        if table in GLOBAL_TABLES:
            continue
        assert issubclass(mapper.class_, ProjectScoped), (
            f"表 {table} 没有 project_id；继承 ProjectScoped，或加入 GLOBAL_TABLES 并说明理由"
        )


def test_every_route_requires_auth_or_is_explicitly_public(app):
    for route in app.routes:
        if not isinstance(route, APIRoute):
            continue
        for method in route.methods - {"HEAD", "OPTIONS"}:
            if (method, route.path) in PUBLIC_ROUTES:
                continue
            calls = _all_dependency_calls(route.dependant)
            assert calls & AUTH_DEPENDENCIES, f"{method} {route.path} 没有任何鉴权依赖"
```

`tests/test_isolation_behavior.py`：

```python
import pytest

import tests.tenancy.test_api_keys_isolation  # noqa: F401  注册用例
from tests.factories import project_client
from tests.isolation import ISOLATION_CASES


@pytest.mark.parametrize("case", ISOLATION_CASES, ids=lambda c: c.name)
async def test_resource_invisible_from_other_project(app, db, case):
    client_a, _ = await project_client(app, db)
    client_b, _ = await project_client(app, db)
    resource_id = await case.create(client_a)

    method, url = case.item(resource_id)
    assert (await client_b.request(method, url)).status_code == 404
    assert resource_id not in [r["id"] for r in (await client_b.get(case.list_url)).json()]
    assert resource_id in [r["id"] for r in (await client_a.get(case.list_url)).json()]


def test_registry_is_not_empty():
    assert ISOLATION_CASES
```

另建 `tests/tenancy/test_api_keys_isolation.py`，只做一件事：`register(IsolationCase(name="api_keys", ...))`。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/tenancy/test_scope.py tests/tenancy/test_api_keys.py tests/test_isolation_structure.py tests/test_isolation_behavior.py -v`
Expected: FAIL，`project_scope` 等名字不存在。

- [ ] **Step 3：实现 `scope.py` 的其余部分、API key 的 service 和路由、factories 和 `isolation.py`**

- [ ] **Step 4：运行全部测试，确认通过**

Run: `cd server && uv run pytest -v && uv run ruff check . && uv run ruff format --check . && uv run mypy src`
Expected: 全部通过，无 lint 和类型错误。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(tenancy): project scope, API keys, isolation guards"
```

---

### Task 5：Org、project、成员、邀请、自助注册

建议模型：sonnet

**Files:**
- Modify: `server/src/box_elephant/tenancy/{service,schemas,routes}.py`
- Test: `server/tests/tenancy/test_orgs_projects.py`

**Interfaces:**
- Consumes: `org_member`、`org_owner`、`current_user`（Task 3、4）；`create_org_with_owner`、`create_session`（Task 3）。
- Produces（路由）：

  | 方法与路径 | 权限 | 请求体 | 成功响应 | 失败 |
  |---|---|---|---|---|
  | `GET /api/v1/orgs/{org_id}/projects` | `org_member` | — | 200 `[{"id","name"}]` | |
  | `POST /api/v1/orgs/{org_id}/projects` | `org_owner` | `{"name"}`（1 到 100 字符） | 201 `{"id","name"}` | 同名 409 |
  | `DELETE /api/v1/orgs/{org_id}/projects/{project_id}` | `org_owner` | — | 204 | 不属于该 org 404 |
  | `GET /api/v1/orgs/{org_id}/members` | `org_member` | — | 200 `[{"user_id","email","role"}]` | |
  | `DELETE /api/v1/orgs/{org_id}/members/{user_id}` | `org_owner` | — | 204 | 不是成员 404；会使 org 没有 owner 时 409 `{"detail": "org must keep at least one owner"}` |
  | `POST /api/v1/orgs/{org_id}/invites` | `org_owner` | `{"email","role"}` | 201 `{"invite_url","expires_at"}` | `role` 非法 422；该邮箱已是成员 409 |
  | `POST /api/v1/auth/accept-invite` | 公开 | `{"token","password"}` | 200 `{"user_id","org_id"}`，设置会话 cookie | 令牌无效、过期或已用 404；已有账号但密码错 401 |
  | `POST /api/v1/auth/signup` | 公开 | `{"email","password","org_name"}` | 201 `{"user_id","org_id","project_id"}`，设置 cookie | `allow_signup` 为 false 时 403；邮箱已存在 409 |

- 邀请：
  - `invite_url` = `{settings.base_url}/accept-invite?token={明文}`。明文只在这个响应里出现，有效期 7 天。平台不发邮件，由 owner 自行转交链接。
  - `accept-invite`：邮箱没有账号时，用传入的密码创建账号；已有账号时，传入的密码必须是该账号的现有密码。两种情况成功后都加入 org、把 `accepted_at` 置为当前时间、建立会话。
  - 同一个邀请只能用一次。
- 删除 project 级联删除其下所有数据（靠外键的 `ON DELETE CASCADE`）。
- 删除成员时同时删除该用户的所有会话。

- [ ] **Step 1：写失败的测试**

`tests/tenancy/test_orgs_projects.py`，测试名与关键断言：

```python
from urllib.parse import parse_qs, urlparse

from tests.factories import project_client


async def _org_id(client) -> str:
    return (await client.get("/api/v1/auth/me")).json()["orgs"][0]["id"]


async def _invite(owner, org_id, email, role="member") -> str:
    resp = await owner.post(
        f"/api/v1/orgs/{org_id}/invites", json={"email": email, "role": role}
    )
    assert resp.status_code == 201
    return parse_qs(urlparse(resp.json()["invite_url"]).query)["token"][0]


async def test_owner_creates_lists_and_deletes_project(app, db):
    owner, _ = await project_client(app, db)
    org = await _org_id(owner)
    created = await owner.post(f"/api/v1/orgs/{org}/projects", json={"name": "staging"})
    assert created.status_code == 201
    names = [p["name"] for p in (await owner.get(f"/api/v1/orgs/{org}/projects")).json()]
    assert sorted(names) == ["Default", "staging"]
    dup = await owner.post(f"/api/v1/orgs/{org}/projects", json={"name": "staging"})
    assert dup.status_code == 409
    pid = created.json()["id"]
    assert (await owner.delete(f"/api/v1/orgs/{org}/projects/{pid}")).status_code == 204


async def test_deleting_project_cascades_its_api_keys(app, db):
    from sqlalchemy import func, select
    from box_elephant.tenancy.models import ApiKey

    owner, project = await project_client(app, db)
    await owner.post("/api/v1/api-keys", json={"name": "k"})
    org = await _org_id(owner)
    await owner.delete(f"/api/v1/orgs/{org}/projects/{project.id}")
    assert (await db.execute(select(func.count()).select_from(ApiKey))).scalar_one() == 0


async def test_other_org_is_404_not_403(app, db):
    a, _ = await project_client(app, db)
    b, _ = await project_client(app, db)
    org_b = await _org_id(b)
    assert (await a.get(f"/api/v1/orgs/{org_b}/projects")).status_code == 404
    assert (await a.get(f"/api/v1/orgs/{org_b}/members")).status_code == 404


async def test_project_of_other_org_cannot_be_deleted_via_own_org_path(app, db):
    a, _ = await project_client(app, db)
    _, project_b = await project_client(app, db)
    org_a = await _org_id(a)
    resp = await a.delete(f"/api/v1/orgs/{org_a}/projects/{project_b.id}")
    assert resp.status_code == 404


async def test_invite_new_user_flow(app, db, client):
    owner, _ = await project_client(app, db)
    org = await _org_id(owner)
    token = await _invite(owner, org, "New@Example.com")
    resp = await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": "password123"}
    )
    assert resp.status_code == 200
    me = (await client.get("/api/v1/auth/me")).json()
    assert me["user"]["email"] == "new@example.com"
    assert me["orgs"][0]["role"] == "member"
    # 邀请只能用一次
    again = await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": "password123"}
    )
    assert again.status_code == 404


async def test_invite_existing_user_requires_their_password(app, db, client):
    owner, _ = await project_client(app, db)
    await project_client(app, db, email="existing@example.com")
    org = await _org_id(owner)
    token = await _invite(owner, org, "existing@example.com")
    bad = await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": "wrong-password"}
    )
    assert bad.status_code == 401
    ok = await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": "password123"}
    )
    assert ok.status_code == 200
    assert len((await client.get("/api/v1/auth/me")).json()["orgs"]) == 2


async def test_expired_invite_is_404(app, db, client):
    from sqlalchemy import func, update
    from box_elephant.tenancy.models import Invite

    owner, _ = await project_client(app, db)
    token = await _invite(owner, await _org_id(owner), "late@example.com")
    await db.execute(update(Invite).values(expires_at=func.now() - func.make_interval(0, 0, 0, 1)))
    await db.commit()
    resp = await client.post(
        "/api/v1/auth/accept-invite", json={"token": token, "password": "password123"}
    )
    assert resp.status_code == 404


async def test_inviting_existing_member_is_409_and_bad_role_is_422(app, db):
    owner, _ = await project_client(app, db, email="boss@example.com")
    org = await _org_id(owner)
    dup = await owner.post(
        f"/api/v1/orgs/{org}/invites", json={"email": "boss@example.com", "role": "member"}
    )
    assert dup.status_code == 409
    bad = await owner.post(
        f"/api/v1/orgs/{org}/invites", json={"email": "x@example.com", "role": "admin"}
    )
    assert bad.status_code == 422


async def test_member_cannot_manage_org(app, db):
    from box_elephant.tenancy.models import Org

    owner, project = await project_client(app, db)
    org = await db.get(Org, project.org_id)
    member, _ = await project_client(app, db, role="member", org=org)
    base = f"/api/v1/orgs/{org.id}"
    assert (await member.get(f"{base}/projects")).status_code == 200
    assert (await member.post(f"{base}/projects", json={"name": "x"})).status_code == 403
    assert (
        await member.post(f"{base}/invites", json={"email": "y@example.com", "role": "member"})
    ).status_code == 403


async def test_cannot_remove_last_owner(app, db):
    owner, _ = await project_client(app, db)
    org = await _org_id(owner)
    me = (await owner.get("/api/v1/auth/me")).json()["user"]["id"]
    resp = await owner.delete(f"/api/v1/orgs/{org}/members/{me}")
    assert resp.status_code == 409
    assert resp.json() == {"detail": "org must keep at least one owner"}


async def test_removed_member_loses_access_immediately(app, db):
    from box_elephant.tenancy.models import Org

    owner, project = await project_client(app, db)
    org = await db.get(Org, project.org_id)
    member, _ = await project_client(app, db, role="member", org=org)
    member_id = (await member.get("/api/v1/auth/me")).json()["user"]["id"]
    assert (await owner.delete(f"/api/v1/orgs/{org.id}/members/{member_id}")).status_code == 204
    assert (await member.get("/api/v1/auth/me")).status_code == 401


async def test_signup_disabled_by_default(client):
    resp = await client.post(
        "/api/v1/auth/signup",
        json={"email": "a@example.com", "password": "password123", "org_name": "Acme"},
    )
    assert resp.status_code == 403


async def test_signup_when_enabled_creates_isolated_org(app, db, client, monkeypatch):
    from box_elephant.settings import get_settings

    monkeypatch.setenv("BE_ALLOW_SIGNUP", "true")
    get_settings.cache_clear()
    try:
        await project_client(app, db, email="first@example.com")
        body = {"email": "a@example.com", "password": "password123", "org_name": "Acme"}
        assert (await client.post("/api/v1/auth/signup", json=body)).status_code == 201
        me = (await client.get("/api/v1/auth/me")).json()
        assert [o["name"] for o in me["orgs"]] == ["Acme"]
        assert me["orgs"][0]["role"] == "owner"
        client.cookies.clear()
        assert (await client.post("/api/v1/auth/signup", json=body)).status_code == 409
    finally:
        monkeypatch.delenv("BE_ALLOW_SIGNUP")
        get_settings.cache_clear()
```

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/tenancy/test_orgs_projects.py -v`
Expected: FAIL，路由返回 404 或 405。

- [ ] **Step 3：实现 service、schemas、routes**

- [ ] **Step 4：运行全部测试，确认通过**

Run: `cd server && uv run pytest -v && uv run ruff check . && uv run ruff format --check . && uv run mypy src`
Expected: 全部通过。`test_isolation_structure.py` 仍然通过，说明新路由都带了鉴权依赖或在公开清单里。

- [ ] **Step 5：手工冒烟**

```bash
docker compose -f deploy/compose.dev.yaml up -d
cd server
BE_DATABASE_URL=postgresql+asyncpg://box_elephant:box_elephant@localhost:5432/box_elephant \
BE_REDIS_URL=redis://localhost:6379/0 BE_SECRET_KEY=dev uv run box-elephant serve &
curl -s localhost:8000/healthz
curl -s -c /tmp/be.cookies -X POST localhost:8000/api/v1/setup \
  -H 'content-type: application/json' -d '{"email":"me@example.com","password":"password123"}'
curl -s -b /tmp/be.cookies localhost:8000/api/v1/auth/me
```

Expected: `healthz` 三项均为 `ok`；`setup` 返回 201 的三个 id；`me` 返回一个名为 `Default` 的 org 和 project。

- [ ] **Step 6：Commit**

```bash
git add -A
git commit -m "feat(tenancy): orgs, projects, members, invites, signup"
```

---

## 后续里程碑（各自单独成计划，在前一个完成后编写）

| 里程碑 | 内容 | 依赖本计划的接口 |
|---|---|---|
| M2 | gateway 的厂商和模型配置、进程内调用；密钥加密；出站 HTTP 客户端与 SSRF 防护；MCP、skill、agent 及版本 | `project_scope`、`scoped()`、`ProjectScoped`、`isolation.register` |
| M3 | harness、run 队列、worker、Redis 流式与续流、HITL、子 agent | 同上，另加 API key 鉴权用于运行 API |
| M4 | Web UI 和 playground | 会话 cookie、`/auth/me`、`X-Project-Id` |
| M5 | gateway 对外端点、限流 | API key 鉴权、`get_redis` |
| M6 | 生产 compose、镜像、文档 | `box-elephant serve` |

M3 开始前先做设计文档 6.4 要求的验证：同一步里并行调用同一个子 agent 两次且各自中断时，checkpoint 命名空间是否冲突。
