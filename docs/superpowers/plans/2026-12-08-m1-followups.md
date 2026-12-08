# M1 遗留事项

> 来自 M1 各任务审查和最终审查中判定为“可暂缓”的问题。括号里是最终审查建议处理的里程碑。写 M2 及之后的计划时逐条纳入或关闭。

## 任务审查中暂缓的问题

- Task 1：cli.py ALEMBIC_INI path only works from source/editable install; path duplicated in conftest (fix in M6 packaging)
- Task 1：/healthz swallows exceptions without logging and has no timeout
- Task 1：503/degraded branch of /healthz untested
- Task 1：async_sessionmaker rebuilt per request
- Task 1：no lifespan hook to dispose engine / close Redis
- Task 1：settings env_file=".env" not requested
- Task 1：dead logging sections in alembic.ini
- Task 1：ci.yml should use `uv sync --locked`
- Task 1：get_session is still public; a route using Depends(get_session) directly reintroduces the bug. Ruling: all later dispatches require routes to use `SessionDep`; Task 4's structural test gets an assertion that no route depends on get_session with request scope — cheap guard, costs one test.
- Task 2：invites.role has no CHECK constraint
- Task 2：no index on memberships.user_id / sessions.user_id
- Task 2：test_migrations fixture typed `app: object`
- Task 3：run_setup hashes password before checking setup done (CPU cost on repeated POST /setup)
- Task 3：argon2 hash/verify run synchronously on the event loop — wrap in asyncio.to_thread
- Task 3：delete_cookie does not mirror cookie attributes
- Task 3：/auth/me N+1 projects query
- Task 3：no tests for Redis fail-open path or cookie attributes
- Task 3：login does not revoke a previously presented session
- Task 3：DEL of throttle key runs before create_session
- Task 4：last_used_at commit inside project_scope is coupled to dependency order — move the touch to its own connection
- Task 4："Bearer" scheme check is case-sensitive
- Task 4：table structure test has no non-vacuity assertion
- Task 4：structure test only inspects APIRoute (no WebSocket/Mount)
- Task 4：current_user alone satisfies the structural auth test — reviewers of later tasks must check project checks on path-id routes
- Task 4：duplicate-registration logic in tests/isolation.py; rename registering modules to non-test names
- Task 4：isolation case modules must be imported by hand in test_isolation_behavior.py — auto-import tests/**/isolation_*.py
- Task 5：accept-invite 409 "account already exists" not in the plan's table — document
- Task 5：redundant normalize_email in signup service
- Task 5：AcceptInvite.token has no max_length
- Task 5：no concurrent last-owner removal test
- Task 5：throttle counter cleared before the request transaction commits (login and accept-invite)
- Task 5：Redis round-trip while holding the invite row lock

## 最终审查的处理建议

- M2 开工第一步：断言每张 `ProjectScoped` 表都注册了隔离用例（代替手工 import）；结构测试要求 `/auth` 和 `/orgs/{org_id}` 之外的路由必须依赖 `project_scope`；表结构测试加非空断言。
- M2：`last_used_at` 的更新改用独立连接；`invites.role` 加 CHECK；`memberships.user_id`、`sessions.user_id`、`invites.org_id` 加索引；sessionmaker 只建一次；Redis 客户端加超时（`socket_timeout=1`）；Redis 故障放行路径补测试；并发移除最后一个 owner 的测试；`list_api_keys` 改用 `scoped()` 并补一个正常路径测试。
- M3 / M4：结构测试覆盖 WebSocket 路由和静态挂载。
- M4：`Authorization` 头只有在 `Bearer be_` 形式时才走 API key 路径，否则回落到 cookie（反向代理加 Basic auth 的场景）；邀请令牌从查询串改到 URL 片段；`delete_cookie` 补全属性；`/auth/me` 的 N+1；登录时作废已出示的旧会话；非 UUID 的 `org_id` 返回 404；禁止删除 org 的最后一个 project；邀请的列表与撤销接口。
- M6：限速键在反向代理后使用真实客户端 IP（`forwarded_allow_ips`）；过期会话和邀请的清理；`alembic.ini` 路径在非可编辑安装下可用；`/healthz` 加日志和超时并测 503 分支；应用关闭时释放连接；CI 用 `uv sync --locked`；请求体大小上限。
- SaaS 上线前：邮箱所有权验证（见设计文档第五阶段）；邀请记录创建者，替换“移除 owner 时作废全部待用邀请”的粗粒度做法。
