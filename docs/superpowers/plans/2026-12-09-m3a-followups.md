# M3a 遗留事项

> 来自 M3a 各任务审查和最终审查中判定为“可暂缓”的问题。写 M3b 及之后的计划时逐条纳入或关闭。已在最终审查修复轮处理的问题（同一 worker 重新领取自己的 run、心跳失败时的自我隔离、anthropic 客户端关闭、TLS 数据库 URL、清扫已请求取消的 run、run 失败日志、脱敏顺序）不在此列。

## M3b 必须知道

- `RunContext` 定义在 `runtime/harness.py`，`tools.py` 为避免循环导入把工具的 `runtime` 标成 `ToolRuntime[Any, Any]`。M3b 新增读 context 的工具前，先把 `RunContext` 移到叶子模块（如 `runtime/context.py`），恢复 `ToolRuntime[RunContext, Any]`。
- `events.jsonable` 对 `Interrupt` 的处理（`response_schema` 为空时省略、非空时保留）和 `str()` 兜底没有测试断言；M3b 依赖中断事件时补上。
- `queue.heartbeat` 现在接收 `(run_id, attempt)` 对；`attempts` 是 worker 写入的隔离令牌（`_owned` 同时校验 `worker_id`、`status`、`attempts`）。M3b 的恢复 run 不要绕开它。
- 被丢弃（lost）的那次尝试所用 token 不落库，只有正常停机（`release`）和结束（`finish`）会写 `runs.usage`。跨崩溃的 token 预算因此可能略被绕过，第二阶段的逐次 `llm` span 解决。

## 暂缓的问题

### 运行时健壮性（建议 M6 前处理）
- 心跳卡在连接池等待（SQLAlchemy 默认 `pool_timeout` 30 秒）时，`lost` 取消会晚于 `heartbeat_timeout`，清扫可能先把 run 交给别的 worker；队列写入有 `attempts` 隔离，checkpoint 写入没有。
- 被替换（已隔离）的旧任务不在 `_tasks` 里，`stop()` 不等它退出，也不占并发槽。
- 收尾被二次取消时 `_settle` 会脱离等待继续执行，`stop()` 可能在它结束前返回；最坏多一次尝试。对应的 `ponytail:` 注释描述不准确。
- `_listen` 只捕获 `RedisError` / `OSError`，其他异常会让监听协程永久退出（心跳仍能发现取消，只是变慢）。
- 停机时正在执行的 `queue.claim` 被取消，已提交的领取会变成孤儿，等清扫回收并多耗一次尝试。
- `BuildError`、密钥解不开导致的失败不写服务端日志（只记 `runs.error`）。
- `EventWriter.write` 的 `json.dumps` 在 `try` 之外且 `allow_nan=True`：NaN 会产出非法 JSON，不可序列化的对象会让 run 以 `error` 结束。
- 超大事件被丢弃时每条都记一次 warning；`close()` 的 `error` 字典缺键时静默写 `null`。

### 运行 API（建议 M4 接前端时处理）
- 客户端在响应体生成器启动前断开时，`on_disconnect: "cancel"` 不生效。
- SSE 心跳检查里的数据库错误会直接断流、不发 `error` 事件，并且在 `cancel_on_disconnect` 时误取消 run。
- `EVENT_ID` 允许 20 位数字，超出 uint64 的 `Last-Event-ID` 得到 `StreamUnavailable` 而不是 422。
- `config.configurable` 为 `[]`、`""`、`0` 等假值时没有报错。
- 请求体校验先于 thread 存在性检查：不存在的 thread 加坏请求体返回 422 而非 404。
- `_UNSUPPORTED_RUN_FIELDS` 里的 `"command"` 条目是死代码（`command` 单独处理）。
- `test_info` 写死版本号 `0.1.0`，应改为读包元数据。

### Gateway
- `test_model` 的 `except Exception` 会把“读取后被归档”的 `NotFound` 竞态变成 `ok=false`。
- 备用模型已归档时，错误信息里是主模型的 id。
- `providers.py` 的 `_limits` 注释以测试为理由，应改为描述契约（调用方参数覆盖默认值）。

### 测试卫生
- 崩溃恢复测试在 `durability="async"` 下可能在工具那一步的 checkpoint 提交前就杀进程；杀之前应轮询 `get_state` 直到出现 `tool` 消息。
- `llm` fixture 中被 `hold_from` 卡住的请求在 `test_cancel` 和 SIGTERM 测试结束时没有放行；`releaser` 任务没有 await，失败路径上 `stream` 任务没有取消。
- 测试环境会读取 `HTTP(S)_PROXY`；在 `_env` fixture 和 worker 子进程环境里设置 `NO_PROXY=127.0.0.1,localhost`。
- 取消竞态测试依赖 0.5 秒 sleep；`test_finished_but_unrecorded_run_is_not_rerun` 的脱离 `finish` 会跑进清理阶段。
- `test_events` 在 `finally` 里 `monkeypatch.undo()` 会撤销共享 fixture 的环境变量。
- 覆盖缺口：密钥收集测试主备用同一把密钥；“第二个备用模型构造失败时关闭第一个”；`invalid context value`；Stream `MAXLEN` 保留最新条目。
- `queue.py` 里一处冗余的应用时钟 `updated_at` 赋值；`test_scope.py` 里函数内的局部导入。
