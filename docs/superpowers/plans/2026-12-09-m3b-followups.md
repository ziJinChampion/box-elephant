# M3b 遗留事项

> 来自 M3b 各任务审查和整条分支最终审查中判定为“可暂缓”的问题。写 M4 及之后的计划时逐条纳入或关闭。已在最终审查修复轮处理的问题（恢复固定在暂停时的 agent 版本、子 agent 未固定版本时拒绝构图、计划文档里对 `Command(resume=dict)` 行为的更正、README 的审批规则说明）不在此列。

M3a 遗留里 M3b 没有关闭的条目仍在 `2026-12-09-m3a-followups.md`，不在此重复。M3b 已关闭的 M3a 条目：`RunContext` 移到叶子模块、`events.jsonable` 的中断与 `str()` 兜底测试、非有限浮点数转 `null`、`_UNSUPPORTED_RUN_FIELDS` 里 `command` 的死代码、`test_info` 写死版本号、构图失败写服务端日志、`_settle` 那条 `ponytail:` 注释。

## M4 必须知道

- 每个待处理中断多了 `agent_version`（发起它的 run 所用的 agent 版本）。恢复一律在这个版本上运行；请求里显式给别的版本 → 409 `thread is interrupted at agent version <N>`。playground 若有“选版本”控件，恢复时应锁定为这个值或不传。
- 恢复 run 失败、被取消或超时时，已作答且工具已开始执行的那一项会以**同一个 ID** 重新出现在待处理列表里，需要再答一次。UI 不能假设“答过的 ID 不会再出现”，应以 `GET /api/lg/threads/{id}/state` 的 `interrupts` 为准刷新。
- `agent_path` 在少数情况下会显示成 `[<顶层 agent 名>]` 而不是真实的子 agent 路径（见下面第一条）；UI 用它显示“谁在请求”时要容忍这一点。
- `ask_user` 工具描述里有一个硬换行（见下文），如果 UI 直接展示工具描述会看到换行。

## 暂缓的问题

### 运行时
- `queue.finish` 合并中断时，旧记录里同一 ID 的 `agent_path` 无条件优先（`server/src/box_elephant/runtime/queue.py`，`finish` 里的 `raised.get(...)["agent_path"]`）。若旧值本身是默认的 `[root]`（当时那次尝试也没拿到真实路径），而这次尝试已经知道了真实路径，应改为优先取本次已知的路径，只在本次也是默认值时才沿用旧值。
- 子 agent 委派里，子图抛出的 `pydantic.ValidationError`（例如对子图中断的应答不合 schema）会被父 agent 的工具错误处理变成一条工具错误结果，而不是原样上抛（`server/src/box_elephant/runtime/tools.py`，`subagent_tool` 里的 `delegate`）。应在 `delegate` 里把它重新抛出，与顶层的行为一致。
- `validate_resume` 在 thread 锁内、在事件循环上同步执行（`server/src/box_elephant/runtime/queue.py`，`validate_resume` 及 `create_run` 的调用处）。`response_schema` 里的参数 schema 来自租户 MCP 服务器的 `inputSchema`，一个灾难性回溯的 `pattern` 可以卡住整个 API 进程。应放到线程里执行并加超时，或者限制 `edit` 参数的大小。

### 代码卫生
- `worker._stream` 里的 `root` 存的是一个 kwargs 字典（`interrupt_paths`、`root`），名字误导，应改名（`server/src/box_elephant/runtime/worker.py`）。
- `harness.build_agent` 的内层函数 `build(config, ...)` 的参数遮蔽了外层的 `config`，应改名（`server/src/box_elephant/runtime/harness.py`）。
- `ask_user` 工具的 docstring 中间有硬换行，会原样进入给模型的工具描述（`server/src/box_elephant/runtime/tools.py`，`ask_user_tool`）。改成一行。
- `referencing`（`jsonschema` 解析 `$ref` 用到，`queue.validate_resume` 直接依赖其行为）目前只是传递依赖，应写进 `server/pyproject.toml` 的直接依赖。

### 测试
- `test_failed_resume_keeps_other_interrupts` 只断言 `b` 还在待处理里，应断言待处理集合恰好是什么（`server/tests/runtime/test_interrupt_flow.py`）。
- `worker._settle` 读图状态失败的两个分支（`success` 时抛出留给清扫、其他状态记 warning 后按 `interrupts=None` 结算）没有测试（`server/src/box_elephant/runtime/worker.py`）。
- `test_approval.py`：拒绝的测试应检查一条有辨识度的拒绝信息，而不是 `"no"` 这样容易误命中的短串；`test_ask_user_disabled_means_no_tool` 应显式传 `ask_user=False`，而不是依赖默认值。
- `test_delegation_returns_child_result`（`server/tests/runtime/test_subagents.py`）：子 agent 应先走一步中间工具调用，“中间消息不泄漏给父 agent”的检查才有意义。
- 缺一条测试：子 agent 最后一条消息的 `content` 是内容块列表（而不是字符串）时，委派结果仍是正确的文本。
- `test_lost_run_resumes_child_from_its_checkpoint` 里的 `gate.release.set()` 应放进 `finally`，失败路径上不留卡住的任务（`server/tests/runtime/test_subagents.py`）。
- SDK 的子 agent 测试（`server/tests/runtime/test_sdk_hitl.py`，`test_subagent_approval_flow_with_sdk`）：恢复之前应断言收到了带命名空间的子图事件，且 `mcp_server.calls == []`。

### 文档
- README 写的是 `docker compose`；只装了独立 `docker-compose` 的环境需要换成后者，可以加一句说明（可选）。
