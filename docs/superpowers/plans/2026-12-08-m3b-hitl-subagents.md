# Box Elephant M3b：人工审批、向用户提问、子 agent Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 M3a 的运行时上加入人工参与：需要审批的工具在执行前暂停，agent 可以用 `ask_user` 向用户提问，agent 可以把任务委派给子 agent（最多两层），子 agent 内部同样可以审批和提问；暂停的 run 进入 `interrupted`，用带 `command.resume` 的新 run 按中断 ID 作答后继续。

**Architecture:** 审批和提问都用 LangChain 自带的 `HumanInTheLoopMiddleware`（`per_call` 模式）：每个受控的工具调用各自产生一个带 ID 和应答 schema 的中断。子 agent 是父 agent 的一个工具，工具内部调用子图；子图不带自己的 checkpointer，继承父图的，状态落在父 thread 之下按工具调用区分的命名空间里。待处理的中断存在 `threads.interrupts`，恢复请求在入队前按 ID 和 schema 校验。本计划不新增表，不需要迁移。

**Tech Stack:** 在 M3a 基础上新增 jsonschema（已是传递依赖，转为直接依赖）。

**Spec:** `docs/superpowers/specs/2026-12-07-box-elephant-design.md`（本计划实现 6.4 的子 agent 部分、6.7、6.3 中“中断即清空 context、恢复需重传、子 agent 继承 context”、6.10 的子 agent 审批测试）。前置计划：`2026-12-08-m3a-runtime-core.md`，必须先完成。

## 已验证的库行为（写计划前用最小样例实测）

版本同 M3a：langchain 1.5.2、langgraph 1.2.25、langgraph-checkpoint-postgres 3.2.1、langgraph-prebuilt 1.1.3。样例在仓库外运行，已删除。

**设计文档 6.4 要求的验证，结论：通过，同一步内对同一子 agent 的并行调用不需要改成串行。** 样例：顶层 agent 在同一步里并行调用子 agent `mid` 两次；每个 `mid` 又在同一步里并行调用子 agent `leaf` 两次；每个 `leaf` 先执行一个不需审批的工具，再调用需要审批的工具。子图都不传 `checkpointer`，顶层用 `AsyncPostgresSaver`。结果：

1. 产生 4 个中断，ID 互不相同。checkpoint 命名空间是 `tools:<父任务 id>|tools:<子任务 id>`，每个并行调用一个，互不冲突。
2. 用**重新构造的图对象**（模拟另一个 worker）发 `Command(resume={id: 决定})`，一次只答其中 3 个：这 3 个各自继续执行，第 4 个仍然待处理且 ID 不变；再答第 4 个后顶层正常结束。
3. 审批之前已执行过的工具在整个过程中各只执行了一次。
4. **子图传 `checkpointer=True` 会失败**：两个并行调用落到同一个命名空间 `tools`，其中一个的状态被另一个覆盖。所以子图必须不传 checkpointer。
5. 子图里的中断以 `GraphInterrupt` 异常的形式穿过我们的工具函数向上传播，`exc.args[0]` 是 `Interrupt` 序列；工具函数可以借此记下“这个中断 ID 来自哪条子 agent 路径”，再原样抛出。
6. `per_call` 模式的中断值是 `{"type": "tool_approval", "tool_call_id", "name", "args", "description"}`，中断对象另带 `response_schema`（JSON Schema）。应答不符合 schema 时 LangGraph 抛 `ValidationError` 且不保存任何东西，中断仍待处理。
7. `Command(resume={未知 id: …})` 在只剩一个待处理中断时会被当成那个中断的应答值，而不是报“未知 ID”。所以 ID 必须在入队前校验。
8. `interrupt_on={"ask_user": {"allowed_decisions": ["respond"]}}` 时，应答 `{"type": "respond", "message": "…"}` 直接成为该工具调用的结果，工具函数本身不执行。
9. `edit` 应答的 schema 把工具名固定为原工具，参数按工具自己的 schema 校验；执行结果前会加一段“审阅者改过参数”的说明给模型。
10. thread 上有待处理中断时送普通输入（不是 resume），LangGraph 丢弃挂起的任务，中断随之消失；M3a 的 `DanglingToolCallsMiddleware` 会把那个 tool call 补成错误结果。
11. 传给顶层图的 `context` 不会自动传给工具里调用的子图，需要 `child.ainvoke(..., context=runtime.context)` 显式传；`callbacks`（用量统计）和流式事件会自动贯穿到子图，子图事件的命名空间非空，消息元数据里的 `lc_agent_name` 是子 agent 的名字。

## Global Constraints

- M3a 计划的 Global Constraints 全部继续适用。
- **子图的 `checkpointer` 参数永远不传。**（见上面第 4 条。）
- 中断只通过 `HumanInTheLoopMiddleware(interrupt_mode="per_call")` 产生。平台代码不直接调用 `interrupt()`，这样每个中断都带 `response_schema`，入队前可以统一校验。
- 恢复请求必须在 API 层校验完（ID 属于该 thread 的待处理集合，应答符合该中断的 `response_schema`）才能入队。不得把未经校验的 resume 交给图。
- 审批规则在构图时展开成确定的工具名集合。同一个 agent 版本、同一份工具目录下，哪些工具需要审批不随运行变化（`HumanInTheLoopMiddleware` 要求恢复时判断结果与暂停时一致）。
- run 一旦离开 `pending / running`（包括进入 `interrupted`），`context_enc` 即清空；恢复用的新 run 必须自带 `context`，不得从之前的 run 读取。

### 模型分配

四个 Task 都用 opus 实现。审查一律用 opus。

## Review Focus

1. **恢复请求的 ID 不对**：含不属于该 thread 的 ID、`resume` 不是对象、是空对象、该 thread 根本没在等待 → 422 或 409，run 不入队（Task 2）。
2. **应答类型或内容不被该中断允许**：对工具审批答 `respond`、对 `ask_user` 答 `approve`、`edit` 改了工具名、`edit` 的参数类型不对 → 422，不执行任何工具（Task 2）。
3. **同一个恢复请求提交两次**（双击）：第二次得到 409（thread 正忙）或 422（ID 已不在待处理集合），同一个工具不会因此执行两次（Task 2）。
4. **恢复时没有重传 context，而 agent 的 MCP server 需要转发凭据**：run 以 `error` 结束且信息是 `missing context key: <key>`；thread 仍是 `interrupted`，待处理中断原样保留，补上 context 后可以再次恢复（Task 2）。
5. **审批模式什么都没匹配到，或白名单里的工具已不在目录里**：`require_approval: ["delete_*"]` 而目录里没有这样的工具 → 正常运行、不产生中断；模式对不带前缀的工具名做区分大小写的匹配（Task 1）。

---

## File Structure

```
server/src/box_elephant/
├── agents/schemas.py         SubagentMount 增加 require_approval
└── runtime/
    ├── tools.py              新增 ask_user、subagent_tool
    ├── harness.py            审批规则、HITL middleware、子 agent 递归构图；移除 M3a 的功能拒绝
    ├── queue.py              create_run 校验 resume；finish 写 threads.interrupts
    ├── worker.py             resume 的起点判断；按图状态判定 interrupted
    ├── events.py             根级事件里的中断带 agent_path
    ├── schemas.py            RunCreate.command；ThreadOut / ThreadStateOut 的中断字段
    └── routes.py             接受 command.resume

server/tests/runtime/
├── test_approval.py          Task 1：直接驱动图
├── test_interrupt_flow.py    Task 2：经 API 和 worker
├── test_subagents.py         Task 3
└── test_sdk_hitl.py          Task 4
```

---

### Task 1：工具审批与 `ask_user`（harness 层）

建议模型：opus

**Files:**
- Modify: `server/src/box_elephant/runtime/{tools,harness}.py`
- Modify: `server/tests/runtime/test_harness.py`（删掉 `test_unavailable_features_are_refused` 里 `ask_user` 和 `require_approval` 两个参数）
- Modify: `server/tests/mcp_fixture.py`（增加 `calls: list[tuple[str, dict[str, Any]]]`，记录每次工具调用的名字和参数；`start()` 时清空）
- Create: `server/tests/runtime/test_approval.py`

**Interfaces:**
- Consumes: M3a 的 `build_agent`、`mcp_tool_name`、`ScriptedChatModel`、`get_checkpointer`。
- Produces（`tools.py`）：
  ```python
  ASK_USER = "ask_user"
  def ask_user_tool() -> BaseTool        # ask_user(question: str) -> str；函数体永远不会被执行，直接 raise
  ```
  工具描述写明：向用户提一个问题并等待回答；只在缺少继续所必需的信息时使用。
- Produces（`harness.py`）：
  ```python
  TOOL_DECISIONS: list[DecisionType] = ["approve", "edit", "reject"]

  def approval_rules(config: AgentConfig, servers: Mapping[uuid.UUID, McpServer]) -> dict[str, InterruptOnConfig]
  ```
  - 对每个 MCP 挂载里实际会挂上的工具（过了白名单和工具名规则的），原始工具名只要 `fnmatch.fnmatchcase` 匹配 `require_approval` 中任一模式，就加入 `{<带前缀的名字>: {"allowed_decisions": TOOL_DECISIONS}}`。
  - `config.ask_user` 为真时加入 `{ASK_USER: {"allowed_decisions": ["respond"]}}`，并把 `ask_user_tool()` 加进工具列表。
  - 规则非空时，在 middleware 列表里 `TokenBudgetMiddleware` 之后、`ToolErrorMiddleware` 之前插入 `HumanInTheLoopMiddleware(interrupt_on=<规则>, interrupt_mode="per_call")`。规则为空时不加这个 middleware。
  - 移除 M3a 里对 `ask_user` 和 `require_approval` 的 `BuildError`。对 `subagents` 的拒绝保留到 Task 3。

- [ ] **Step 1：写失败的测试**

`tests/runtime/test_approval.py`（`build_agent` 后直接 `graph.ainvoke`；checkpointer 用 `get_checkpointer()`；MCP 用 `mcp_server` fixture，工具是否执行、执行了几次、收到什么参数都看 `mcp_server.calls`）：
- `test_gated_tool_pauses_before_running`：`require_approval: ["echo"]`，模型调用 `echo` → `aget_state` 有一个中断，值的 `type == "tool_approval"`、`name == "mcp__<server>__echo"`、`args` 正确；`mcp_server.calls` 为空。
- `test_approve_runs_the_tool`：`Command(resume={id: {"type": "approve"}})` → 工具执行一次，运行结束。
- `test_reject_skips_the_tool`：`{"type": "reject", "message": "no"}` → 工具没执行，历史里该调用的 `ToolMessage.status == "error"` 且内容含 `no`，模型被再次调用。
- `test_edit_runs_with_edited_args`：`{"type": "edit", "edited_action": {"name": "mcp__<server>__echo", "args": {"text": "edited"}}}` → 工具收到的参数是 `edited`。
- `test_edit_cannot_switch_tool`：`edited_action.name` 换成 `mcp__<server>__add` → `ValidationError`，中断仍待处理，没有工具执行。
- `test_patterns`（参数化）：`["ec*"]` 匹配 `echo` 不匹配 `add`；`["*"]` 两个都匹配；`["ECHO"]` 不匹配；`["delete_*"]` 都不匹配且运行中不产生中断；模式里写带前缀的名字 `["mcp__*"]` 不匹配（Review Focus 第 5 条）。
- `test_ungated_tool_in_same_step_runs_once`：同一步里并行调用需审批的 `echo` 和不需审批的 `add` → 暂停时 `add` 已执行一次；批准后 `add` 没有再执行。
- `test_two_gated_calls_are_answered_independently`：同一步里两次 `echo` → 两个中断、ID 不同；只答第一个 → 它执行，第二个仍待处理且 ID 不变；再答第二个 → 结束。
- `test_ask_user_roundtrip`：`ask_user: true`，模型调用 `ask_user(question="color?")` → 中断值 `name == "ask_user"`、`args == {"question": "color?"}`；答 `{"type": "respond", "message": "blue"}` → 模型下一次收到的历史里该调用的结果是 `blue`。
- `test_ask_user_only_allows_respond`：答 `{"type": "approve"}` → `ValidationError`，中断仍在。
- `test_ask_user_disabled_means_no_tool`：`ask_user: false` → 绑定到模型的工具名里没有 `ask_user`。
- `test_no_rules_means_no_hitl_middleware`：没有任何审批规则时，图的节点名里没有 `HumanInTheLoopMiddleware`。
- `test_interrupt_carries_response_schema`：中断对象的 `response_schema` 是字典，对 `{"type": "approve"}` 用 `jsonschema.validate` 通过，对 `{"type": "respond", "message": "x"}` 不通过。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime/test_approval.py -q`
Expected: FAIL（M3a 的 `BuildError` 拒绝这些配置）。

- [ ] **Step 3：实现**（`uv add jsonschema`）

- [ ] **Step 4：运行全量检查**，全部通过。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(runtime): tool approval and ask_user via per-call interrupts"
```

---

### Task 2：中断与恢复贯通队列、worker、API

建议模型：opus

**Files:**
- Modify: `server/src/box_elephant/runtime/{queue,worker,events,schemas,routes}.py`
- Modify: `server/tests/runtime/test_run_api.py`（`command` 不再属于不支持的字段）
- Create: `server/tests/runtime/test_interrupt_flow.py`

**Interfaces:**
- Consumes: Task 1、M3a 的全部运行时接口。
- Produces（`threads.interrupts` 里每个元素的形状，也是对外的 `Interrupt` 对象）：
  ```python
  {"id": str, "value": dict, "response_schema": dict, "task_id": str, "agent_path": list[str]}
  ```
  `agent_path` 从顶层 agent 的名字开始，到发起中断的 agent 为止；本任务内恒为 `[<顶层 agent 名>]`，Task 3 填入子 agent 路径。
- Produces（`queue.py`）：
  ```python
  def pending_interrupts(tasks: Sequence[PregelTask], paths: Mapping[str, list[str]], root: str) -> list[dict[str, Any]]
  def validate_resume(thread: Thread, resume: object) -> dict[str, Any]
  async def finish(run, status, *, error, usage, catalog_hashes,
                   interrupts: list[dict[str, Any]] | None = None) -> bool
  ```
  - `pending_interrupts`：把 `StateSnapshot.tasks` 里每个任务的 `interrupts` 展平成上面的形状（值经 `events.jsonable`）；`agent_path` 取 `paths.get(id, [root])`。
  - `validate_resume`（违反时抛 `Invalid`，`detail` 如括号内）：`resume` 必须是非空对象（`resume must be an object keyed by interrupt id`）；每个键都在 `thread.interrupts` 的 ID 里（`unknown interrupt id: <id>`）；每个值用 `jsonschema.validate` 对照该中断的 `response_schema`（`invalid decision for interrupt <id>: <校验信息的第一行，截断到 200 个字符>`）。返回校验过的映射。只答一部分是允许的。
  - `create_run` 增加的规则（在锁住 thread 之后）：
    - `spec.command` 非空（恢复）：thread 上有 `ACTIVE` 的 run → `Conflict("thread is busy")`，不论 `multitask_strategy`；`thread.status != "interrupted"` → `Conflict("thread is not interrupted")`；然后 `validate_resume`。存入 `kwargs` 的是 `{"input": None, "command": {"resume": <校验过的映射>}}`。
    - `spec.command` 为空（普通输入）：thread 即使处于 `interrupted` 也照常接受。这次 run 会放弃待处理的中断。
  - `finish` 的 `interrupts`：`None` 表示不动 `threads.interrupts`；给出列表则整体覆盖。thread 状态的判定改为：还有 `ACTIVE` 的 run → `busy`；否则 thread 的中断列表（本次写入后的）非空 → `interrupted`；否则按 M3a 的规则由 run 状态决定。
- Produces（`worker.py`，改 `execute`）：
  - 第 3 步的起点判断增加恢复的情况。记 `resume = run.kwargs["command"]["resume"]`（普通输入的 run 没有 `command`）：
    - 还没开始（`be_run_id` 不等于本 run）→ 输入是 `Command(resume=resume)`。
    - 已开始且 `state.next` 为空 → 跳过执行。
    - 已开始且 `state.next` 非空 → 取 `resume` 里 ID 仍在 `state` 待处理中断集合中的那部分；非空则输入是 `Command(resume=<这部分>)`，为空则输入是 `None`。已经被消费的应答不再重发（见“已验证的库行为”第 7 条）。
  - 第 5 步的结果判定：执行（或跳过执行）之后总是再读一次 `state = await graph.aget_state(config)`，`pending = pending_interrupts(state.tasks, context.interrupt_paths, <顶层 agent 名>)`。正常结束时 `pending` 非空 → 状态 `interrupted`，否则 `success`。`error`、`cancelled`、`timeout` 的判定不变，但同样把 `pending` 传给 `finish`，所以失败的恢复不会丢掉仍待处理的中断。
  - 构图阶段就失败（`BuildError`、context 解密失败）时读不到图状态：`finish(..., interrupts=None)`，thread 的中断原样保留。
  - `release`（优雅停机）不改 thread 的中断。
- Produces（`events.py`）：`jsonable` 增加可选参数 `interrupt_paths: Mapping[str, list[str]] | None = None` 和 `root: str | None = None`；给出时，序列化 `Interrupt` 对象会多带一个 `agent_path` 键。`worker.execute` 只在根命名空间（`ns == ()`）的事件上传这两个参数。
- Produces（`schemas.py` / `routes.py`）：
  - `RunCreate` 接受 `command`：只允许 `{"resume": …}`；出现 `goto` 或 `update` → 422 `unsupported field: command.<键>`。`input` 和 `command` 必须恰好给一个（`provide exactly one of input and command`）。
  - `ThreadOut.interrupts`：按 `task_id` 分组的 `{<task_id>: [Interrupt, …]}`。
  - `ThreadStateOut`：`interrupts` 是全部待处理中断的数组；`tasks` 每个 `task_id` 一项：`{"id": <task_id>, "name": "tools", "error": null, "interrupts": [...], "checkpoint": null, "state": null, "result": null}`；`next` 在有待处理中断时为 `["tools"]`，否则 `[]`。数据来自 `threads.interrupts`，不构图。
  - `RunOut.status` 现在会出现 `interrupted`。

- [ ] **Step 1：写失败的测试**

`tests/runtime/test_interrupt_flow.py`（经 `client` 调运行 API，进程内 `worker`，`ScriptedChatModel` + `patch_provider`；辅助函数 `run_to_end(client, thread_id, body) -> Run`、`pending(client, thread_id) -> list[dict]`）：
- `test_gated_tool_interrupts_run`：run 状态 `interrupted`；thread 状态 `interrupted`；`GET /threads/{id}` 的 `interrupts` 有一组、其中一个对象，带 `id`、`value`、`response_schema`、`agent_path == [<agent 名>]`；`GET …/state` 的 `interrupts`、`tasks`、`next == ["tools"]` 一致；`runs.context_enc` 为空；事件流以 `end`（`status == "interrupted"`）结束，最后一条 `values` 事件里有 `__interrupt__` 且其元素带 `agent_path`。
- `test_resume_approve_completes`：`POST …/runs` 带 `command: {"resume": {id: {"type": "approve"}}}` → 新 run `success`，工具执行一次，thread 回到 `idle`，`interrupts == {}`。
- `test_resume_reject_and_edit`。
- `test_partial_resume`：两个待处理中断，只答一个 → run 再次 `interrupted`，thread 上只剩另一个且 ID 不变；再答它 → `success`。
- `test_resume_validation`（参数化，Review Focus 第 1、2 条）：`resume: "yes"`、`resume: {}`、未知 ID、合法 ID 加一个未知 ID、对工具审批答 `{"type": "respond", "message": "x"}`、`edit` 换工具名、`edit` 的参数把字符串字段写成数字、应答缺 `type` → 422，`detail` 以对应文案开头；`runs` 表没有新行，工具没有执行。
- `test_resume_on_idle_thread_is_409`：`thread is not interrupted`。
- `test_resume_while_busy_is_409`：thread 上有排队的 run 时恢复 → `thread is busy`。
- `test_double_submit`（Review Focus 第 3 条）：同一个恢复请求并发发两次 → 状态码排序后是 `[200, 409]` 或 `[200, 422]`；工具只执行一次。
- `test_input_and_command_are_exclusive`、`test_command_goto_is_unsupported`。
- `test_plain_input_abandons_interrupts`：`interrupted` 的 thread 上送普通输入 → run `success`，thread `idle`，`interrupts == {}`；模型收到的历史里被放弃的 tool call 带一条错误结果；被放弃的工具没有执行。
- `test_resume_must_resend_context`（Review Focus 第 4 条）：agent 挂一个 `forward` 类型的 MCP server。第一次 run 带 `context` 并在需审批的工具处中断；恢复时不带 `context` → 恢复的 run 为 `error`，`error == "missing context key: user_token"`；thread 仍是 `interrupted`，待处理中断的 ID 不变；带上 `context` 再恢复 → `success`，MCP server 收到了转发的请求头。
- `test_context_is_wiped_on_interrupt`：中断后 `runs` 表里找不到 context 的值。
- `test_failed_resume_keeps_other_interrupts`：两个待处理中断，答其中一个，其工具执行时模型随后报错（脚本在下一次模型调用抛异常）→ run `error`，thread 仍是 `interrupted` 且保留未答的那个。
- `test_cancel_resume_run_keeps_interrupts`：恢复的 run 排队时被取消 → thread 仍是 `interrupted`，中断不变。
- `test_lost_resume_run_does_not_replay_consumed_answers`：恢复两个中断；第一个的工具执行完、第二个的工具（会阻塞）执行中，以原因 `lost` 取消 `execute`；清扫并重新领取、放行 → `success`；第一个工具只执行过一次，第二个开始过两次；过程中没有 `ValidationError`。
- `test_interrupted_run_then_queued_input`：run A 执行中时排入普通输入的 run B；A 以 `interrupted` 结束 → B 随后执行并成功，thread 最终 `idle`、没有待处理中断。
- `test_ask_user_flow_over_api`：`ask_user` 的中断经 API 用 `respond` 作答后完成。
- `test_interrupts_invisible_from_other_project`：B 的客户端对 A 的 thread 发恢复请求 → 404。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime/test_interrupt_flow.py -q`
Expected: FAIL（`command` 被拒绝）。

- [ ] **Step 3：实现**

- [ ] **Step 4：运行全量检查**，全部通过。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(runtime): interrupted runs and validated resume by interrupt id"
```

---

### Task 3：子 agent

建议模型：opus

**Files:**
- Modify: `server/src/box_elephant/agents/schemas.py`
- Modify: `server/src/box_elephant/runtime/{tools,harness}.py`
- Modify: `server/tests/agents/test_agent_config.py`、`server/tests/runtime/test_harness.py`（删掉对 `subagents` 的拒绝测试）
- Create: `server/tests/runtime/test_subagents.py`

**Interfaces:**
- Consumes: Task 1、Task 2、`agents.service.get_agent / get_version`、`agents.service.MAX_DEPTH`。
- Produces（`agents/schemas.py`）：`SubagentMount.require_approval: bool = False`。为真时，“委派给这个子 agent”这个动作本身需要审批。已存的配置没有这个键，按默认值读出。
- Produces（`tools.py`）：
  ```python
  def subagent_tool_name(agent_name: str) -> str        # "agent__<name>"
  def subagent_tool(name: str, description: str, graph: CompiledStateGraph[Any, RunContext, Any, Any],
                    path: list[str]) -> BaseTool
  ```
  工具签名 `agent__<name>(task: str, runtime: ToolRuntime[RunContext, Any]) -> str`，描述是挂载里的 `description`。执行：
  ```python
  try:
      out = await graph.ainvoke({"messages": [HumanMessage(task)]}, context=runtime.context)
  except GraphInterrupt as exc:
      for item in exc.args[0]:
          runtime.context.interrupt_paths.setdefault(item.id, path)
      raise
  return <out["messages"] 最后一条的文本>
  ```
  - `path` 是从顶层 agent 到这个子 agent 的名字列表。用 `setdefault`：嵌套时最内层先记录，外层不覆盖。
  - 不给 `ainvoke` 传 `config`：checkpointer、命名空间、callbacks 都经运行上下文继承。每次委派输入只有一条新消息，子 agent 看不到上一次委派的对话。
  - 最后一条消息的 `content` 是内容块列表时，取其中文本块按顺序拼接；没有文本时返回空字符串。
- Produces（`harness.py`）：
  - `build_agent` 改为递归：内部函数按 `(配置, path, depth)` 构图，`depth` 从 0 起；`depth > MAX_DEPTH` → `BuildError("subagent nesting too deep")`（发布时已拦截，这里是兜底）。
  - 每个挂载：`get_agent`（已归档 → `BuildError("agent is archived or missing: <id>")`）、`get_version(固定的版本号)`，递归构出子图，再包成 `subagent_tool`。
  - 子图用 `create_agent(..., name=<子 agent 名>, context_schema=RunContext)`，**不传 `checkpointer`**。只有顶层图传。
  - 子 agent 有自己的整套 middleware（按它自己的配置）：自己的 `max_steps`、自己的审批规则、自己的 `ask_user`、自己的上下文压缩。`max_tokens_per_run` 只取顶层 agent 的，`RunContext.token_limit` 全树共用一个计数。
  - `approval_rules` 增加：`mount.require_approval` 为真 → `{subagent_tool_name(<名字>): {"allowed_decisions": TOOL_DECISIONS}}`。
  - 整棵树的模型客户端都登记到同一个 `BuiltAgent`，由它的 `aclose` 统一关闭；`catalog_hashes`、`secrets` 也合并整棵树的。
  - 子 agent 的 MCP 请求头用同一份 `forward` 解析（子 agent 继承父 run 的 context）。
  - 移除对 `subagents` 的 `BuildError`。

- [ ] **Step 1：写失败的测试**

`tests/agents/test_agent_config.py` 追加：
- `test_subagent_require_approval_defaults_false`；不含该键的旧配置能通过 `model_validate`。

`tests/runtime/test_subagents.py`（经运行 API 和进程内 `worker`；每个 agent 用各自的 `ScriptedChatModel` 脚本，`patch_provider` 的 builder 按 `model_id` 分发；脚本里的 tool call id 全局唯一；计数用 `mcp_server.calls`）：
- `test_delegation_returns_child_result`：父调 `agent__child(task="x")` → 子的最终回复成为该调用的 `ToolMessage` 内容；父的历史里没有子的中间消息。
- `test_child_sees_only_the_task`：子模型收到的消息只有它自己的 system prompt 和一条内容为 `x` 的用户消息；同一 run 里第二次委派时，子模型同样只看到新任务。
- `test_child_tool_approval_interrupts_top_level_run`（设计文档 6.10 的子 agent 审批测试）：子先调不需审批的 `add`，再调需审批的 `echo` → 顶层 run `interrupted`；待处理中断的 `agent_path == [<父名>, <子名>]`，`value.name == "mcp__<server>__echo"`；批准后 run `success`；`mcp_server.calls` 里 `add` 恰好一次、`echo` 恰好一次。
- `test_same_subagent_called_twice_in_one_step`（把 6.4 的验证样例固化成回归测试）：父在同一步里并行两次调用同一个子 agent（任务 `A` 和 `B`），两个子调用都在 `echo` 处中断 → 两个中断，ID 不同，`value.args` 分别对应 `A` 和 `B`；只批准 `A` → run 再次 `interrupted`，剩下的是 `B` 且 ID 不变，`echo` 只以 `A` 的参数执行过；再拒绝 `B` → `success`，父收到两个子结果；两次 `add`（审批前的工具）各只执行一次。
- `test_two_level_nesting`：父 → 中 → 叶，叶内审批 → `agent_path` 是三个名字；批准后逐层返回。
- `test_delegation_approval_is_independent_of_child_approval`：挂载 `require_approval: true`，子内部也有需审批的工具 → 先出现委派的中断（`value.name == "agent__<子名>"`，`agent_path == [<父名>]`），批准后出现子内部的中断（`agent_path` 两个名字），再批准后完成。拒绝委派时子 agent 完全不运行。
- `test_child_ask_user`：子 agent `ask_user: true` → 中断 `agent_path` 含子名；`respond` 后子继续。
- `test_child_inherits_forward_context`：子挂 `forward` 类型的 MCP server，run 带 `context` → MCP server 收到转发的请求头。
- `test_usage_includes_children`：父两次模型调用、子两次 → `runs.usage["input_tokens"] == 12`。
- `test_token_budget_is_shared_across_tree`：顶层 `max_tokens_per_run` 很小、子的很大 → 子里的模型调用被预算拦下。
- `test_child_max_steps_is_its_own`：子 `max_steps: 1` → 子以上限说明结束，父照常继续自己的步骤。
- `test_child_failure_becomes_tool_error`：子的模型抛异常 → 父收到 ``Tool `agent__<子名>` failed: …`` 的错误结果，run 不因此失败。
- `test_archived_subagent_fails_build`：发布父之后归档子 → run `error`，`error == "agent is archived or missing: <id>"`。
- `test_subgraph_events`：`stream_subgraphs: true` 且 `stream_mode: ["messages-tuple"]` → 事件名里出现 `messages|tools:…`，其元数据的 `lc_agent_name` 是子名；`stream_subgraphs: false` 时只有根级事件。
- `test_child_state_is_checkpointed_under_parent_thread`：中断时 `checkpoints` 表里该 `thread_id` 下有以 `tools:` 开头的 `checkpoint_ns`。
- `test_lost_run_resumes_child_from_its_checkpoint`：子执行完第一个工具、第二个工具阻塞时以 `lost` 取消；重新领取后完成 → 子的第一个工具只执行过一次。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime/test_subagents.py tests/agents/test_agent_config.py -q`
Expected: FAIL。

- [ ] **Step 3：实现**

- [ ] **Step 4：运行全量检查**，全部通过。

- [ ] **Step 5：Commit**

```bash
git add -A
git commit -m "feat(runtime): subagents as tools with shared checkpointer and nested approvals"
```

---

### Task 4：SDK 端到端、文档

建议模型：opus

**Files:**
- Create: `server/tests/runtime/test_sdk_hitl.py`
- Modify: `README.md`

**Interfaces:**
- Consumes: M3a 的 `llm` fixture、`live_app`、`worker`；本计划 Task 1 到 3。

- [ ] **Step 1：写测试**

`tests/runtime/test_sdk_hitl.py`（`langgraph_sdk.get_client`，模型走 `llm` fixture）：
- `test_approval_flow_with_sdk`：`runs.stream(..., stream_mode=["values", "updates"])` → 流里出现带 `__interrupt__` 的 `updates` 事件，`end` 的 `status == "interrupted"`；`threads.get_state()["interrupts"]` 给出 ID；`runs.stream(thread_id, assistant, command={"resume": {id: {"type": "approve"}}})` → 以 `success` 结束；`threads.get()["status"] == "idle"`。
- `test_subagent_approval_flow_with_sdk`：父委派给子，子内审批；`stream_subgraphs=True`；SDK 的 `threads.get_state()` 里中断的 `agent_path` 有两个名字；恢复后完成。
- `test_invalid_resume_is_a_client_error`：未知 ID → SDK 抛出状态码为 422 的错误。

- [ ] **Step 2：运行**

Run: `cd server && uv run pytest tests/runtime/test_sdk_hitl.py -q`
Expected: PASS。不通过说明前面的任务有缺陷，回到对应任务修。

- [ ] **Step 3：补 README**

在 “Running agents” 一节后加 “Human in the loop”，内容限于：
- 三种会暂停的情况：`require_approval` 匹配的工具、`ask_user`、带 `require_approval` 的子 agent 委派。
- 暂停后 run 是 `interrupted`，从 `GET /api/lg/threads/{id}/state` 读待处理项；每项有 `id`、`value`、`response_schema`、`agent_path`。
- 恢复：新建 run，`command.resume` 是“中断 ID → 应答”的对象，应答的四种形状各给一行示例；可以只答一部分。
- 恢复的 run 必须重新带 `context`。
- 在 `interrupted` 的 thread 上直接发新消息会放弃待处理项。

- [ ] **Step 4：手工冒烟**

起开发环境和服务。建一个挂了 MCP server、`require_approval: ["*"]` 的 agent，用 curl 跑一个会调工具的 run，确认流以 `interrupted` 结束 → 读 state 拿到 ID → 带 `command.resume` 再跑，确认工具被执行、run 成功。再建一个把它挂为子 agent 的父 agent，重复一遍，确认 `agent_path` 有两个名字。结束后 `down -v`。

- [ ] **Step 5：运行全量检查**，全部通过。

- [ ] **Step 6：Commit**

```bash
git add -A
git commit -m "test(runtime): HITL and subagent flows through langgraph-sdk; docs"
```

---

## 给 M4（UI 和 playground）的接口

| 用途 | 入口 |
|---|---|
| 对话与流式 | `/api/lg` 下的运行 API；现成的 `useStream` 可直接用，API key 放 `X-Api-Key`，或走 cookie 加 `X-Project-Id` |
| 待审批项 | `GET /api/lg/threads/{id}/state` 的 `interrupts`；`value.name == "ask_user"` 是提问，`value.name` 以 `agent__` 开头是委派审批，其余是工具审批；`agent_path` 显示“谁在请求”；`response_schema` 决定可选的应答 |
| 作答 | `POST /api/lg/threads/{id}/runs/stream`，`command.resume` |
| 子 agent 的输出 | `stream_subgraphs: true`，事件名 `messages|tools:<id>`，元数据 `lc_agent_name` |
| run 列表 | `GET /api/v1/runs`（状态、起止时间、`usage`、`error`） |
| 历史会话 | `GET /api/v1/threads` |
| 工具名是否可用 | `runtime.tools.mcp_tool_name` 的规则（返回 `None` 的工具不会被挂载，UI 可据此标注） |

## 遗留事项对照

M2、M1 的遗留事项已在 M3a 的对照表里逐条处理。本计划补充一条：

| 条目 | 处理 |
|---|---|
| 归档语义：旧 agent 版本固定了已归档的子 agent | 纳入。与其他资源一致：拒绝运行，`agent is archived or missing: <id>`（Task 3）。`agents.service.load_agent_version` 仍能读到已归档 agent 的版本，供发布时的引用检查使用，运行时不走它 |

## 本计划相对设计文档的取舍（需产品负责人知悉）

1. **同一步内并行调用同一子 agent：保持并行。** 6.4 要求的验证通过（见“已验证的库行为”），不需要退化成串行。前提是子图不带自己的 checkpointer，这已写进 Global Constraints，并有回归测试守着。
2. **可以只答一部分中断**（6.7 写的是“全部答完才继续”）。已作答的那些各自继续，run 带着剩下的再次进入 `interrupted`。父 agent 的那一步仍然要等它发起的全部调用都有结果才往下走，这一点与设计一致。
3. **在 `interrupted` 的 thread 上发普通消息是允许的**，含义是放弃待处理项；被放弃的工具调用在历史里记为未完成。这与 LangGraph Server 的行为一致，也避免了“排在后面的普通 run 与恢复 run 互相等待”的死锁。
4. **恢复请求只接受“中断 ID → 应答”的对象**，不接受 LangGraph Server 也支持的裸值形式。应答在入队前用中断自带的 JSON Schema 校验，不合格直接 422。库文档提示：一批应答里有一个不合格时，其余的工具可能已经执行却仍显示待处理；事前校验把这个风险挡在门外。
5. **`agent_path` 是平台加在中断对象上的字段**，LangGraph Server 的中断没有它。它与 `id`、`value` 平级，不认识它的客户端会忽略。子图命名空间里的流事件不带这个字段，只有根级事件和 thread 状态里有。
6. **工具审批允许批准、改参数、拒绝；`ask_user` 只允许作答；委派审批与工具审批相同**（改参数即改写任务描述）。
7. **新增配置项 `subagents[].require_approval`**（默认 false）：6.4 提到可以对委派动作本身配置审批，但 6.1 的配置结构里没有对应字段。
8. **限额在子 agent 树里的含义**：`max_steps` 各 agent 各算各的（每次委派重新计数）；`max_tokens_per_run` 只取顶层 agent 的，整棵树共用。
9. **子 agent 出错不会让 run 失败**：父 agent 收到一条错误结果，自行决定怎么办。子 agent 里的中断、取消不受这条影响。
10. **已归档的子 agent 让父 agent 无法运行**，即使父版本固定了它的某个旧版本。归档的含义统一为“停止使用”。

## 已知上限

- 被放弃的中断（见取舍 3）在 checkpoint 表里留下子 agent 命名空间下的孤儿状态，不会被清理；占空间但不影响行为。清理留给以后的 thread 删除功能。
- 中断来自哪个子 agent 是靠 worker 进程内的记录（`RunContext.interrupt_paths`）在每次 run 结束时写进 `threads.interrupts` 的。它依赖 `GraphInterrupt.args[0]` 这个结构（langgraph 1.2.25 实测）；升级 langgraph 后由 `test_two_level_nesting` 等测试把关。
- 恢复 run 在工具执行中途崩溃时，该工具可能被执行两次，与 M3a 的至少一次语义相同；已被消费的应答不会被重放。
- 中断没有超时：一直没人作答的 thread 永远停在 `interrupted`。通知（邮件、IM、webhook）第一阶段不做。
- 待处理中断的 `value` 里有工具参数的明文，存在 `threads.interrupts` 里且不加密。工具参数是模型生成的，不含转发凭据。
