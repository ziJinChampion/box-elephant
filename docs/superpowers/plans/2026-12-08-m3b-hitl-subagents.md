# Box Elephant M3b：人工审批、向用户提问、子 agent Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 M3a 的运行时上加入人工参与：需要审批的工具在执行前暂停，agent 可以用 `ask_user` 向用户提问，agent 可以把任务委派给子 agent（最多两层），子 agent 内部同样可以审批和提问；暂停的 run 进入 `interrupted`，用带 `command.resume` 的新 run 按中断 ID 作答后继续。

**Architecture:** 审批和提问都用 LangChain 自带的 `HumanInTheLoopMiddleware`（`per_call` 模式）：每个受控的工具调用各自产生一个带 ID 和应答 schema 的中断。子 agent 是父 agent 的一个工具，工具内部调用子图；子图不带自己的 checkpointer，继承父图的，状态落在父 thread 之下按工具调用区分的命名空间里。待处理的中断存在 `threads.interrupts`，恢复请求在入队前按 ID 和 schema 校验，worker 再按图的实际状态过滤一次。本计划不新增表，不需要迁移（`threads.interrupts`、两个 `interrupted` 状态、`RunSpec.command`、`runs.kwargs["command"]` 在 M3a 已建好）。

**Tech Stack:** 在 M3a 基础上新增 jsonschema（已是传递依赖，4.26.0，转为直接依赖）。

**Spec:** `docs/superpowers/specs/2026-12-07-box-elephant-design.md`（本计划实现 6.4 的子 agent 部分、6.7、6.3 中“中断即清空 context、恢复需重传、子 agent 继承 context”、6.10 的子 agent 审批测试）。前置计划：`2026-12-08-m3a-runtime-core.md`，已实现并合并。M3a 的遗留事项在 `2026-12-09-m3a-followups.md`，本计划末尾逐条对照。

**修订说明（M3a 合并后）：** 本计划最初写于 M3a 实现之前。这一版按 M3a 的实际代码核对了每个接口、文件名、fixture 名和错误文案，纳入了 M3a 遗留事项里“M3b 必须知道”的四条，并补了一轮实测（见下一节第 12 到 17 条）。M3a 计划里“`worker.execute` 第 3 步 / 第 5 步”的说法对应到实际代码是：起点判断在 `worker._stream`，结果判定在 `worker.execute` 的异常分支和 `worker._settle`。下文一律用函数名。

## 已验证的库行为（写计划前用最小样例实测）

版本同 M3a：langchain 1.5.2、langgraph 1.2.25、langgraph-checkpoint-postgres 3.2.1、langgraph-prebuilt 1.1.3。样例在仓库外运行，已删除。

**设计文档 6.4 要求的验证，结论：通过，同一步内对同一子 agent 的并行调用不需要改成串行。** 样例：顶层 agent 在同一步里并行调用子 agent `mid` 两次；每个 `mid` 又在同一步里并行调用子 agent `leaf` 两次；每个 `leaf` 先执行一个不需审批的工具，再调用需要审批的工具。子图都不传 `checkpointer`，顶层用 `AsyncPostgresSaver`。结果：

1. 产生 4 个中断，ID 互不相同。checkpoint 命名空间是 `tools:<父任务 id>|tools:<子任务 id>`，每个并行调用一个，互不冲突。
2. 用**重新构造的图对象**（模拟另一个 worker）发 `Command(resume={id: 决定})`，一次只答其中 3 个：这 3 个各自继续执行，第 4 个仍然待处理且 ID 不变；再答第 4 个后顶层正常结束。
3. 审批之前已执行过的工具在整个过程中各只执行了一次。
4. **子图传 `checkpointer=True` 会失败**：两个并行调用落到同一个命名空间 `tools`，其中一个的状态被另一个覆盖。所以子图必须不传 checkpointer。
5. 子图里的中断以 `GraphInterrupt` 异常的形式穿过我们的工具函数向上传播，`exc.args[0]` 是 `Interrupt` 序列；工具函数可以借此记下“这个中断 ID 来自哪条子 agent 路径”，再原样抛出。
6. `per_call` 模式的中断值是 `{"type": "tool_approval", "tool_call_id", "name", "args", "description"}`，中断对象另带 `response_schema`（JSON Schema）。应答不符合 schema 时 LangGraph 抛 `ValidationError` 且不保存任何东西，中断仍待处理。
7. **（合并前审查更正）** `Command(resume=dict)` 只有在字典的每个键都是 xxh3-128 十六进制摘要（即中断 ID 的形状）时，才被当成“中断 ID → 应答”的映射（langgraph 1.2.25 `pregel/_loop.py` 约 1062–1088 行）。键都是真实 ID 时，未知的或已被消费的 ID 只是匹配不上，剩下的中断照常再问一次，不会被错配；只有键不是这种形状的字典，才会被整个当成应答值交给唯一待处理的那个中断（`test_stale_id_is_not_handed_to_the_one_pending` 覆盖）。原先“未知 ID 会被当成唯一待处理中断的应答”的说法只对后一种情况成立。ID 仍须在入队前校验；worker 交给图之前按图的实际状态再过滤一次仍然正确且必要：它不依赖 LangGraph 对键形状的判断，应答都已被消费时还要据此改为接着跑或跳过（见第 14 条）。
8. `interrupt_on={"ask_user": {"allowed_decisions": ["respond"]}}` 时，应答 `{"type": "respond", "message": "…"}` 直接成为该工具调用的结果，工具函数本身不执行。
9. `edit` 应答的 schema 把工具名固定为原工具，参数按工具自己的 schema 校验；执行结果前会加一段“审阅者改过参数”的说明给模型。
10. thread 上有待处理中断时送普通输入（不是 resume），LangGraph 丢弃挂起的任务，中断随之消失；M3a 的 `DanglingToolCallsMiddleware` 会把那个 tool call 补成错误结果。
11. 传给顶层图的 `context` 不会自动传给工具里调用的子图，需要 `child.ainvoke(..., context=runtime.context)` 显式传；`callbacks`（用量统计）和流式事件会自动贯穿到子图，子图事件的命名空间非空，消息元数据里的 `lc_agent_name` 是子 agent 的名字。

**修订时补充的实测**（M3a 合并后；父 agent 同一步并行委派同一子 agent 两次，子 agent 内有需审批的工具，父子都带 M3a 的 `ToolErrorMiddleware`，用内存 checkpointer，模型用仓库里的 `ScriptedChatModel`）：

12. `ToolErrorMiddleware` 对 `GraphBubbleUp`（`GraphInterrupt` 的基类）原样抛出，子图的中断不会被它变成工具错误。`HumanInTheLoopMiddleware` 的文档要求它排在错误处理类 middleware **之前**，且排在它之前的 middleware 不能在 `wrap_tool_call` 里有副作用（恢复时会重跑到暂停点）。M3a 排在前面的四个 middleware 都不实现 `wrap_tool_call`，满足要求。
13. 父图的 `aget_state(config)`（不带 `subgraphs`）的 `tasks[].interrupts` 已经包含子图里产生的中断，且只列出所在任务还没跑完的中断（任务已有结果的不再出现）；`state.next` 每个挂起的任务一个 `"tools"`。传给图的 `context` 对象按引用传到工具里，工具里对 `interrupt_paths` 的写入在图外可见。
14. **只答一部分的恢复不会产生新的顶层 checkpoint**：父那一步没走完，应答只作为挂起写入保存，`state.metadata["be_run_id"]` 仍是上一个 run 的 ID。所以 M3a“`be_run_id` 等于本 run 即已开始”的判断对恢复 run 不成立；若按“还没开始”把整份 `resume` 重发，已消费的 ID 按第 7 条只是匹配不上，不会被错配给剩下的中断（这里原先写的“会被错配”已在合并前审查中更正），但起点判断不能依赖 `be_run_id` 这一点不变。恢复 run 的起点改为“只发仍待处理的那部分”，不看 `be_run_id`（Task 2）。
15. 对停在中断上的 thread 用新构造的图 `astream(None, config)`：挂起的任务各自重跑到暂停点并再次中断，中断 ID 不变，没有工具被执行，`interrupt_paths` 被重新填好。对已经跑完的 thread 发 `Command(resume={旧 id: …})` 不报错也不执行任何东西。
16. 根命名空间的流里，每个中断各产生一条带 `__interrupt__` 的 `updates` 和 `values` 事件（不是合成一条）；子图命名空间里也各有一条。
17. 用 `jsonschema.validate` 对照中断的 `response_schema`：`{"type": "approve"}` 通过；对工具审批答 `respond`、`edit` 换工具名、`edit` 参数类型不对、缺 `type` 都被拒绝。`create_agent(name=…)` 设的名字在 `graph.with_config(...)` 之后仍可从 `graph.name` 读到。

读源码确认、未单独实测：`ModelCallLimitMiddleware` 的 run 级计数是不写 checkpoint 的 `UntrackedValue`，每次调用图（包括每次恢复、每次崩溃重试）从零开始。

## Global Constraints

- M3a 计划的 Global Constraints 全部继续适用。
- **子图的 `checkpointer` 参数永远不传。**（见上面第 4 条。）
- 中断只通过 `HumanInTheLoopMiddleware(interrupt_mode="per_call")` 产生。平台代码不直接调用 `interrupt()`，这样每个中断都带 `response_schema`，入队前可以统一校验。
- 恢复请求必须在 API 层校验完（ID 属于该 thread 的待处理集合，应答符合该中断的 `response_schema`）才能入队。不得把未经校验的 resume 交给图。
- **worker 交给图的 `resume` 只含图状态里此刻仍待处理的 ID。** 这条对首次尝试和重试都成立（见第 7、14 条）。
- **worker 侧对 `runs` 和 `threads.interrupts` 的每一次写入都以 `queue._owned(run)` 为条件**（`worker_id`、`status = 'running'`、`attempts` 三项都对得上）。恢复 run 走和普通 run 相同的 `claim → execute → finish / release` 路径，不新增绕开它的写入口。
- 审批规则在构图时展开成确定的工具名集合。同一个 agent 版本、同一份工具目录下，哪些工具需要审批不随运行变化（`HumanInTheLoopMiddleware` 要求恢复时判断结果与暂停时一致）。
- run 一旦离开 `pending / running`（包括进入 `interrupted`），`context_enc` 即清空；恢复用的新 run 必须自带 `context`，不得从之前的 run 读取。

### 模型分配

四个 Task 都用 opus 实现。审查一律用 opus。

## Review Focus

1. **恢复请求的 ID 不对**：含不属于该 thread 的 ID、`resume` 不是对象、是空对象、该 thread 根本没在等待 → 422 或 409，run 不入队（Task 2）。
2. **应答类型或内容不被该中断允许**：对工具审批答 `respond`、对 `ask_user` 答 `approve`、`edit` 改了工具名、`edit` 的参数类型不对 → 422，不执行任何工具（Task 2）。
3. **同一个恢复请求提交两次**（双击）：第二次得到 409（thread 正忙或已不在等待）或 422（ID 已不在待处理集合），同一个工具不会因此执行两次（Task 2）。
4. **恢复时没有重传 context，而 agent 的 MCP server 需要转发凭据**：run 以 `error` 结束且信息是 `missing context key: <key>`；thread 仍是 `interrupted`，待处理中断原样保留，补上 context 后可以再次恢复（Task 2）。
5. **审批模式什么都没匹配到，或白名单里的工具已不在目录里**：`require_approval: ["delete_*"]` 而目录里没有这样的工具 → 正常运行、不产生中断；模式对不带前缀的工具名做区分大小写的匹配（Task 1）。
6. **恢复 run 被重试时，已消费的应答不得落到别的中断头上**：两个待处理中断只答了一个，这次尝试在记账前丢失 → 重试不执行未被批准的那个工具，它仍待处理且 ID 不变（Task 2）。

---

## File Structure

```
server/src/box_elephant/
├── agents/schemas.py         SubagentMount 增加 require_approval
└── runtime/
    ├── context.py            新建：RunContext（从 harness.py 移来的叶子模块）
    ├── tools.py              恢复 ToolRuntime[RunContext, Any]；新增 ask_user、subagent_tool
    ├── harness.py            审批规则、HITL middleware、子 agent 递归构图；移除 M3a 的功能拒绝
    ├── queue.py              create_run 校验 resume；finish 写 threads.interrupts；_settle_thread 看中断列表
    ├── worker.py             _stream 的恢复起点；_settle 按图状态判定 interrupted；pending_interrupts
    ├── events.py             jsonable：根级事件里的中断带 agent_path，非有限浮点数转 null
    ├── schemas.py            ThreadOut 的中断字段
    └── routes.py             接受 command.resume；thread 状态里的中断

server/tests/
├── mcp_fixture.py            记录工具调用
├── conftest.py               每个测试后清空调用记录
└── runtime/
    ├── test_approval.py          Task 1：直接驱动图
    ├── test_interrupt_flow.py    Task 2：经 API 和 worker
    ├── test_subagents.py         Task 3
    └── test_sdk_hitl.py          Task 4
```

---

### Task 1：`RunContext` 移到叶子模块；工具审批与 `ask_user`（harness 层）

建议模型：opus

**Files:**
- Create: `server/src/box_elephant/runtime/context.py`
- Modify: `server/src/box_elephant/runtime/{tools,harness}.py`
- Modify: `server/tests/runtime/test_harness.py`（`test_unavailable_features_are_refused` 的参数只留 `"subagents"`）
- Modify: `server/tests/runtime/test_worker.py`（`RunContext` 的导入路径）
- Modify: `server/tests/mcp_fixture.py`、`server/tests/conftest.py`
- Create: `server/tests/runtime/test_approval.py`

**Interfaces:**
- Consumes: M3a 的 `build_agent`、`mcp_tools`、`mcp_tool_name`、`get_checkpointer`；测试用 `tests/runtime/test_harness.py` 里现成的 `_env`、`_mcp`、`_agent`、`_build`、`_config`、`_run`、`_bound`、`_tool_messages`、`_call`、`_reply`（M3a 的 `test_worker.py` 就是这样从它导入的）。
- Produces（`runtime/context.py`，M3a 遗留“M3b 必须知道”第 1 条）：`RunContext` 原样移入，字段和 `tokens_used()` 不变。这个模块只导入 `tenancy.scope.Scope` 和 `langchain_core`，不导入 `runtime` 下的任何模块。
  - `harness.py` 改为 `from box_elephant.runtime.context import RunContext`，不保留别名式的再导出；`worker.py`、测试里用到 `RunContext` 的地方都改成从 `runtime.context` 导入。
  - `tools.py` 的 `read_skill_file` 把 `runtime: ToolRuntime[Any, Any]` 改回 `ToolRuntime[RunContext, Any]`，删掉解释循环导入的那段注释和函数体里的 `scope: Scope = …` 类型补注。
  - 放在 Task 1 开头而不是 Task 3：Task 1 本来就要同时改 `tools.py` 和 `harness.py`，Task 2 的 worker 已经要读 `context.interrupt_paths`，早移早省一次冲突。
- Produces（`tests/mcp_fixture.py`）：`McpFixture.calls: list[tuple[str, dict[str, Any]]]`，按到达顺序记录每次工具调用的原始工具名和参数。实现方式：`echo`、`add` 改成 `start()` 里注册的、往 `self.calls` 追加的闭包（模块级的 `echo` / `add` 若别处没有引用就删掉）。`mcp_server` 是 session 级 fixture，所以清空放在 `conftest._cleanup` 里：测试用到了 `mcp_server` 就在结束时 `calls.clear()`。需要“卡住某次工具调用”的测试继续用 `tests/runtime/test_worker.py` 的 `Gate`。
- Produces（`tools.py`）：
  ```python
  ASK_USER = "ask_user"
  def ask_user_tool() -> BaseTool        # ask_user(question: str) -> str；函数体永远不会被执行，直接 raise
  ```
  工具描述写明：向用户提一个问题并等待回答；只在缺少继续所必需的信息时使用。
- Produces（`harness.py`）：
  ```python
  TOOL_DECISIONS: list[DecisionType] = ["approve", "edit", "reject"]

  def approval_rules(server: McpServer, mount: McpMount, tools: Sequence[BaseTool]) -> dict[str, InterruptOnConfig]
  ```
  `DecisionType` 从 `langchain.agents.middleware.human_in_the_loop` 导入（包的 `__init__` 只导出 `HumanInTheLoopMiddleware` 和 `InterruptOnConfig`）。
  - `tools` 就是 `mcp_tools(server, mount, headers)` 的返回值，在 `build_agent` 现有的挂载循环里紧接着调用。白名单和工具名规则已经由 `mcp_tools` 过滤过，这里不再写第二遍：对每个工具，去掉前缀 `mcp__<server.name>__` 得到原始工具名，只要 `fnmatch.fnmatchcase` 匹配 `mount.require_approval` 中任一模式，就加入 `{<带前缀的名字>: {"allowed_decisions": TOOL_DECISIONS}}`。
  - `config.ask_user` 为真时，`build_agent` 另加 `{ASK_USER: {"allowed_decisions": ["respond"]}}`，并把 `ask_user_tool()` 加进工具列表。
  - 规则非空时，在 middleware 列表里 `TokenBudgetMiddleware` 之后、`ToolErrorMiddleware` 之前插入 `HumanInTheLoopMiddleware(interrupt_on=<规则>, interrupt_mode="per_call")`（顺序要求见“已验证的库行为”第 12 条）。规则为空时不加这个 middleware。
  - `_unavailable()` 里去掉 `ask_user` 和 `require_approval` 两项，只剩 `subagents`（文案 `this agent uses features that are not available yet: subagents` 保留到 Task 3）。

- [ ] **Step 1：移动 `RunContext`，单独提交**

只做上面 `runtime/context.py` 那一条。不加新测试：`test_activate_skill_and_read_file`（运行时注入仍然生效）、`test_subgraph_events_are_filtered_by_flag`（手工构造 `RunContext`）和 mypy 已经守着这次移动。

运行全量检查（M3a 计划 Global Constraints 里的那条命令）。
Expected: 全部通过；`tools.py` 里不再出现 `ToolRuntime[Any, Any]`。

```bash
git add -A
git commit -m "refactor(runtime): move RunContext to a leaf module"
```

- [ ] **Step 2：写失败的测试**

`tests/runtime/test_approval.py`（`_build` 后直接 `built.graph.ainvoke(..., context=built.context)`；工具是否执行、执行了几次、收到什么参数都看 `mcp_server.calls`；`_mcp` 默认把 server 命名为 `srv`，所以带前缀的名字是 `mcp__srv__echo`）：
- `test_gated_tool_pauses_before_running`：`require_approval: ["echo"]`，模型调用 `echo` → `aget_state` 有一个中断，值的 `type == "tool_approval"`、`name == "mcp__srv__echo"`、`args` 正确；`mcp_server.calls` 为空。
- `test_approve_runs_the_tool`：`Command(resume={id: {"type": "approve"}})` → 工具执行一次，运行结束。
- `test_reject_skips_the_tool`：`{"type": "reject", "message": "no"}` → 工具没执行，历史里该调用的 `ToolMessage.status == "error"` 且内容含 `no`，模型被再次调用。
- `test_edit_runs_with_edited_args`：`{"type": "edit", "edited_action": {"name": "mcp__srv__echo", "args": {"text": "edited"}}}` → 工具收到的参数是 `edited`。
- `test_edit_cannot_switch_tool`：`edited_action.name` 换成 `mcp__srv__add` → `ValidationError`，中断仍待处理，没有工具执行。
- `test_patterns`（参数化）：`["ec*"]` 匹配 `echo` 不匹配 `add`；`["*"]` 两个都匹配；`["ECHO"]` 不匹配；`["delete_*"]` 都不匹配且运行中不产生中断；模式里写带前缀的名字 `["mcp__*"]` 不匹配（Review Focus 第 5 条）。
- `test_whitelisted_out_tool_gets_no_rule`：`tools: ["add"]` 且 `require_approval: ["*"]` → 规则里只有 `mcp__srv__add`。
- `test_ungated_tool_in_same_step_runs_once`：同一步里并行调用需审批的 `echo` 和不需审批的 `add` → 暂停时 `add` 已执行一次；批准后 `add` 没有再执行。
- `test_two_gated_calls_are_answered_independently`：同一步里两次 `echo` → 两个中断、ID 不同；只答第一个 → 它执行，第二个仍待处理且 ID 不变；再答第二个 → 结束。
- `test_ask_user_roundtrip`：`ask_user: true`，模型调用 `ask_user(question="color?")` → 中断值 `name == "ask_user"`、`args == {"question": "color?"}`；答 `{"type": "respond", "message": "blue"}` → 模型下一次收到的历史里该调用的结果是 `blue`。
- `test_ask_user_only_allows_respond`：答 `{"type": "approve"}` → `ValidationError`，中断仍在。
- `test_ask_user_disabled_means_no_tool`：`ask_user: false` → `_bound(env)` 里没有 `ask_user`。
- `test_no_rules_means_no_hitl_middleware`：没有任何审批规则时，图的节点名里没有 `HumanInTheLoopMiddleware`。
- `test_interrupt_carries_response_schema`：中断对象的 `response_schema` 是字典，对 `{"type": "approve"}` 用 `jsonschema.validate` 通过，对 `{"type": "respond", "message": "x"}` 不通过。

- [ ] **Step 3：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime/test_approval.py -q`
Expected: FAIL（M3a 的 `BuildError` 拒绝这些配置）。

- [ ] **Step 4：实现**（`uv add jsonschema`）

- [ ] **Step 5：运行全量检查**，全部通过。

- [ ] **Step 6：Commit**

```bash
git add -A
git commit -m "feat(runtime): tool approval and ask_user via per-call interrupts"
```

---

### Task 2：中断与恢复贯通队列、worker、API

建议模型：opus

**Files:**
- Modify: `server/src/box_elephant/runtime/{queue,worker,events,schemas,routes}.py`
- Modify: `server/tests/runtime/test_run_api.py`、`test_events.py`、`test_queue.py`、`test_worker.py`
- Create: `server/tests/runtime/test_interrupt_flow.py`

**Interfaces:**
- Consumes: Task 1、M3a 的全部运行时接口。M3a 已经备好的部分不用再建：`threads.interrupts` 列（JSONB 数组）、`queue._SETTLED["interrupted"]`、`RunSpec.command`、`runs.kwargs` 的形状 `{"input": …, "command": …}`（普通输入的 run 里 `command` 键存在、值为 `None`）、`schemas.RunCreate.command`、`ThreadOut.interrupts`、`ThreadStateOut.next / tasks / interrupts`。
- Produces（`threads.interrupts` 里每个元素的形状，也是对外的 `Interrupt` 对象）：
  ```python
  {"id": str, "value": dict, "response_schema": dict, "task_id": str, "agent_path": list[str],
   "agent_version": int}
  ```
  `agent_path` 从顶层 agent 的名字开始，到发起中断的 agent 为止；本任务内恒为 `[<顶层 agent 名>]`，Task 3 填入子 agent 路径。`agent_version` 是发起该中断的 run 所用的 agent 版本（合并前审查补入，见下面“恢复固定在暂停时的版本”）。
- Produces（`events.py`，M3a 遗留“M3b 必须知道”第 2 条及暂缓项“`json.dumps` 遇 NaN”）：
  ```python
  def jsonable(obj: Any, *, interrupt_paths: Mapping[str, list[str]] | None = None, root: str | None = None) -> Any
  async def EventWriter.write(self, event: str, data: Any, *,
                              interrupt_paths: Mapping[str, list[str]] | None = None, root: str | None = None) -> None
  ```
  - 两个参数都给出时，序列化 `Interrupt` 对象多带一个 `agent_path` 键，值是 `interrupt_paths.get(obj.id, [root])`；参数要一路带进递归。`write` 原样转给 `jsonable`。
  - 现有行为不变并补上测试：`response_schema` 为空（`None` 或 `{}`）时省略该键，非空时保留；不认识的对象走 `str()`。
  - 新增一条：`float` 且不是有限数（NaN、±Infinity）→ `None`。工具参数由模型生成，`json.loads` 会接受 `NaN`，而中断的 `value.args` 要写进事件流和 JSONB，两处都不接受它。这样 `jsonable` 的输出保证能被 `json.dumps` 和 JSONB 接受，`EventWriter.write` 里 `json.dumps` 不需要再包 `try`。
- Produces（`queue.py`）：
  ```python
  def validate_resume(interrupts: Sequence[Mapping[str, Any]], resume: object) -> dict[str, Any]
  async def finish(run, status, *, error, usage, catalog_hashes,
                   interrupts: list[dict[str, Any]] | None = None) -> bool
  ```
  - `validate_resume`（第一个参数是 `thread.interrupts`；违反时抛 `Invalid`，`detail` 如括号内）：`resume` 必须是非空对象（`resume must be an object keyed by interrupt id`）；每个键都在待处理中断的 ID 里（`unknown interrupt id: <id>`）；每个值用 `jsonschema.validate` 对照该中断的 `response_schema`（`invalid decision for interrupt <id>: <校验信息的第一行，截断到 200 个字符>`）。返回校验过的映射。只答一部分是允许的。
  - `create_run` 增加的规则（在锁住 thread、数完 `ACTIVE` 的 run 之后，现有的“绑定了别的 agent”检查之后）：
    - `spec.command` 非空（恢复）：thread 上有 `ACTIVE` 的 run → `Conflict("thread is busy")`，不论 `multitask_strategy`；`thread.status != "interrupted"` → `Conflict("thread is not interrupted")`；然后 `validate_resume(thread.interrupts, spec.command["resume"])`。存入 `kwargs` 的是 `{"input": None, "command": {"resume": <校验过的映射>}}`。
    - **恢复固定在暂停时的版本**（合并前审查补入，安全相关）：恢复 run 的 agent 版本取 `threads.interrupts` 里记录的 `agent_version`，不取 agent 的当前版本；请求里显式给了别的版本 → `Conflict("thread is interrupted at agent version <N>")`，不建 run。否则审阅者拒绝了某个工具之后，有人发布了不再拦截该工具的新版本，恢复 run 落到新版本上，`HumanInTheLoopMiddleware` 恢复时发现该工具已不受控就会直接执行它（`human_in_the_loop.py` 约 742 行；新版本完全没有审批规则时连这个 middleware 都没有）。这条检查放在 thread 锁内，与其余恢复检查一致；路由层对没给版本的恢复请求传 `agent_version=None`。版本记在每个中断上，而不是取“最近一个 run 的版本”：在更新版本上构图失败的普通 run 不碰 `threads.interrupts`，这时最近一个 run 的版本就不是暂停时的版本。子 agent 的版本在发布时固定，构图时遇到未固定的子 agent 直接 `BuildError("subagent version not pinned: <id>")`，不回落到子 agent 的当前版本，否则同样会绕开这条约束。
    - `spec.command` 为空（普通输入）：thread 即使处于 `interrupted` 也照常接受。这次 run 会放弃待处理的中断。
    - `RunSpec.command` 上的注释 `None until M3b` 改成说明它的形状。
  - `_settle_thread`（`finish`、`request_cancel` 取消排队中的 run、`sweep` 判死三处共用）的判定改为三段：还有 `ACTIVE` 的 run → `busy`；否则 `jsonb_array_length(threads.interrupts) > 0` → `interrupted`；否则按 `_SETTLED[run_status]`。规则放在这里而不是 `finish` 里，是因为排队中被取消的恢复 run、被清扫判死的恢复 run 也必须让 thread 留在 `interrupted`。
  - `finish` 的 `interrupts`（M3a 遗留“M3b 必须知道”第 3 条）：`None` 表示不动 `threads.interrupts`；给出列表则整体覆盖。**写入顺序固定为**：锁 thread → 以 `_owned(run)` 为条件更新 run 行 → 没有命中就直接返回 `False`，此时 `threads.interrupts` 和 thread 状态都不得被碰 → 命中后才写 `threads.interrupts` → 最后 `_settle_thread`。全部在同一个事务里。
  - 覆盖时保留已知的 `agent_path` 和 `agent_version`：同一个 ID 若已在旧列表里，新条目沿用旧条目的这两个值；新 ID 的 `agent_version` 取本 run 的版本。一个中断的发起路径不会变；而一次尝试若在挂起的子 agent 调用重跑到暂停点之前就被取消或超时，进程内的 `interrupt_paths` 里还没有它，不能让默认值 `[<顶层 agent 名>]` 盖掉正确的路径。
  - `release`（优雅停机）、`heartbeat`、`sweep` 都不写 `threads.interrupts`。`heartbeat` 的签名（`(run_id, attempt)` 对）不变，worker 侧不需要为恢复 run 做任何特殊处理。
- Produces（`worker.py`）：
  ```python
  def pending_interrupts(tasks: Sequence[PregelTask], paths: Mapping[str, list[str]], root: str) -> list[dict[str, Any]]
  ```
  把 `StateSnapshot.tasks` 里每个任务的 `interrupts` 展平成上面的形状（`value`、`response_schema` 经 `events.jsonable`）；`agent_path` 取 `paths.get(id, [root])`。放在 `worker.py` 而不是 `queue.py`：`queue.py` 至今不依赖 langgraph 的类型，保持这样。`root` 取 `built.graph.name`（`create_agent(name=agent.name)` 设的，见“已验证的库行为”第 17 条）。
  - `_stream` 的起点判断。记 `resume = (run.kwargs.get("command") or {}).get("resume")`：
    - `resume` 为空（普通输入的 run）：M3a 的逻辑原样保留。
    - `resume` 非空（恢复 run）：**不看 `be_run_id`**（见“已验证的库行为”第 14 条）。取 `state` 里仍待处理的中断 ID 集合，`answers` 是 `resume` 中 ID 在这个集合里的部分。
      - `answers` 非空 → 输入是 `Command(resume=answers)`。
      - `answers` 为空且 `state.next` 非空 → 输入是 `None`（应答都已被之前的尝试消费，接着跑）。
      - `answers` 为空且 `state.next` 为空 → 跳过执行。
    - 重试时补发 `values` 快照的条件不变（`be_run_id` 等于本 run）。恢复 run 在父那一步走完之前被重试时因此不补发，列入“已知上限”。
    - 根命名空间（`ns == ()`）的事件写入时带上 `interrupt_paths=built.context.interrupt_paths, root=built.graph.name`；子图命名空间的事件不带。
  - `_settle` 的结果判定：`built` 不为空、`status` 不为空（不是 `lost`）、不是 `release` 时，先读 `state = await built.graph.aget_state({"configurable": {"thread_id": str(run.thread_id)}})`，`pending = pending_interrupts(state.tasks, …)`。
    - `status == "success"` 且 `pending` 非空 → 状态改为 `interrupted`。
    - `error`、`cancelled`、`timeout` 的判定不变，但同样把 `pending` 传给 `finish`，所以失败的恢复不会丢掉仍待处理的中断，放弃了中断的普通 run 也会把列表清空。
    - 读状态本身失败时：`status == "success"` 的不结算，让异常抛出（run 留给清扫重试，重试按上面的起点规则不会重复执行工具）；其他状态按 `interrupts=None` 照常结算并记一条 warning，保住错误信息。
  - 构图阶段就失败（`BuildError`、context 解密失败）时 `built` 为空、读不到图状态：`finish(..., interrupts=None)`，thread 的中断原样保留，thread 状态经 `_settle_thread` 仍是 `interrupted`。同一分支里顺手补一条服务端日志（M3a 暂缓项）：`logger.warning("run %s could not be built: %s", run.id, <BuildError 的信息；解密失败只记类名>)`。
  - `execute` 的 `finally` 上那条 `ponytail:` 注释描述不准确（M3a 暂缓项），本任务既然改 `_settle` 就一并改准：二次取消会让 `_settle` 脱离等待继续跑完，`stop()` 可能先返回；本任务给 `_settle` 加了一次读状态，这个窗口略有变长。行为不改。
- Produces（`schemas.py` / `routes.py`）：
  - `_run_spec`：删掉 `if body.command is not None: raise Invalid("unsupported field: command")`，并删掉 `_UNSUPPORTED_RUN_FIELDS` 里的 `"command"` 条目（它一直是死代码：`command` 是 `RunCreate` 的声明字段，不会出现在 `model_extra` 里；M3a 暂缓项）。
  - `input` 和 `command` 必须恰好给一个（按是否为 `None` 判断；`provide exactly one of input and command`）。给了 `command` 时不调 `_check_input`。
  - `command` 的形状检查（新函数 `_check_command`）：必须是对象（`command must be an object`）；`resume` 以外的键 → `unsupported field: command.<键>`（`goto`、`update` 等）；没有 `resume` 键 → `command.resume is required`。`resume` 的内容不在这里校验，留给 `create_run` 锁住 thread 之后做。
  - `ThreadOut.of` 填 `interrupts`：按 `task_id` 分组的 `{<task_id>: [Interrupt, …]}`。`GET /threads/{id}` 和 `threads/search` 都经它输出。
  - `get_thread_state`：`interrupts` 是全部待处理中断的数组；`tasks` 每个 `task_id` 一项：`{"id": <task_id>, "name": "tools", "error": null, "interrupts": [...], "checkpoint": null, "state": null, "result": null}`；`next` 每个 task 一个 `"tools"`（与 LangGraph 的 `state.next` 一致，见第 13 条），没有待处理中断时为 `[]`。数据来自 `threads.interrupts`，不构图。
  - `RunOut.status` 现在会出现 `interrupted`。

- [ ] **Step 1：写失败的测试**

`tests/runtime/test_events.py` 追加（纯函数，不需要容器）：
- `test_jsonable_interrupt`（参数化）：`response_schema` 为 `None`、为 `{}` → 结果只有 `id` 和 `value`；非空 → 原样保留在 `response_schema` 键下；给出 `interrupt_paths` 和 `root` 且 ID 在映射里 → `agent_path` 是映射里的值；ID 不在映射里 → `[root]`；不给这两个参数 → 没有 `agent_path` 键；`Interrupt` 嵌在 `{"__interrupt__": (Interrupt, …)}` 里时同样生效。
- `test_jsonable_falls_back_to_str`：`uuid.UUID`、`datetime`、一个自定义类的实例 → 各自的 `str()`；字典的非字符串键 → 字符串。
- `test_jsonable_non_finite_floats`：`float("nan")`、`float("inf")` → `None`，整个结果 `json.dumps(..., allow_nan=False)` 不抛。

`tests/runtime/test_queue.py` 追加：
- `test_finish_writes_interrupts_and_keeps_thread_interrupted`：`finish(..., "interrupted", interrupts=[一项])` → `threads.interrupts` 是这一项，thread `interrupted`；同一 thread 下一个 run `finish(..., "error", interrupts=None)` → 列表不变，thread 仍 `interrupted`；再下一个 `finish(..., "success", interrupts=[])` → 列表为空，thread `idle`。
- `test_fenced_attempt_cannot_write_interrupts`：照 `test_finish_requires_ownership` 和 `test_reclaimed_run_fences_the_earlier_attempt` 的做法各造一个不再持有 run 的 `ClaimedRun`（`worker_id` 不对；`attempts` 落后）→ `finish(..., interrupts=[…])` 返回 `False`，`threads.interrupts` 和 thread 状态都没变。
- `test_cancelled_or_swept_run_leaves_thread_interrupted`：thread 上已有待处理中断；排队中的 run 被 `request_cancel` → thread `interrupted`；另一个 run 被清扫判死（`attempts` 到上限）→ thread `interrupted`；两种情况下 `threads.interrupts` 都不变。
- `test_finish_keeps_known_agent_path`：旧列表里 ID `x` 的 `agent_path` 是 `["a", "b"]`，`finish` 传入同一 ID、`agent_path == ["a"]` 的条目和一个新 ID → `x` 仍是 `["a", "b"]`，新 ID 用传入的值。
- `test_validate_resume`（参数化，纯函数）：非对象、空对象、未知 ID、应答不合 schema → 对应文案；合法的部分应答原样返回。

`tests/runtime/test_run_api.py`：`test_unsupported_fields` 的参数里删掉 `{"command": {"resume": "x"}}` 和 `{"command": {}}` 两项；`test_info` 的版本号改为 `importlib.metadata.version("box-elephant")`（M3a 暂缓项，本任务正好改这个文件）。

`tests/runtime/test_worker.py` 追加：
- `test_build_failure_is_logged`：照 `test_build_error_fails_run_with_clear_message` 造一个构图失败的 run → `caplog` 里有一条含 run ID 和 `BuildError` 信息的 warning，不含模型密钥。

`tests/runtime/test_interrupt_flow.py`（环境用 `test_harness.py` 的 `_env` / `_mcp` / `_agent`，经 `env.c` 调 `/api/lg` 下的运行 API，进程内 `worker` fixture，`_fast` 式的短间隔设置；需要直接驱动 `execute` 的测试用 `test_worker.py` 的 `_new_run`、`Gate`、`_make_stale`、`_until`、`_checkpoint_messages`。辅助函数 `run_to_end(env, thread_id, body) -> dict`、`pending(env, thread_id) -> list[dict]`。凡是“中途取消再重试”的测试，取消之前都要像 `test_lost_run_is_resumed_from_checkpoint` 那样轮询到目标 checkpoint 已落盘，不靠 sleep）：
- `test_gated_tool_interrupts_run`：run 状态 `interrupted`；thread 状态 `interrupted`；`GET /threads/{id}` 的 `interrupts` 有一组、其中一个对象，带 `id`、`value`、`response_schema`、`agent_path == ["a"]`（`_agent` 建的 agent 名是 `a`）；`GET …/state` 的 `interrupts`、`tasks`、`next == ["tools"]` 一致；`runs.context_enc` 为空；事件流以 `end`（`status == "interrupted"`）结束，根级 `values` 事件里有带 `__interrupt__` 的，其元素带 `agent_path`。
- `test_resume_approve_completes`：`POST …/runs` 带 `command: {"resume": {id: {"type": "approve"}}}` → 新 run `success`，工具执行一次，thread 回到 `idle`，`interrupts == {}`。
- `test_resume_reject_and_edit`。
- `test_partial_resume`：两个待处理中断，只答一个 → run 再次 `interrupted`，thread 上只剩另一个且 ID 不变，`next == ["tools"]`；再答它 → `success`。
- `test_resume_validation`（参数化，Review Focus 第 1、2 条）：`resume: "yes"`、`resume: {}`、未知 ID、合法 ID 加一个未知 ID、对工具审批答 `{"type": "respond", "message": "x"}`、`edit` 换工具名、`edit` 的参数把字符串字段写成数字、应答缺 `type` → 422，`detail` 以对应文案开头；`runs` 表没有新行，工具没有执行。
- `test_command_shape`（参数化）：`command: "x"`、`command: {}`、`command: {"goto": "tools"}`、`command: {"resume": {…}, "update": {}}`、`input` 和 `command` 都给、都不给 → 422，文案分别是 `command must be an object`、`command.resume is required`、`unsupported field: command.goto`、`unsupported field: command.update`、`provide exactly one of input and command`（后两种情况同一句）。前四种情况的请求体不带 `input`。
- `test_resume_on_idle_thread_is_409`：`thread is not interrupted`。
- `test_resume_while_busy_is_409`：thread 上有排队的 run 时恢复 → `thread is busy`。
- `test_double_submit`（Review Focus 第 3 条）：同一个恢复请求并发发两次 → 状态码排序后是 `[200, 409]` 或 `[200, 422]`；工具只执行一次。
- `test_plain_input_abandons_interrupts`：`interrupted` 的 thread 上送普通输入 → run `success`，thread `idle`，`interrupts == {}`；模型收到的历史里被放弃的 tool call 带一条错误结果；被放弃的工具没有执行。
- `test_resume_must_resend_context`（Review Focus 第 4 条）：agent 挂一个 `forward` 类型的 MCP server（建法照 `test_build_errors`）。第一次 run 带 `context` 并在需审批的工具处中断；恢复时不带 `context` → 恢复的 run 为 `error`，`error == "missing context key: user_token"`；thread 仍是 `interrupted`，待处理中断的 ID 不变；带上 `context` 再恢复 → `success`，`mcp_server.last_headers` 里有转发的请求头。
- `test_context_is_wiped_on_interrupt`：中断后 `runs` 表里找不到 context 的值。
- `test_failed_resume_keeps_other_interrupts`：两个待处理中断，答其中一个，其工具执行后模型报错（脚本在下一次模型调用抛异常）→ run `error`，thread 仍是 `interrupted` 且保留未答的那个。
- `test_cancel_resume_run_keeps_interrupts`：恢复的 run 排队时被取消 → thread 仍是 `interrupted`，中断不变。
- `test_lost_resume_run_does_not_replay_consumed_answers`：恢复两个中断；第一个的工具执行完、第二个的工具（被 `Gate` 卡住）执行中，以原因 `lost` 取消 `execute`；清扫并重新领取、放行 → `success`；第一个工具只执行过一次，第二个开始过两次；过程中没有 `ValidationError`。
- `test_retried_partial_resume_does_not_answer_the_rest`（Review Focus 第 6 条）：两个待处理中断 A、B，恢复只答 A（`approve`）。用 `test_worker.py` 的 `_blocking_finish` 让第一次尝试停在 `finish` 上，以原因 `lost` 取消；清扫、重新领取、执行第二次尝试 → run `interrupted`；A 的工具只执行过一次，**B 的工具从未执行**，B 仍待处理且 ID 不变。
- `test_stale_interrupt_ids_never_reach_the_graph`：一个已经正常结束的 thread，直接改库把 `threads.interrupts` 写成一项伪造的中断（schema 接受 `approve`）、状态写成 `interrupted`；对它发恢复请求 → run `success`，没有工具执行，没有新的模型调用，thread 回到 `idle`，`interrupts == {}`。
- `test_interrupted_run_then_queued_input`：run A 执行中时排入普通输入的 run B；A 以 `interrupted` 结束 → B 随后执行并成功，thread 最终 `idle`、没有待处理中断。
- `test_ask_user_flow_over_api`：`ask_user` 的中断经 API 用 `respond` 作答后完成。
- `test_interrupts_invisible_from_other_project`：B 的客户端对 A 的 thread 发恢复请求 → 404。

- [ ] **Step 2：运行，确认失败**

Run: `cd server && uv run pytest tests/runtime/test_interrupt_flow.py tests/runtime/test_events.py tests/runtime/test_queue.py -q`
Expected: 新增的测试 FAIL（`command` 被拒绝、`finish` 不认识 `interrupts`、`jsonable` 不认识新参数）。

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
- Modify: `server/tests/agents/test_agent_config.py`
- Modify: `server/tests/runtime/test_harness.py`（删掉 `test_unavailable_features_are_refused`；`_agent` 增加仅限关键字的参数 `name: str = "a"`）
- Modify: `server/tests/runtime/test_worker.py`（`test_subgraph_events_are_filtered_by_flag` 里手工构造的 `BuiltAgent` 跟着字段改）
- Create: `server/tests/runtime/test_subagents.py`

**Interfaces:**
- Consumes: Task 1（`runtime.context.RunContext`、`approval_rules`、`TOOL_DECISIONS`）、Task 2、`agents.service.get_agent / get_version`、`agents.service.MAX_DEPTH`（值为 2）。
- Produces（`agents/schemas.py`）：`SubagentMount.require_approval: bool = False`。为真时，“委派给这个子 agent”这个动作本身需要审批。已存的配置没有这个键，按默认值读出。
- Produces（`tools.py`）：
  ```python
  def subagent_tool_name(agent_name: str) -> str | None        # "agent__<name>"；不符合 TOOL_NAME 时返回 None
  def subagent_tool(name: str, description: str, graph: CompiledStateGraph[Any, RunContext, Any, Any],
                    path: list[str]) -> BaseTool
  ```
  `subagent_tool_name` 与 `mcp_tool_name` 同样用 `TOOL_NAME`（最长 64 个字符）把关：agent 名最长 64 个字符，加上前缀 `agent__` 可能超长。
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
  - 每个挂载：`get_agent`（已归档或不存在 → `BuildError("agent is archived or missing: <id>")`；顶层 agent 的文案 `agent is archived` 不变）、`get_version(固定的版本号)`（不存在 → `BuildError("agent version not found: <id>@<版本>")`）；`subagent_tool_name` 返回 `None` → `BuildError("agent name is too long to mount as a subagent: <名字>")`；递归构出子图，再包成 `subagent_tool`。
  - 子图用 `create_agent(..., name=<子 agent 名>, context_schema=RunContext)`，**不传 `checkpointer`**。只有顶层图传，也只有顶层图 `with_config(callbacks=[usage])`。
  - 整棵树共用一个 `RunContext`（子图经 `context=runtime.context` 拿到同一个对象）：一个 `usage`、一个 `usage_base`、一个 `secrets` 列表、一个 `interrupt_paths`。
  - 子 agent 有自己的整套 middleware（按它自己的配置）：自己的 `max_steps`、自己的审批规则、自己的 `ask_user`、自己的上下文压缩。`max_tokens_per_run` 只取顶层 agent 的，`RunContext.token_limit` 全树共用一个计数。
  - 委派审批：`mount.require_approval` 为真 → 规则里加 `{subagent_tool_name(<名字>): {"allowed_decisions": TOOL_DECISIONS}}`。
  - `BuiltAgent.chat: ChatModel` 改为 `chats: list[ChatModel]`，登记整棵树的模型；`aclose` 逐个 `close_chat_model`，一个失败不影响其余。构图中途失败时，已经建好的全部模型（包括已建好的子树的）都要关闭，沿用现有的 `except BaseException: … raise` 写法。
  - `catalog_hashes` 合并整棵树的；各层 MCP 请求头的值、模型密钥、`forward` 的值都进同一个 `context.secrets`（`BuiltAgent` 上没有单独的 `secrets` 字段）。
  - 子 agent 的 MCP 请求头用同一份 `forward` 解析（子 agent 继承父 run 的 context）。
  - 删掉 `_unavailable()` 和对它的调用。

- [ ] **Step 1：写失败的测试**

`tests/agents/test_agent_config.py` 追加：
- `test_subagent_require_approval_defaults_false`；不含该键的旧配置能通过 `model_validate`。

`tests/runtime/test_subagents.py`（经运行 API 和进程内 `worker`；每个 agent 用各自的 `ScriptedChatModel` 脚本：往 `_env` 返回的 `env.models` 里按 `model_id` 加条目，并各建一条 `models` 记录，`_env` 里已有的 builder 本来就按 `model_id` 分发；agent 用 `_agent(env, name=…, …)` 起不同的名字；脚本里的 tool call id 全局唯一；计数用 `mcp_server.calls`）：
- `test_delegation_returns_child_result`：父调 `agent__child(task="x")` → 子的最终回复成为该调用的 `ToolMessage` 内容；父的历史里没有子的中间消息。
- `test_child_sees_only_the_task`：子模型收到的消息只有它自己的 system prompt 和一条内容为 `x` 的用户消息；同一 run 里第二次委派时，子模型同样只看到新任务。
- `test_child_tool_approval_interrupts_top_level_run`（设计文档 6.10 的子 agent 审批测试）：子先调不需审批的 `add`，再调需审批的 `echo` → 顶层 run `interrupted`；待处理中断的 `agent_path == [<父名>, <子名>]`，`value.name == "mcp__srv__echo"`；批准后 run `success`；`mcp_server.calls` 里 `add` 恰好一次、`echo` 恰好一次。
- `test_same_subagent_called_twice_in_one_step`（把 6.4 的验证样例固化成回归测试）：父在同一步里并行两次调用同一个子 agent（任务 `A` 和 `B`），两个子调用都在 `echo` 处中断 → 两个中断，ID 不同，`value.args` 分别对应 `A` 和 `B`；只批准 `A` → run 再次 `interrupted`，剩下的是 `B` 且 ID 不变、`agent_path` 仍是两个名字，`echo` 只以 `A` 的参数执行过；再拒绝 `B` → `success`，父收到两个子结果；两次 `add`（审批前的工具）各只执行一次。
- `test_two_level_nesting`：父 → 中 → 叶，叶内审批 → `agent_path` 是三个名字；批准后逐层返回。
- `test_delegation_approval_is_independent_of_child_approval`：挂载 `require_approval: true`，子内部也有需审批的工具 → 先出现委派的中断（`value.name == "agent__<子名>"`，`agent_path == [<父名>]`），批准后出现子内部的中断（`agent_path` 两个名字），再批准后完成。拒绝委派时子 agent 完全不运行。
- `test_child_ask_user`：子 agent `ask_user: true` → 中断 `agent_path` 含子名；`respond` 后子继续。
- `test_child_inherits_forward_context`：子挂 `forward` 类型的 MCP server，run 带 `context` → `mcp_server.last_headers` 里有转发的请求头。
- `test_usage_includes_children`：父两次模型调用、子两次 → `runs.usage["input_tokens"] == 12`（`ScriptedChatModel` 每次调用报 3 个输入 token）。
- `test_token_budget_is_shared_across_tree`：顶层 `max_tokens_per_run` 很小、子的很大 → 子里的模型调用被预算拦下。
- `test_child_max_steps_is_its_own`：子 `max_steps: 1` → 子以上限说明结束，父照常继续自己的步骤。
- `test_child_failure_becomes_tool_error`：子的模型抛异常 → 父收到 ``Tool `agent__<子名>` failed: <异常类名>`` 的错误结果，run 不因此失败。
- `test_archived_subagent_fails_build`：发布父之后归档子 → run `error`，`error == "agent is archived or missing: <id>"`。
- `test_long_subagent_name_fails_build`：子 agent 名 60 个字符 → run `error`，`error` 以 `agent name is too long to mount as a subagent` 开头。
- `test_failed_child_build_closes_models`（直接调 `build_agent`，照 `test_failed_build_closes_models`）：父和第一个子的模型已建好，第二个子构图失败 → 已建好的模型各被关闭一次。
- `test_aclose_closes_the_whole_tree`：`BuiltAgent.aclose()` 后父、子的模型各被关闭一次。
- `test_secrets_cover_the_whole_tree`：子的 MCP 静态请求头的值在 `built.context.secrets` 里。
- `test_subgraph_events`：`stream_subgraphs: true` 且 `stream_mode: ["messages-tuple"]` → 事件名里出现 `messages|tools:…`，其元数据的 `lc_agent_name` 是子名；`stream_subgraphs: false` 时只有根级事件。
- `test_child_state_is_checkpointed_under_parent_thread`：中断时 `checkpoints` 表里该 `thread_id` 下有以 `tools:` 开头的 `checkpoint_ns`。
- `test_lost_run_resumes_child_from_its_checkpoint`：子执行完第一个工具、第二个工具被 `Gate` 卡住时以 `lost` 取消（取消前轮询到子命名空间下第一个工具的结果已落盘）；重新领取后完成 → 子的第一个工具只执行过一次。
- `test_cancelled_resume_keeps_child_agent_path`：子内中断后发恢复请求，恢复的 run 在排队时被取消 → 待处理中断的 `agent_path` 仍是两个名字。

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
- Modify: `server/tests/runtime/test_sdk_compat.py`（`sdk_setup` 增加可选参数，用来给 agent 配置加 `require_approval` 等键、再建一个父 agent；默认行为不变）
- Modify: `README.md`

**Interfaces:**
- Consumes: M3a 的 `llm` fixture、`live_app`、`worker`，`test_sdk_compat.py` 的 `sdk_setup`、`sdk`、`collect`、`until`；本计划 Task 1 到 3。新测试不使用 `llm.hold_from`，不留下未放行的请求。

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
- `max_steps` 和 `max_tokens_per_run` 按 run 计，每次恢复重新计数。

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
| 待审批项 | `GET /api/lg/threads/{id}/state` 的 `interrupts`；`value.name == "ask_user"` 是提问，`value.name` 以 `agent__` 开头是委派审批，其余是工具审批；`agent_path` 显示“谁在请求”；`response_schema` 决定可选的应答；`agent_version` 是恢复将使用的版本（恢复时显式要别的版本 → 409） |
| 作答 | `POST /api/lg/threads/{id}/runs/stream`，`command.resume` |
| 子 agent 的输出 | `stream_subgraphs: true`，事件名 `messages|tools:<id>`，元数据 `lc_agent_name` |
| run 列表 | `GET /api/v1/runs`（状态、起止时间、`usage`、`error`） |
| 历史会话 | `GET /api/v1/threads` |
| 工具名是否可用 | `runtime.tools.mcp_tool_name`、`subagent_tool_name` 的规则（返回 `None` 的 MCP 工具不会被挂载，返回 `None` 的子 agent 让父 agent 无法运行；UI 可据此标注） |

## 遗留事项对照

M2、M1 的遗留事项已在 M3a 的对照表里逐条处理。本计划补充一条：

| 条目 | 处理 |
|---|---|
| 归档语义：旧 agent 版本固定了已归档的子 agent | 纳入。与其他资源一致：拒绝运行，`agent is archived or missing: <id>`（Task 3）。`agents.service.load_agent_version` 仍能读到已归档 agent 的版本，供发布时的引用检查使用，运行时不走它 |

**M3a 遗留（`2026-12-09-m3a-followups.md`）**

M3b 必须知道：

| 条目 | 处理 |
|---|---|
| `RunContext` 在 `harness.py`，`tools.py` 的 `runtime` 标成 `ToolRuntime[Any, Any]` | 纳入（Task 1 Step 1）。移到 `runtime/context.py`，单独提交；`read_skill_file` 和 Task 3 的 `subagent_tool` 都标 `ToolRuntime[RunContext, Any]` |
| `events.jsonable` 对 `Interrupt` 的处理和 `str()` 兜底没有测试 | 纳入（Task 2）。`test_jsonable_interrupt`、`test_jsonable_falls_back_to_str`，与新增的 `agent_path` 一起测 |
| `heartbeat` 收 `(run_id, attempt)` 对，`attempts` 是隔离令牌，恢复 run 不要绕开 `_owned` | 纳入（Global Constraints、Task 2）。恢复 run 不新增写入口；`finish` 先过 `_owned` 再写 `threads.interrupts`，`test_fenced_attempt_cannot_write_interrupts` 守着 |
| 被丢弃的尝试所用 token 不落库 | 继续暂缓（第二阶段的逐次 `llm` span）。已确认 M3b 不引入新的绕过方式，影响范围写进“已知上限” |

运行时健壮性：

| 条目 | 处理 |
|---|---|
| 心跳卡在连接池等待时 `lost` 取消偏晚；checkpoint 写入没有 `attempts` 隔离 | 继续暂缓（M6 前）。M3b 不改心跳和 checkpointer；对恢复 run 的含义写进“已知上限” |
| 被替换的旧任务不在 `_tasks` 里，`stop()` 不等它 | 继续暂缓（M6 前）。M3b 不改 `Worker` 的任务簿记 |
| 收尾被二次取消时 `_settle` 脱离等待；`ponytail:` 注释不准确 | 注释纳入（Task 2，本来就要改 `_settle`）；行为继续暂缓（M6 前） |
| `_listen` 只捕获 `RedisError` / `OSError` | 继续暂缓（M6 前）。不在 M3b 改动的代码里 |
| 停机时被取消的 `queue.claim` 留下孤儿领取 | 继续暂缓（M6 前）。不在 M3b 改动的代码里 |
| `BuildError`、密钥解不开导致的失败不写服务端日志 | 纳入（Task 2）。M3b 正好改 `execute` 的这个分支，Task 3 又新增几种 `BuildError`；`test_build_failure_is_logged` |
| `EventWriter.write` 的 `json.dumps` 在 `try` 之外且 `allow_nan=True` | 纳入（Task 2）。在 `jsonable` 里把非有限浮点数转成 `null`，加上原有的 `str()` 兜底，`json.dumps` 不会再失败；同一处修复也保护了写进 JSONB 的中断 `value` |
| 超大事件每条都记 warning；`close()` 的 `error` 缺键时写 `null` | 继续暂缓（M6 前）。被丢弃的超大中断事件不丢数据：待处理项以 `threads.interrupts` 为准 |

运行 API：

| 条目 | 处理 |
|---|---|
| 响应体生成器启动前断开时 `on_disconnect: "cancel"` 不生效 | 继续暂缓（M4）。M3b 不改 SSE |
| SSE 心跳检查里的数据库错误直接断流并可能误取消 | 继续暂缓（M4）。同上 |
| `EVENT_ID` 允许 20 位数字 | 继续暂缓（M4）。同上 |
| `config.configurable` 为假值时不报错 | 继续暂缓（M4）。`_requested_version` 不在 M3b 改动范围内 |
| 请求体校验先于 thread 存在性检查 | 继续暂缓（M4）。M3b 没有让它变重：`resume` 的内容在锁住 thread 之后才校验，别的 project 的 thread 一律 404 |
| `_UNSUPPORTED_RUN_FIELDS` 里的 `"command"` 是死代码 | 纳入（Task 2）。连同 `_run_spec` 里对 `command` 的拒绝一起删掉 |
| `test_info` 写死版本号 | 纳入（Task 2）。本来就要改 `test_run_api.py` |

Gateway：

| 条目 | 处理 |
|---|---|
| `test_model` 把归档竞态变成 `ok=false`；备用模型已归档时报主模型的 id；`_limits` 的注释 | 三条都继续暂缓。M3b 不改 `gateway` |

测试卫生：

| 条目 | 处理 |
|---|---|
| 崩溃恢复测试在 `durability="async"` 下可能过早杀进程 | 继续暂缓（`test_recovery.py` 不在 M3b 改动范围内）。教训纳入：Task 2、3 里所有“中途取消再重试”的新测试都先轮询到 checkpoint 落盘 |
| `llm` fixture 里被 `hold_from` 卡住的请求没有放行 | 继续暂缓。Task 4 的新测试不用 `hold_from` |
| 测试环境读取 `HTTP(S)_PROXY` | 继续暂缓（单独的测试卫生批次） |
| 取消竞态测试依赖 sleep；脱离的 `finish` 跑进清理阶段 | 继续暂缓。Task 2 复用 `_blocking_finish` 的新测试必须在结束前放行并等它收尾，不重复这个问题 |
| `test_events` 的 `monkeypatch.undo()` | 继续暂缓。Task 2 往这个文件加的都是不碰环境的纯函数测试 |
| 覆盖缺口（密钥收集、第二个备用模型构造失败、`invalid context value`、`MAXLEN`） | 继续暂缓。相邻但不相同的两条由 Task 3 新增：`test_failed_child_build_closes_models`、`test_secrets_cover_the_whole_tree` |
| `queue.py` 里冗余的 `updated_at` 赋值；`test_scope.py` 的局部导入 | 继续暂缓。Task 2 虽然改 `create_run`，但这行赋值在“thread 已经是 `busy`、再排入一个 run”时可能是唯一推进 `updated_at` 的东西，删之前要先有测试证明它确实冗余，不在本计划里顺手删 |

## 本计划相对设计文档的取舍（需产品负责人知悉）

第 2、3、4、5 条已写回设计文档 6.7 的“M3 计划细化”，这里保留理由。

1. **同一步内并行调用同一子 agent：保持并行。** 6.4 要求的验证通过（见“已验证的库行为”），不需要退化成串行。前提是子图不带自己的 checkpointer，这已写进 Global Constraints，并有回归测试守着。
2. **可以只答一部分中断。** 已作答的那些各自继续，run 带着剩下的再次进入 `interrupted`。父 agent 的那一步仍然要等它发起的全部调用都有结果才往下走。
3. **在 `interrupted` 的 thread 上发普通消息是允许的**，含义是放弃待处理项；被放弃的工具调用在历史里记为未完成。这与 LangGraph Server 的行为一致，也避免了“排在后面的普通 run 与恢复 run 互相等待”的死锁。
4. **恢复请求只接受“中断 ID → 应答”的对象**，不接受 LangGraph Server 也支持的裸值形式。应答在入队前用中断自带的 JSON Schema 校验，不合格直接 422。库文档提示：一批应答里有一个不合格时，其余的工具可能已经执行却仍显示待处理；事前校验把这个风险挡在门外。
5. **`agent_path`、`agent_version` 是平台加在中断对象上的字段**，LangGraph Server 的中断没有它们。它与 `id`、`value` 平级，不认识它的客户端会忽略。子图命名空间里的流事件不带这个字段，只有根级事件和 thread 状态里有。
6. **工具审批允许批准、改参数、拒绝；`ask_user` 只允许作答；委派审批与工具审批相同**（改参数即改写任务描述）。
7. **新增配置项 `subagents[].require_approval`**（默认 false）：6.4 提到可以对委派动作本身配置审批，但 6.1 的配置结构里没有对应字段。
8. **限额在子 agent 树里的含义**：`max_steps` 各 agent 各算各的（每次委派重新计数）；`max_tokens_per_run` 只取顶层 agent 的，整棵树共用。
9. **限额按 run 计，恢复是新的 run**：每次恢复后 `max_tokens_per_run` 和 `max_steps` 都从零重新计数。一段反复提问、反复审批的对话，总消耗可以超过单个 run 的上限。跨 run 的 thread 级预算第一阶段不做。
10. **子 agent 出错不会让 run 失败**：父 agent 收到一条错误结果，自行决定怎么办。子 agent 里的中断、取消不受这条影响。
11. **已归档的子 agent 让父 agent 无法运行**，即使父版本固定了它的某个旧版本。归档的含义统一为“停止使用”。
12. **worker 只把图里此刻仍待处理的 ID 交给图。** 记录里的待处理项与图的实际状态不一致时（见“已知上限”），多出来的应答被丢弃，run 照常结束并把记录纠正过来，而不是报错。
13. **名字太长的 agent 不能当子 agent**：`agent__<名字>` 超过 64 个字符（即名字超过 57 个字符）时父 agent 无法运行，错误信息指明原因。发布时不拦截。

## 已知上限

- 被放弃的中断（见取舍 3）在 checkpoint 表里留下子 agent 命名空间下的孤儿状态，不会被清理；占空间但不影响行为。清理留给以后的 thread 删除功能。
- 中断来自哪个子 agent 是靠 worker 进程内的记录（`RunContext.interrupt_paths`）在每次 run 结束时写进 `threads.interrupts` 的。它依赖 `GraphInterrupt.args[0]` 这个结构（langgraph 1.2.25 实测）；升级 langgraph 后由 `test_two_level_nesting` 等测试把关。
- 恢复 run 在工具执行中途崩溃时，该工具可能被执行两次，与 M3a 的至少一次语义相同；已被消费的应答不会被重放，也不会落到别的中断头上。
- checkpoint 写入没有 `attempts` 隔离（M3a 遗留）：僵尸 worker 在发现自己丢失所有权之前，仍可能把一个应答交给图并执行对应的工具。它写不了 `runs` 和 `threads.interrupts`，所以记录以新持有者为准；后果仍是“工具可能执行两次”，没有新的类别。
- **被丢弃（`lost`）的尝试所用 token 不落库**（M3a 遗留），子 agent 树没有改变这一点，也没有放大它的上界：整棵树共用一个 `usage` 计数和一个 `usage_base`，`usage_base` 来自 `runs.usage`，而它只在 `finish` 和 `release` 时写入。所以一次被丢弃的尝试里整棵树花掉的 token 都不计入下一次尝试的预算；一个 run 实际消耗的上界仍是 `BE_RUN_MAX_ATTEMPTS × max_tokens_per_run`，只是带子 agent 的 run 单次尝试花得更多，更容易碰到这个上界。被丢弃的尝试里已经跑完的子 agent 有 checkpoint，不会重跑，只是那部分 token 没有记账。第二阶段的逐次 `llm` span 解决。
- 一个放弃了待处理中断的普通 run，如果已经开始执行、随后反复丢失 worker 直到被清扫判死，`threads.interrupts` 里会留下图里已经不存在的中断，thread 显示 `interrupted`。对它们作答的恢复 run 什么都不执行、以 `success` 结束，并把列表纠正过来（取舍 12）。
- 恢复 run 在父那一步走完之前被重试时，不补发 `values` 快照（那时还没有属于它的顶层 checkpoint 可供识别）；客户端重连后从后续事件或 thread 状态拿到最新值。
- 中断没有超时：一直没人作答的 thread 永远停在 `interrupted`。通知（邮件、IM、webhook）第一阶段不做。
- 在 `interrupted` 的 thread 上发普通输入、但它要用的更新版本构图失败时，这个 run 以 `error` 结束且不碰 `threads.interrupts`，旧的中断原样保留，thread 仍是 `interrupted`；之后对它们的恢复照常在暂停时的版本上运行（`test_failed_build_on_newer_version_keeps_paused_version`）。
- 待处理中断的 `value` 里有工具参数的明文，存在 `threads.interrupts` 里且不加密。工具参数是模型生成的，不含转发凭据。
