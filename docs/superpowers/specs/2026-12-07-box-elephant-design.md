# Box Elephant —— 总体设计 + 第一阶段设计

> 日期：2026-12-07。状态：已批准（2026-12-08）。产品名暂定 Box Elephant（文中简称「平台」），仓库目录 `box-elephant`。
> 标注「我的决定」的条目是设计者自行做的选择，未经产品负责人逐条确认，审阅时请重点看。

## 1. 意图

LangSmith 收费且 Agent Server 不开源；Langfuse 的观测和 eval 做得好，但不管 agent 的运行、编排和 MCP / skill 管理。团队想要「注册 → 运行 → 观测 → 评测 → 改进」这一整圈，现在只能拼两三个产品。

本平台把这一圈放进一个轻量的开源产品里，基于 LangGraph（MIT 库）。任何团队 `docker compose up` 后即可使用；同一份代码也用来运营 SaaS，用户可自选自托管或 SaaS。

差异点只有两个，取舍时以它们为准：

- **统一**：一个部署、一个 UI、一套数据模型。
- **闭环**：auto improve 能直接读 trace 和 eval 结果，产出新的 agent 版本并回归验证。

## 2. 目标、非目标、反目标

**目标**

- 注册中心：模型、MCP server、skill、agent（带不可变版本）。
- LLM gateway：统一配置多厂商模型；平台内的 agent 和外部应用都经它调用模型，共享密钥管理、回退、限流、用量和成本统计。
- Agent server：声明式 agent 的持久化运行、流式输出、断线续流、人工审批、崩溃恢复。
- 观测：trace / span、token 与成本、反馈打分；外部 agent 可通过 OTLP 上报。
- Eval：数据集、evaluator、实验对比。
- Auto improve：从失败样本生成候选版本，回归验证，人工批准后发布。
- 多租户数据模型从第一天就在；计费和配额在 SaaS 阶段补。

**非目标**

- 托管用户自己写的图代码（不做构建、不做代码沙箱）。
- 可视化拖拽编排画布。
- 非 LangGraph 运行时的托管。外部 agent 只登记和上报，不托管。
- K8s operator、自动扩缩容方案。
- 第一阶段不做：计费、SSO、cron、webhook、长期记忆 store、A2A。

**反目标**（即使功能可用也算失败）

- 自托管不能用一条 `docker compose up` 跑起来，或者需要应用、Postgres、Redis 之外的组件。
- 依赖任何 ELv2 / 需要 license key 的组件（`langgraph-api` 等）。
- 代码里出现按具体 agent 名、MCP server 名、租户名分支的逻辑。
- 多租户靠后期回填。
- 任何原内部系统的标识、域名、业务概念出现在仓库里。

## 3. 约束

- 只能依赖 MIT / Apache-2.0 / BSD 类许可的库。`langgraph`、`langchain`、`langgraph-checkpoint-postgres`、`langchain-mcp-adapters` 可用。（M3 计划补充：`langgraph-checkpoint-postgres` 依赖 psycopg，许可是 LGPL-3.0；以未修改的依赖形式使用，判定可接受。）
- 全新仓库，不搬运原内部系统的代码，只借鉴设计。
- 平台不执行租户提供的代码（SaaS 安全边界）。
- 租户会提供 URL（MCP server 地址、模型 base_url），服务端会去请求它们，SaaS 下必须防 SSRF。

## 4. 考虑过的建法

| | 做法 | 取舍 |
|---|---|---|
| **A（已选）** | 一体化单体，五个模块全部自己做 | 自托管最轻；improve 能直接读 trace / eval；观测和 eval 要从零追 Langfuse，工作量最大 |
| B | 自己做运行半边，观测 / eval 集成 Langfuse | 最快；但用户要多部署一套（ClickHouse、S3 等），UI 割裂，闭环只能走对方 API |
| C | 一开始拆微服务 + ClickHouse | 按 SaaS 规模设计；自托管门槛高，前期全在搭基础设施 |

产品负责人选 A，理由：早期主打轻量化，且 B 同时丢掉「统一」和「闭环」。

**agent 的形态**（已确认）：agent 是一份带版本的声明式配置，由平台内置的 harness 运行。外部 agent（任意框架）可以登记并上报 trace，在第二阶段接入，平台不托管。用户上传图代码的模式不做。

## 5. 总体架构

```
            ┌───────────────────────── 一个镜像 ─────────────────────────┐
 浏览器 ───▶│  Web UI（静态文件）                                          │
 SDK   ───▶│  API（FastAPI）  ──┐                                         │
 OTLP  ───▶│                    │  role=all 时同进程；可拆成 api / worker │
            │  Worker（跑图）  ──┤                                         │
            └────────────────────┼─────────────────────────────────────────┘
                        ┌────────┴────────┐
                        ▼                 ▼
                   PostgreSQL           Redis
        资源 · 队列 · checkpoint     唤醒 · 取消 · 流式缓冲
             span · eval                （只放临时数据）
```

模块（同一个 Python 包内的子包，不是独立服务）：

| 模块 | 职责 | 阶段 |
|---|---|---|
| `tenancy` | 组织、项目、用户、API key、鉴权 | 1 |
| `registry` | 模型、MCP server、skill、agent 及版本 | 1 |
| `gateway` | 多厂商模型接入、回退、限流；对外的 OpenAI 兼容端点 | 1（用量、成本、预算在 2） |
| `runtime` | harness 构图、run 队列、worker、流式、HITL | 1 |
| `tracing` | span 存储、OTLP 接入、成本、打分 | 2 |
| `evals` | 数据集、evaluator、实验 | 3 |
| `improve` | 归因、候选版本、回归、审批 | 4 |
| （SaaS） | 计量、配额、计费、RLS、SSO | 5 |

### 5.1 技术栈（我的决定）

- 后端：Python 3.13、FastAPI、SQLAlchemy（async）、Alembic（标准用法，启动时 `upgrade head`）、`uv`。
- 前端：React + Vite + TypeScript + shadcn/ui。理由：开源贡献者基数大，LangGraph 生态的聊天前端组件都是 React。
- 存储：PostgreSQL 16+ 和 Redis 7+（分工见 5.2）。
- 许可证：Apache-2.0。
- 仓库：单仓，`server/`、`web/`、`deploy/`、`docs/`。发布物是一个 Docker 镜像（API 同时托管 UI 静态文件）和一份 `compose.yaml`。

### 5.2 Postgres 做真相源，Redis 做中转和缓冲（产品负责人决定）

轻量指的是部署和上手简单，不是不能上规模。agent 数量和并发升高后，流式事件的中转和缓冲必须有 Redis，所以从第一阶段就带上；compose 里一并启动，不增加使用者的维护成本。

分工：

| | 放什么 | 丢了会怎样 |
|---|---|---|
| **PostgreSQL** | 所有持久数据：资源、run 及其状态、checkpoint、span、eval | 不能丢 |
| **Redis** | 只放临时数据：worker 唤醒信号、取消通知、流式事件缓冲 | 进行中的流断开、唤醒变慢；run 本身不丢 |

- **唤醒**：创建 run 时向 Redis list 推一个信号，worker 阻塞等待。信号只是提示，worker 被唤醒后到 Postgres 领取。另有低频轮询 Postgres 兜底，Redis 不可用时 run 仍会被执行。
- **取消**：Postgres 里置 `cancel_requested`（真相），同时通过 Redis Pub/Sub 通知正在执行的 worker。
- **流式**：worker 把事件写入每个 run 一条的 Redis Stream，API 进程读取后推 SSE。事件短期保留，用于断线续流。
- 流式事件不落 Postgres。run 的最终结果在 checkpoint 里，过程细节在第二阶段的 span 里。

`compose.yaml` 里的 Redis 必须设置 `maxmemory`（低于容器内存上限）和 `maxmemory-policy noeviction`。否则内存打满后 Redis 被 OOM 重启，排队信号和打开的流全部丢失。写入 Stream 失败时 run 继续执行，只是该 run 的流中断。

### 5.3 多租户模型

`org → project` 两级。所有资源表带 `project_id`，API key 归属到 project。自托管首次启动自动创建一个默认 org 和 project。

- 权限（我的决定）：org 成员能看到并操作该 org 下所有 project 的全部资源。`owner` 额外能管理成员、创建和删除 project、管理 API key。更细的角色以后再加。
- 首个用户：实例里没有任何用户时，UI 显示初始化页面，创建的账号成为默认 org 的 owner。自助注册由 `ALLOW_SIGNUP` 控制，默认关闭；关闭时只能由 owner 邀请。
- 隔离由数据访问层强制：取数必须带 project 作用域，没有不带作用域的查询入口。
- 有一个测试枚举所有租户表和所有路由，断言跨 project 访问得到 404。新增表或路由漏了作用域时该测试失败。
- Postgres RLS 作为第二道防线，在 SaaS 上线前（第五阶段）启用。
- LangGraph checkpoint 表没有 `project_id`，只通过 `threads` 行（带 `project_id`）间接访问，`thread_id` 用不可猜的 UUID。

### 5.4 安全基线（第一阶段就要有）

- 密钥（模型 API key、MCP 鉴权头）用环境变量 `SECRET_KEY` 做信封加密后存库，API 永不回显明文。
- 出站请求过一个统一的 HTTP 客户端工厂。配置项 `ALLOW_PRIVATE_NETWORK`：自托管默认 true，SaaS 为 false 时拒绝解析到内网、回环、链路本地地址的目标（解析后校验 IP，防 DNS rebinding）。
- API key 只存哈希。
- 平台不执行租户代码：skill 的脚本不运行（见 6.2），MCP 只支持远程 HTTP 传输，不支持 stdio。

## 6. 第一阶段：注册中心 + agent server

完成标准：一个新用户 `docker compose up`，在 UI 里配一个模型、接一个 MCP server、建一个 agent，在 playground 里对话，看到流式输出和工具调用；杀掉 worker 进程后 run 能被恢复；刷新页面流能续上。

### 6.1 数据模型

列只列关键的，其余由实现者定。所有表默认带 `id`、`project_id`、`created_at`。

**tenancy**

- `orgs`、`projects`、`users`、`memberships(org_id, user_id, role: owner | member)`
- `api_keys(project_id, name, key_hash, last_used_at)`

**registry**

- `model_providers(name, type, base_url, secret_enc)`：`type` 取 LangChain `init_chat_model` 支持的 provider 名，另加 `openai_compatible`。
- `models(provider_id, name, model_id, fallbacks)`：agent 通过 `models.id` 引用；`name` 在 project 内唯一，是对外端点里的模型名；`fallbacks` 是按顺序尝试的其他 `models.id` 列表。这两张表归 `gateway` 模块，见 6.11。
- `mcp_servers(name, url, auth_type: none | static_headers | forward, headers_enc, forward_rules, tool_catalog, catalog_hash, status, last_error)`
- `skills(name, description, current_version)`、`skill_versions(skill_id, version, content_hash, files)`
- `agents(name, description, current_version, kind: hosted | external)`
- `agent_versions(agent_id, version, config, created_by, note)`：只追加，`(agent_id, version)` 唯一。

`agent_versions.config` 的结构：

```yaml
model: <models.id>
system_prompt: "..."
mcp_servers:
  - server: <mcp_servers.id>
    tools: ["search", "fetch"]      # 省略表示全部
    require_approval: ["delete_*"]   # 需要人工审批的工具
skills: [<skills.id>, ...]
subagents:
  - agent: <agents.id>
    description: "何时把任务交给它"
limits:
  max_steps: 50
  max_tokens_per_run: 200000
```

版本规则（借鉴自原内部系统，已被验证）：

- 发布 = 插入新版本并推进 `current_version`；请求带 `base_version`，不是最新则 409。
- 回滚 = 把 `current_version` 指回旧版本，不产生新行。
- run 可以显式指定版本，不指定则用 `current_version`。eval 和 improve 依赖这一点。

引用的固定方式（我的决定），目标是「同一个版本号，行为可复现」：

- skill 和子 agent：发布时解析成具体版本号写进 config（UI 默认取对方当时的当前版本）。对方升级后，父 agent 需要重新发布才会跟上；UI 在父 agent 上提示「有引用可升级」。
- 模型：`models` 行只表示连接身份（provider + model_id），创建后这两项不可改。温度等采样参数写在 agent 版本的 config 里，不放在 `models` 上。换 provider 的密钥不算行为变化。
- MCP：工具目录跟随 server 的最新状态，不固定。agent 版本里的 `tools` 白名单是固定的；目录变化通过 `catalog_hash` 进入图缓存键。这是可复现性上唯一的已知缺口，trace 里记录当次使用的 `catalog_hash`。

### 6.2 Skill

格式遵循 agentskills.io：一个目录，`SKILL.md`（YAML frontmatter 含 `name`、`description`）加可选的 `references/`、`assets/`、`scripts/`。上传 zip 或在 UI 里编辑。文件内容直接存 Postgres，单个 skill 版本有大小上限（我的决定：5 MB）。

注入方式是渐进披露：

1. system prompt 里放所有已挂载 skill 的名称和描述目录。
2. agent 调用内置工具 `activate_skill` 时才加载 `SKILL.md` 正文。
3. agent 可用内置工具 `read_skill_file` 读取 `references/` 下的文件。

**`scripts/` 不执行（我的决定）**。执行脚本就是执行租户代码，需要沙箱。第一阶段上传时保留文件但不提供执行工具，UI 上明确提示。有沙箱方案后再开。

### 6.3 MCP

- 传输只支持 streamable HTTP。
- 用 `langchain-mcp-adapters` 把 MCP 工具转成 LangChain 工具。工具在 agent 侧的名字是 `mcp__<server 名>__<工具名>`，prompt 里不要写死这个前缀。
- 注册或手动刷新时拉取 `list_tools`，结果存 `tool_catalog`，并计算 `catalog_hash`。拉取失败保留上一份目录，记录 `last_error`。
- 鉴权三种：无；静态请求头（加密存储）；转发（`forward_rules` 把 run 的 `context` 里的键映射成请求头，例如把调用方传入的用户 token 透传给 MCP server）。MCP 的 OAuth 授权流程第一阶段不做。
- 转发凭据的生命周期（我的决定）：run 的 `context` 加密后存在 `runs` 行上，这样崩溃恢复时还能用；run 一离开 `pending / running`（包括进入 `interrupted`）就清空。审批后的恢复是一个新 run，调用方必须重新传 `context`。子 agent 继承父 run 的 `context`。`context` 不写入 checkpoint、事件流和日志。
- **连接按 run 建立，不跨 run 复用（我的决定）**。跨 run 共享连接时，按调用方身份设置的凭据有串到其他租户请求上的风险，只能靠每 server 一把锁规避。按 run 建连从结构上排除这类问题，代价是每个 run 多一次握手，量大后再考虑带身份键的连接池。
  - M3 计划细化：实际做到的是**按工具调用建立会话**，调用结束即关闭（`langchain-mcp-adapters` 的默认行为），隔离性更强，代价是每次工具调用多几个 HTTP 往返。运行时不重新拉取工具目录，用注册或刷新时存下的那份。

### 6.4 Harness：从配置到图

- 用 LangChain v1 的 `create_agent` 加 middleware 组装，不自己写 ReAct 循环。
- 用到的 middleware：上下文压缩、工具调用上限、人工审批（对 `require_approval` 匹配的工具）。优先用 LangChain 自带的，缺的再写。
- 子 agent 以工具形式挂载（`agent__<名字>`），父 agent 委派任务、拿回结果。最大嵌套 2 层，发布时做环检测。
- 子 agent 作为子图运行，继承父图的 checkpointer（产品负责人决定：子 agent 内必须能审批）。
  - 子 agent 的每一步都写 checkpoint，位于父 thread 之下各自的 checkpoint 命名空间里。
  - 子 agent 里的 `interrupt()`（审批或提问）向上传播，表现为顶层 run 进入 `interrupted`；中断内容里带上发起方子 agent 的路径，UI 据此显示「谁在请求」。
  - 恢复时父图重新进入那次工具调用，子 agent 从自己的断点继续，不从头重跑。崩溃恢复同理。
  - 每次委派是一次全新的子 agent 对话，调用之间不保留状态。
  - 父 agent 也可以对「委派给某个子 agent」这个动作本身配置审批，与子 agent 内部的审批互不影响。
  - 实现前必须先用一个最小样例验证：同一步里并行调用同一个子 agent 两次且各自中断时，命名空间不冲突、能分别恢复。验证不过则同一步内对同一子 agent 的调用改为串行。
  - **验证结论（2026-12-08，langgraph 1.2.25、langchain 1.5.2、langgraph-checkpoint-postgres 3.2.1）：通过，保持并行。** 每个并行的工具调用是独立的任务，子图状态落在各自的命名空间 `tools:<任务 id>` 下（两层嵌套时用 `|` 连接），中断 ID 互不相同，可以用重新构造的图按 ID 分别恢复。前提是子图不带自己的 checkpointer：给子图传 `checkpointer=True` 会让并行调用落进同一个命名空间并互相覆盖。详见 M3b 计划。
- ~~编译好的图按 `(agent_version_id, 所挂 MCP server 的 catalog_hash)` 缓存。~~ M3 计划改为**不缓存，每个 run 现场构图**：实测构图约 4 毫秒，而模型客户端和 MCP 请求头本来就要按 run 创建。当次使用的 `catalog_hash` 记在 run 上。
- checkpointer 用 `langgraph-checkpoint-postgres`，由运行时注入。

### 6.5 Run 队列与 worker

Postgres 是唯一真相源，`runs` 表本身就是队列。

状态：`pending → running → success | error | cancelled | interrupted | timeout`。`interrupted` 只表示等待人工输入；被取消的 run 是 `cancelled`（LangGraph Server 把两者都记为 `interrupted`，这里有意区分）。

- **领取**：`SELECT … FOR UPDATE SKIP LOCKED`，条件是该 thread 上没有其他 `running` 的 run。领取时写 `worker_id`、`heartbeat_at`，`attempts + 1`。
- **thread 串行**：同一 thread 同时只有一个活跃 run。新输入到来时的策略：`enqueue`（默认）或 `reject`。打断和回滚策略以后再加。
- **心跳与回收**：worker 周期性更新 `heartbeat_at`。清扫任务把心跳超时的 `running` run 改回 `pending`；超过最大尝试次数则置为 `error`。
- **恢复**：重新领取的 run 从最近一个 checkpoint 继续。已知限制：崩溃发生在工具调用中途时，该工具可能被再执行一次；文档里要写明，工具作者需要自行保证幂等。
- **唤醒**：见 5.2。Redis 信号为主，轮询 Postgres 兜底。
- **取消**：API 置 `cancel_requested` 并通过 Redis Pub/Sub 通知，worker 取消对应的 asyncio 任务。worker 心跳时也会检查这个标记，通知丢失时取消只是变慢。
- **超时**：单个 run 的最长时长可配，默认 1 小时。
- **并发**：每个 worker 的并发 run 数可配。
- **进程角色**：`--role all`（默认，单进程）、`api`、`worker`。任何时候至少要有一个 worker。

### 6.6 流式与续流

- worker 订阅 `graph.astream` 的输出，逐条 `XADD` 到该 run 的 Redis Stream。
- API 的流式端点从 `Last-Event-ID` 之后开始读（没有则从头），先回放已有事件，再阻塞跟随新事件。SSE 的 `id` 就是 Stream 的条目 ID。
- 客户端断线后带 `Last-Event-ID` 重连即可续上；run 结束后在保留期内也能完整回放。
- API 和 worker 之间没有直接连接，任意 API 副本都能服务任意 run 的流。
- 崩溃恢复后的流（我的决定）：旧事件不删。run 被重新领取后，worker 先发一个 `values` 事件（内容是恢复点 checkpoint 的完整状态），再继续。按 LangGraph 的约定，客户端以 `values` 为准覆盖本地状态，崩溃前那一步的半截输出随之被替换。不加自定义的重置事件，线格式保持兼容。「不重不漏」只对没有发生崩溃的续流成立。
- 保留期：run 结束时给 Stream 设置过期时间（默认 10 分钟，可配）；运行中的 Stream 用 `MAXLEN` 限制长度，防止单个 run 撑爆内存。过期后要看结果就读 thread 状态，不依赖 Stream。
- M3 计划细化：worker 只产出 run 创建时请求的流模式（`values`、`updates`、`messages-tuple`、`custom`），加入已有流时只能再收窄；流以一条 `end` 事件收尾，数据里带 run 的最终状态。

### 6.7 人工审批

用 LangGraph 原生的 `interrupt()`。run 进入 `interrupted`，thread 标记为等待输入，worker 槽位释放。恢复 = 在同一 thread 上创建一个带 `command.resume` 的新 run。不在请求里阻塞等待。

两种形式，顶层 agent 和任意层级的子 agent 都可用：

- **工具审批**：`require_approval` 匹配到的工具在执行前暂停，人可以批准、拒绝或修改参数。
- **向用户提问**（我的决定：进第一阶段）：内置工具 `ask_user`，agent 主动向用户要信息，在 agent 配置里可开关。

一步里可能同时有多个中断（并行工具调用、多个子 agent）。中断事件带各自的 ID，恢复时按 ID 逐个作答，全部答完才继续。

M3 计划细化：

- 一次恢复可以只答一部分。已作答的调用各自继续，run 带着剩下的再次进入 `interrupted`；发起这些调用的那一步仍要等全部有结果才往下走。
- 应答在入队前按中断自带的 JSON Schema 校验，ID 不属于该 thread 或应答不合格直接返回 422。
- 在等待输入的 thread 上发普通消息是允许的，含义是放弃待处理项。
- 中断对象上多一个平台字段 `agent_path`（从顶层 agent 到发起方的名字列表）。

通知（邮件、IM、webhook）第一阶段不做，待审批项只在 UI 和 API 里可查。

### 6.8 对外 API

两组：

**管理 API**（`/api/v1/...`）：tenancy 和 registry 的 CRUD，供 UI 和自动化使用。

**运行 API —— 线格式跟随 LangGraph Server 的子集（我的决定）**

threads、runs、stream 这几个端点的路径、请求体和 SSE 事件格式与 LangGraph Server 保持一致，agent 对应其 assistant。理由：

- 平台本来就在跑 LangGraph，把 `astream` 的输出按原样转发，比自己再设计一套事件封装更省事。
- 用户可以直接用 MIT 的 `langgraph-sdk`、`useStream` 以及现成的开源聊天前端，平台第一阶段不必自己出 SDK。

范围只限子集：创建 / 查询 thread、读取 thread 状态、创建 run（含后台和流式）、加入已有 run 的流、取消 run、查询 run；assistants 只提供只读的 get 和 search（现成聊天前端启动时会调用）。其余端点（store、crons、assistants 的写操作和图结构查询等）不做。

映射规则（我的决定）：

- `assistant_id` 接受 agent 的 UUID 或名字，默认跑 `current_version`。
- 指定版本：在 `config.configurable.agent_version` 里传版本号。
- thread 在第一个 run 时绑定到一个 agent，之后不能换 agent；同一 thread 的不同 run 可以用不同版本（状态只有消息历史，版本间兼容）。
- 转发给 MCP 的凭据放在 run 的 `context` 里。CI 里有一个用 `langgraph-sdk` 跑通主流程的测试，用来防止线格式漂移。
- M3 计划细化：运行 API 挂在 `/api/lg` 下（SDK 的 `url` 填到这一层）；API key 可以放 `Authorization: Bearer` 或 `X-Api-Key`；`thread_id` 只由服务端生成；子集之外的请求字段返回 422，不静默忽略。

风险：对方 API 变动时要跟。因为只承诺子集，可控。

### 6.9 UI（第一阶段）

登录、项目切换、API key；模型；MCP server（新增、连通性测试、工具列表）；skill（上传、查看、版本）；agent（表单编辑、版本历史、版本对比、切换当前版本）；playground（选 agent 和版本对话、流式、工具调用展示、审批）；run 列表（状态、耗时、token 数、错误）。

登录方式第一阶段只有邮箱 + 密码，OIDC 在第五阶段。

### 6.10 测试

用 pytest + Testcontainers 起真实 Postgres 和 Redis。必须有的几个测试：

- 子 agent 审批：子 agent 内的工具触发审批，顶层 run 中断；恢复后子 agent 从断点继续，审批之前已执行过的工具不会再执行一次。
- Redis 降级：run 排队后停掉 Redis，run 仍然被兜底轮询领取并完成。

- 跨租户隔离（见 5.3）。
- 崩溃恢复：run 执行中杀掉 worker，清扫后 run 被另一个 worker 接手并成功完成。
- thread 串行：同一 thread 并发提交两个 run，不会同时处于 `running`。
- 续流：读到一半断开，带 `Last-Event-ID` 重连，事件不重不漏。
- `langgraph-sdk` 兼容性主流程。
- SSRF：`ALLOW_PRIVATE_NETWORK=false` 时指向内网地址的 MCP URL 被拒。
- gateway 对外端点：用官方 `openai` SDK 指向平台，跑通非流式、流式、工具调用三种请求；主模型报 429 时回退到备用模型；超过限流返回 429。

LLM 用可脚本化的假模型，测试不出网。

### 6.11 LLM gateway

产品负责人要求：对标 LangSmith 产品族里的 LLM gateway，支持配置多厂商模型。

一层模型接入，两个入口：

```
平台内的 agent（harness） ──进程内调用──┐
                                        ├──▶ gateway ──▶ 各厂商 API
外部应用 / 外部 agent ──HTTP 端点───────┘
```

- **进程内**：harness 构图时向 gateway 要模型对象，不经过 HTTP，没有额外一跳。
- **对外端点**：`POST /v1/chat/completions`，OpenAI Chat Completions 格式，支持流式和工具调用。用 project 的 API key 鉴权，`model` 填 `models.name`。任何支持自定义 base_url 的 OpenAI SDK 或框架都能直接接入。

两条路径共用同一套能力：

- **厂商接入（我的决定）**：基于 LangChain 的 chat model 和 `init_chat_model` 实现，不引入单独的代理库。平台本来就依赖它，LangChain 支持的厂商即平台支持的厂商；`openai_compatible` 类型覆盖自建和其他兼容服务。对外端点做的事情是 OpenAI 格式与 LangChain 消息之间的互转。已知上限：个别厂商的专有参数透传不了，遇到再按厂商补。
- **密钥**：厂商密钥只存在 gateway 里，调用方只拿平台的 API key。
- **回退**：主模型报可重试错误（限流、超时、5xx）时按 `fallbacks` 顺序尝试。
- **限流**：按 API key 和 project 限制每分钟请求数，计数器放 Redis。
- **用量**：第一阶段每次调用记录四类 token 数，累计到 run 上（进程内）或写结构化日志（对外端点）。第二阶段起每次调用都是一条 `llm` span，带成本，gateway 的用量看板、按 key / project 的预算上限都建在 span 之上。

第一阶段不做：embeddings 等其他端点、Anthropic 格式的入口、响应缓存、按权重的负载均衡、内容护栏。

### 6.12 第一阶段的交付顺序

第一阶段范围较大，实施计划按下面的顺序切里程碑，每个都能独立演示：

1. 骨架、tenancy、鉴权。
2. gateway 的厂商和模型配置 + 进程内调用；MCP、skill、agent 及版本。
3. harness、run 队列、worker、流式、HITL（含子 agent）。
4. UI 和 playground。
5. gateway 对外端点、限流。
6. compose 发布物和文档。

## 7. 后续阶段（方向性，各阶段开工前单独细化）

### 第二阶段：观测

- `spans` 表：`trace_id`、`span_id`、`parent_span_id`、种类（agent / llm / tool / retriever / chain）、起止时间、状态、输入输出、模型、四类 token（input、output、cache_read、cache_write）、成本、属性；并关联 `run_id`、`thread_id`、`agent_version_id`。按时间做原生分区，保留期靠删分区实现。
- 平台内的 agent 通过 LangChain callback 直接写 span。
- 外部 agent：登记为 `kind = external`，通过 OTLP/HTTP 上报，按 OpenTelemetry GenAI 语义约定解析。
- 成本：内置一份模型价格表，可在项目级覆盖。
- gateway 的每次调用（含对外端点进来的）写一条 `llm` span。在此之上做 gateway 用量看板，以及按 API key / project 的预算上限（超限拒绝调用）。
- `scores` 表：统一承载人工反馈、API 打分、eval 结果，挂在 trace / span / run 上。
- UI：trace 列表与树形视图、thread 视图、过滤、成本 / 延迟 / 错误率看板。
- 已知上限：span 存 Postgres。SaaS 量级上来后换 ClickHouse，届时把读写收拢到一个存储接口后面，现在不预先抽象。

### 第三阶段：Eval

- 数据集和样本，样本可以从 trace 一键生成。
- Evaluator 两类：规则类（精确匹配、正则、JSON schema、是否调用了期望的工具）和 LLM 评审（提示词模板 + 模型 + 结构化输出）。
- 实验 = 数据集 × 指定的 agent 版本 × 一组 evaluator。执行复用 run 队列（run 带来源标记），结果写 `scores` 并链接到 trace。
- 实验之间并排对比，逐样本看变好 / 变差。
- 之后再做：线上采样评测、多轮对话的用户模拟器、外部 agent 的评测。

### 第四阶段：Auto improve

- 输入：负面反馈、失败的 eval 样本、报错的 trace。
- 归因：LLM 把失败归类（提示词、工具、知识缺失、超出范围、无效反馈）并聚成可复用的失败模式；引用的证据必须是真实 span 内容的子串，否则丢弃。
- 产出：一个候选 agent 版本（先只改提示词，之后扩到工具和 skill 配置），不直接发布。
- 验证：基线版本和候选版本在同一数据集上各跑一次实验，报告修复和退化的样本；失败样本沉淀进数据集作为回归用例。
- 发布必须经人工批准。自动晋升策略以后再议。

### 第五阶段：SaaS

- 启用 RLS；OIDC / SSO；注册流程。
- **邮箱所有权验证（上线前必须完成）**：第一阶段不发邮件，邀请链接交给邀请人转交，自助注册也不验证邮箱，所以 owner 可以用不属于自己的邮箱地址建账号。自托管下 owner 可信且注册默认关闭，可以接受；SaaS 不行。届时邀请和注册都要经邮件确认。
- 邀请的列表与撤销接口；邀请记录创建者（现在移除 owner 时会作废该 org 全部待用邀请，是有意的粗粒度做法）。
- 计量（run 数、token、span 数、存储）、配额与限流、计费。
- 开源边界（我的决定）：核心仓库全部 Apache-2.0，功能不阉割；计费对接和运营工具放在单独的私有仓库里，以依赖核心的方式构建 SaaS 镜像。

## 8. 留给实现者的

- 各表的完整列、索引、枚举值。
- UI 的页面布局和交互细节。
- middleware 的具体选型与参数默认值。
- 事件合并写入的批量策略和各类超时的默认值。
- Python 包内的目录划分。

## 9. 待产品负责人确认的决定（汇总）

1. （已定）产品名暂定 Box Elephant，仓库名 `box-elephant`。
2. （已定）许可证 Apache-2.0。
3. 前端用 React（原内部系统是 Vue）。
4. （已定）带 Redis：Postgres 做真相源，Redis 做唤醒、取消和流式缓冲。
5. 运行 API 的线格式跟随 LangGraph Server 子集。
6. Skill 的脚本第一阶段不执行。
7. MCP 只支持远程 HTTP，不支持 stdio；连接按 run 建立。
8. 开源边界：核心功能全开源，SaaS 运营部分私有。
9. agent 版本把 skill 和子 agent 固定到具体版本，对方升级后父 agent 要重新发布（6.1）。
10. （已定）子 agent 内可以审批和提问，子 agent 作为共享 checkpointer 的子图运行（6.4、6.7）。内置 `ask_user` 工具进第一阶段。
11. 转发凭据加密暂存在 run 上，run 结束或中断即清空，恢复时需重传（6.3）。
12. org 成员可见 org 下全部 project；自助注册默认关闭（5.3）。
13. LLM gateway 基于 LangChain 的模型层实现，不引入单独的代理库；对外只提供 OpenAI Chat Completions 格式的入口（6.11）。
14. gateway 的成本统计和预算上限放在第二阶段，和 span 一起做；第一阶段只有接入、回退、限流（6.11）。
