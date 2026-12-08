# M2 遗留事项

> 来自 M2 各任务审查、自动安全审查和最终审查中判定为“可暂缓”的问题。括号里是建议处理的里程碑。写 M3 及之后的计划时逐条纳入或关闭。

## M3（运行时）必须知道的接口约定

- `gateway.service.get_chat_model` 带回退时返回 `RunnableWithFallbacks`，类型是 `BaseChatModel | RunnableWithFallbacks[...]`（`ChatModel`）；`bind_tools` 对两者都可用。
- `get_chat_model` 每次为 `openai_compatible` 新建一个受防护的 HTTP 客户端，无人关闭；anthropic 的异步客户端同样。M3 在一次运行结束时统一关闭（客户端生命周期归 M3）。构造备用模型中途失败时，已建好的主模型客户端也要关。
- openai SDK 默认单请求超时 600 秒、重试 2 次，会覆盖受防护客户端的 30 秒；M3 构造模型时显式设置 `timeout` 和 `max_retries`。
- `mcp_servers.service` 的 create / PATCH / `refresh` 会在出站请求前提交调用方的会话（避免出站期间占用连接）。M3 调用 `refresh` 前不得有未提交的写入。
- 归档语义不一致：`load_agent_version` 读得到已归档的 agent（计划规定），`load_skill_version`、`get_chat_model`、`get_server` 读不到已归档的资源。旧 agent 版本固定了已归档的 skill / 模型 / MCP server 时，运行时如何报错需 M3 明确设计。
- 请求体上限中间件（`body_limit.py`）在响应开始后读到超限请求体会中断连接；M3 加 SSE / 流式端点时，响应开始后应停止计数而不是抛错。
- `outbound.guarded_client` 不能跨厂商 / 跨租户共享（连接池按主机分开且无上限）；若 M3 改成长生命周期客户端，需重新评估。
- skill 文件路径目前只作数据库键；若 M3 要解压到磁盘，需额外拒绝 `:`、控制字符等 Windows 风格路径。

## 暂缓的问题

- `POST /models/{id}/test`：构造模型时除 `Invalid` 外的异常现在返回 500，计划要求一律 `ok=false`。修法：提交之后的构造阶段 `except SQLAlchemyError: raise`，其余 `except Exception` 转成 `ok=false`（错误信息先 `redact` 再截断）。（M3）
- MCP 返回超大 JSON 响应时，mcp 1.30 吞掉读取错误，结果只表现为 20 秒超时；内存有上限。（观察）
- DNS 解析失败在创建 MCP server 时报 `destination not allowed`，提示不够清楚。（M7 UI）
- DNS 超时后 `getaddrinfo` 线程不会被取消，大量慢解析可能占满默认线程池（仅在防护开启时）。（M6）
- SSRF 防护默认关闭（`BE_ALLOW_PRIVATE_NETWORK=true`，自托管默认）；SaaS 部署必须设为 `false`，写进部署文档。（M6）
- skill 上传的文件字段不在 OpenAPI 文档里（处理函数自己读表单），可用 `openapi_extra` 补回。（M7）
- skill 上传路由的放宽上限靠 `app.py` 里的路径正则匹配，未考虑 `root_path`；改路由时同步修改。（M6）
- agent 发布时 `_check_tree` 最坏约 840 次查询且持有行锁；有界，需要时改为按层 `IN` 查询。（观察）
- 嵌套固定引用缺失时返回 404 而非 422；只有物理删除才会触发，当前只归档。（观察）
- MCP 测试 fixture 端口用“绑定后释放”的方式选取，有极低的抢占风险。（观察）
