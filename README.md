# Box Elephant

An open-source agent platform: register, run, observe, evaluate and improve agents.

## Development

```bash
docker compose -f deploy/compose.dev.yaml up -d
cd server
export BE_DATABASE_URL=postgresql+asyncpg://box_elephant:box_elephant@localhost:5432/box_elephant
export BE_REDIS_URL=redis://localhost:6379/0
export BE_SECRET_KEY=dev-secret-key-change-me-0123456789  # at least 32 characters
uv run box-elephant serve
```

## Running agents

`box-elephant serve --role all|api|worker` picks the process role: `api` serves HTTP, `worker`
executes runs, `all` (the default) does both. Any number of each can run side by side; at least
one worker must be running at all times, or runs stay `pending`.

The run API is compatible with [`langgraph-sdk`](https://pypi.org/project/langgraph-sdk/), using
a project API key:

```python
from langgraph_sdk import get_client

client = get_client(url="http://localhost:8000/api/lg", api_key="be_…")
```

If a worker crashes, another worker picks the run up and continues from its latest checkpoint. A
tool call that was executing at the moment of the crash may run a second time, so tools must be
idempotent.

| Variable | Default | Meaning |
|---|---|---|
| `BE_ROLE` | `all` | Process role when `--role` is not given |
| `BE_WORKER_CONCURRENCY` | `10` | Runs one worker executes at once |
| `BE_POLL_INTERVAL_SECONDS` | `5` | How often an idle worker checks the queue |
| `BE_HEARTBEAT_INTERVAL_SECONDS` | `10` | How often a worker renews its running runs |
| `BE_HEARTBEAT_TIMEOUT_SECONDS` | `60` | Silence after which a run's worker is presumed dead (more than twice the interval) |
| `BE_SWEEP_INTERVAL_SECONDS` | `30` | How often workers look for runs of dead workers |
| `BE_RUN_MAX_ATTEMPTS` | `3` | Attempts before a run that keeps losing its worker ends in `error` |
| `BE_RUN_TIMEOUT_SECONDS` | `3600` | Wall-clock limit of one run |
| `BE_STREAM_TTL_SECONDS` | `600` | How long a finished run's event stream stays replayable |
| `BE_STREAM_MAXLEN` | `10000` | Events kept per run stream (oldest trimmed first) |
| `BE_CHECKPOINT_POOL_SIZE` | `10` | Database connections for checkpoints, per process |
| `BE_MODEL_TIMEOUT_SECONDS` | `120` | Timeout of one model request |
| `BE_MCP_TOOL_TIMEOUT_SECONDS` | `60` | Timeout of one MCP tool call |

## Human in the loop

A run pauses when the agent calls an MCP tool matching one of the mount's `require_approval`
patterns, calls `ask_user` (enabled by `ask_user: true`), or delegates to a subagent mounted with
`require_approval: true`. The run then ends `interrupted`; the pending items are under
`interrupts` in `GET /api/lg/threads/{id}/state`, each with `id`, `value`, `response_schema`,
`agent_path` (the agents from the top-level one down to the one asking) and `agent_version`.

To resume, start a new run whose `command.resume` maps interrupt IDs to answers:

```json
{"command": {"resume": {
  "<id-1>": {"type": "approve"},
  "<id-2>": {"type": "edit", "edited_action": {"name": "mcp__srv__echo", "args": {"text": "hi"}}},
  "<id-3>": {"type": "reject", "message": "not now"},
  "<id-4>": {"type": "respond", "message": "blue"}
}}}
```

`respond` answers `ask_user`; the other three answer approvals. You may answer only some of the
items; the run then ends `interrupted` again with the rest.

- `require_approval` patterns are fnmatch patterns, case-sensitive, matched against the MCP
  server's raw tool name (`echo`, not `mcp__srv__echo`).
- A resume run must send `context` again.
- A resume runs on the agent version that paused (each interrupt shows it as `agent_version`),
  even if a newer version has been published; explicitly requesting another version is a 409.
- If a resume run fails, is cancelled or times out after an answered tool has started, that item
  comes back pending with the same ID and must be answered again.
- Sending a new message to an `interrupted` thread abandons its pending items.
- `max_steps` and `max_tokens_per_run` apply per run; each resume starts counting from zero.

## Tests

Tests start their own PostgreSQL and Redis containers via Testcontainers (Docker required).

```bash
cd server
uv run pytest
```

## License

Apache-2.0
