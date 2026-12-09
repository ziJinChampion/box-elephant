"""Human in the loop and subagents driven through `langgraph-sdk`, with the model on `llm`."""

from typing import Any

import httpx
import pytest

from tests.runtime.test_sdk_compat import AGENT, MSG, collect, echo_then_done, sdk, sdk_setup

PARENT = "parent"
APPROVE = {"type": "approve"}


def delegate_then_echo(messages: list[dict[str, Any]]) -> dict[str, Any]:
    """The parent (asked "hi") delegates to `bot`; `bot` (asked the task) calls echo; both
    answer `done` once they see a tool result."""
    if messages[-1]["role"] == "tool":
        return {"content": "done"}
    task = next(m["content"] for m in messages if m["role"] == "user")
    if task == "hi":
        name, args = f"agent__{AGENT}", {"task": "say ping"}
    else:
        name, args = "mcp__srv__echo", {"text": "ping"}
    return {"content": "", "tool_calls": [{"id": f"call_{task}", "name": name, "arguments": args}]}


async def test_approval_flow_with_sdk(app, db, live_app, llm, mcp_server, worker):
    key = await sdk_setup(app, db, llm, mcp_server, require_approval=["*"])
    llm.script(echo_then_done)
    async with sdk(live_app, key) as client:
        thread_id = (await client.threads.create())["thread_id"]
        parts = await collect(
            client.runs.stream(
                thread_id, AGENT, input={"messages": [MSG]}, stream_mode=["values", "updates"]
            )
        )
        assert any(p.event == "updates" and "__interrupt__" in p.data for p in parts)
        assert parts[-1].event == "end" and parts[-1].data["status"] == "interrupted"
        assert mcp_server.calls == []
        (intr,) = (await client.threads.get_state(thread_id))["interrupts"]
        assert intr["value"]["name"] == "mcp__srv__echo" and intr["agent_path"] == [AGENT]

        parts = await collect(
            client.runs.stream(thread_id, AGENT, command={"resume": {intr["id"]: APPROVE}})
        )
        assert parts[-1].event == "end" and parts[-1].data["status"] == "success"
        assert mcp_server.calls == [("echo", {"text": "ping"})]
        assert (await client.threads.get(thread_id))["status"] == "idle"
        assert (await client.threads.get_state(thread_id))["interrupts"] == []


async def test_subagent_approval_flow_with_sdk(app, db, live_app, llm, mcp_server, worker):
    key = await sdk_setup(app, db, llm, mcp_server, require_approval=["echo"], parent=PARENT)
    llm.script(delegate_then_echo)
    async with sdk(live_app, key) as client:
        thread_id = (await client.threads.create())["thread_id"]
        parts = await collect(
            client.runs.stream(
                thread_id,
                PARENT,
                input={"messages": [MSG]},
                stream_mode=["values", "updates"],
                stream_subgraphs=True,
            )
        )
        assert parts[-1].event == "end" and parts[-1].data["status"] == "interrupted"
        (intr,) = (await client.threads.get_state(thread_id))["interrupts"]
        assert intr["value"]["name"] == "mcp__srv__echo"
        assert intr["agent_path"] == [PARENT, AGENT]

        parts = await collect(
            client.runs.stream(
                thread_id,
                PARENT,
                command={"resume": {intr["id"]: APPROVE}},
                stream_subgraphs=True,
            )
        )
        assert parts[-1].event == "end" and parts[-1].data["status"] == "success"
        assert mcp_server.calls == [("echo", {"text": "ping"})]
        messages = (await client.threads.get_state(thread_id))["values"]["messages"]
        assert [m["type"] for m in messages] == ["human", "ai", "tool", "ai"]
        assert messages[2]["name"] == f"agent__{AGENT}" and messages[2]["content"] == "done"
        assert (await client.threads.get(thread_id))["status"] == "idle"


async def test_invalid_resume_is_a_client_error(app, db, live_app, llm, mcp_server, worker):
    key = await sdk_setup(app, db, llm, mcp_server, require_approval=["*"])
    llm.script(echo_then_done)
    async with sdk(live_app, key) as client:
        thread_id = (await client.threads.create())["thread_id"]
        await collect(client.runs.stream(thread_id, AGENT, input={"messages": [MSG]}))
        assert (await client.threads.get(thread_id))["status"] == "interrupted"
        with pytest.raises(httpx.HTTPStatusError) as err:
            await collect(
                client.runs.stream(thread_id, AGENT, command={"resume": {"nope": APPROVE}})
            )
        assert err.value.response.status_code == 422
        assert len((await client.threads.get_state(thread_id))["interrupts"]) == 1
