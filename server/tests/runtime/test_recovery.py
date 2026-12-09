"""Crash recovery and graceful shutdown of a real `serve --role worker` process."""

import asyncio
import os
import signal
import subprocess
import sys
import uuid

from box_elephant.settings import get_settings
from tests.conftest import wait_for_status
from tests.runtime.test_sdk_compat import (
    AGENT,
    MODES,
    MSG,
    collect,
    echo_then_done,
    sdk,
    sdk_setup,
    until,
)
from tests.runtime.test_worker import Running

FAST = {
    "BE_POLL_INTERVAL_SECONDS": "0.2",
    "BE_HEARTBEAT_INTERVAL_SECONDS": "0.3",
    "BE_HEARTBEAT_TIMEOUT_SECONDS": "1.5",
    "BE_SWEEP_INTERVAL_SECONDS": "0.3",
}


def start_worker_process() -> subprocess.Popen[bytes]:
    # The session fixtures put BE_DATABASE_URL, BE_REDIS_URL and BE_SECRET_KEY in os.environ.
    return subprocess.Popen(
        [sys.executable, "-m", "box_elephant.cli", "serve", "--role", "worker"],
        env={**os.environ, **FAST},
    )


async def test_run_survives_worker_process_kill(app, db, live_app, llm, mcp_server, monkeypatch):
    key = await sdk_setup(app, db, llm, mcp_server)
    llm.script(echo_then_done)
    llm.hold_from(2)
    proc = start_worker_process()
    try:
        async with sdk(live_app, key) as client:
            thread_id = (await client.threads.create())["thread_id"]
            stream = asyncio.create_task(
                collect(
                    client.runs.stream(
                        thread_id, AGENT, input={"messages": [MSG]}, stream_mode=MODES
                    )
                )
            )
            # The tool ran and its checkpoint is saved; the second model call is held.
            await until(lambda: len(llm.requests) == 2, timeout=30)
            proc.kill()
            await asyncio.to_thread(proc.wait)
            run_ref = (await client.runs.list(thread_id))[0]["run_id"]
            run_id = uuid.UUID(run_ref)
            assert (await wait_for_status(db, run_id, "running")).attempts == 1

            for name, value in FAST.items():
                monkeypatch.setenv(name, value)
            get_settings.cache_clear()
            async with Running():
                llm.release()
                row = await wait_for_status(db, run_id, "success", timeout=30)
                live = await stream
                replay = await collect(client.runs.join_stream(thread_id, run_ref))
                state = await client.threads.get_state(thread_id)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()

    assert row.attempts == 2
    # The first model call was not redone: only it saw nothing but the user message.
    roles = [[m["role"] for m in r["messages"] if m["role"] != "system"] for r in llm.requests]
    first_calls = [r for r in roles if r == ["user"]]
    assert len(first_calls) == 1
    assert [m["type"] for m in state["values"]["messages"]].count("tool") == 1
    events = [p.event for p in replay]
    metadata = [i for i, e in enumerate(events) if e == "metadata"]
    assert [replay[i].data["attempt"] for i in metadata] == [1, 2]
    assert events[metadata[1] + 1] == "values"
    assert live[-1].event == "end" and live[-1].data["status"] == "success"


async def test_worker_role_process_exits_cleanly_on_sigterm(app, db, live_app, llm, mcp_server):
    key = await sdk_setup(app, db, llm, mcp_server)
    llm.hold_from(1)
    proc = start_worker_process()
    try:
        async with sdk(live_app, key) as client:
            thread_id = (await client.threads.create())["thread_id"]
            run = await client.runs.create(thread_id, AGENT, input={"messages": [MSG]})
        await until(lambda: len(llm.requests) == 1, timeout=30)
        proc.send_signal(signal.SIGTERM)
        assert await asyncio.to_thread(proc.wait, 10) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    await wait_for_status(db, uuid.UUID(run["run_id"]), "pending")
