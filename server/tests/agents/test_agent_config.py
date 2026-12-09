import uuid

import pytest
from pydantic import ValidationError

from box_elephant.agents.schemas import AgentConfig

M = str(uuid.uuid4())


def _u() -> str:
    return str(uuid.uuid4())


def test_defaults():
    cfg = AgentConfig.model_validate({"model": M})
    assert str(cfg.model) == M
    assert cfg.limits.max_steps == 50
    assert cfg.limits.max_tokens_per_run == 200_000
    assert cfg.ask_user is False
    assert cfg.system_prompt == ""
    assert cfg.mcp_servers == [] and cfg.skills == [] and cfg.subagents == []
    assert cfg.params.temperature is None


@pytest.mark.parametrize(
    "data",
    [
        {"model": M, "bogus": 1},
        {"model": M, "params": {"temperature": 1, "bogus": 1}},
        {"model": M, "mcp_servers": [{"server": _u(), "bogus": 1}]},
        {"model": M, "skills": [{"skill": _u(), "bogus": 1}]},
        {"model": M, "subagents": [{"agent": _u(), "description": "d", "bogus": 1}]},
        {"model": M, "limits": {"bogus": 1}},
    ],
)
def test_unknown_field_is_rejected(data):
    with pytest.raises(ValidationError):
        AgentConfig.model_validate(data)


@pytest.mark.parametrize(
    "extra",
    [
        {"limits": {"max_steps": 0}},
        {"limits": {"max_steps": 501}},
        {"limits": {"max_tokens_per_run": 999}},
        {"limits": {"max_tokens_per_run": 10_000_001}},
        {"system_prompt": "x" * 100_001},
        {"params": {"temperature": 2.5}},
        {"mcp_servers": [{"server": _u()} for _ in range(21)]},
        {"mcp_servers": [{"server": _u(), "tools": []}]},
        {"mcp_servers": [{"server": _u(), "tools": ["a", "a"]}]},
        {"mcp_servers": [{"server": _u(), "tools": [""]}]},
        {"mcp_servers": [{"server": _u(), "tools": [f"t{i}" for i in range(201)]}]},
        {"mcp_servers": [{"server": _u(), "require_approval": ["*"] * 51}]},
        {"mcp_servers": [{"server": _u(), "require_approval": [""]}]},
        {"mcp_servers": [{"server": _u(), "require_approval": ["x" * 201]}]},
        {"skills": [{"skill": _u()} for _ in range(21)]},
        {"subagents": [{"agent": _u(), "description": "d"} for _ in range(21)]},
        {"subagents": [{"agent": _u(), "description": ""}]},
        {"subagents": [{"agent": _u(), "description": "x" * 1025}]},
        {"skills": [{"skill": _u(), "version": 0}]},
        {"subagents": [{"agent": _u(), "description": "d", "version": 0}]},
    ],
)
def test_bounds(extra):
    with pytest.raises(ValidationError):
        AgentConfig.model_validate({"model": M, **extra})


def test_bounds_accept_edges():
    AgentConfig.model_validate(
        {
            "model": M,
            "system_prompt": "x" * 100_000,
            "limits": {"max_steps": 500, "max_tokens_per_run": 1_000},
            "mcp_servers": [{"server": _u(), "tools": ["a"]} for _ in range(20)],
        }
    )


@pytest.mark.parametrize(
    "extra",
    [
        lambda u: {"mcp_servers": [{"server": u}, {"server": u, "tools": ["a"]}]},
        lambda u: {"skills": [{"skill": u}, {"skill": u, "version": 1}]},
        lambda u: {
            "subagents": [{"agent": u, "description": "a"}, {"agent": u, "description": "b"}]
        },
    ],
)
def test_duplicates_rejected(extra):
    with pytest.raises(ValidationError):
        AgentConfig.model_validate({"model": M, **extra(_u())})


def test_compact_at_tokens_default_and_bounds():
    assert AgentConfig.model_validate({"model": M}).limits.compact_at_tokens == 100_000
    for bad in (999, 2_000_001):
        with pytest.raises(ValidationError):
            AgentConfig.model_validate({"model": M, "limits": {"compact_at_tokens": bad}})
    # Versions stored before the key existed still load.
    old = AgentConfig.model_validate(
        {"model": M, "limits": {"max_steps": 5, "max_tokens_per_run": 5_000}}
    )
    assert old.limits.compact_at_tokens == 100_000


def test_subagent_require_approval_defaults_false():
    cfg = AgentConfig.model_validate(
        {"model": M, "subagents": [{"agent": _u(), "description": "d", "version": 1}]}
    )
    assert cfg.subagents[0].require_approval is False
