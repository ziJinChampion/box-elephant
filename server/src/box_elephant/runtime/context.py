"""The graph's run context; a leaf module so tools and middleware can type against it."""

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field

from langchain_core.callbacks import UsageMetadataCallbackHandler

from box_elephant.tenancy.scope import Scope


@dataclass
class RunContext:
    """Passed to the graph as its context; never checkpointed."""

    scope: Scope
    run_id: uuid.UUID
    forward: Mapping[str, str]  # the run's context (plaintext)
    usage: UsageMetadataCallbackHandler
    usage_base: int  # tokens used by earlier attempts of this run
    token_limit: int  # the top-level agent's max_tokens_per_run
    secrets: list[str]  # model keys, MCP header values, forward values; for redaction
    interrupt_paths: dict[str, list[str]] = field(default_factory=dict)  # used from M3b

    def tokens_used(self) -> int:
        return self.usage_base + sum(u["total_tokens"] for u in self.usage.usage_metadata.values())
