from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from httpx import AsyncClient


@dataclass(frozen=True)
class IsolationCase:
    name: str
    table: str  # 该用例覆盖的表名
    create: Callable[[AsyncClient], Awaitable[str]]  # 用 project A 的 client 创建资源，返回资源 id
    item: Callable[[str], tuple[str, str]]  # 给定 id，返回 (HTTP 方法, URL)
    list_url: str  # 列表接口，返回带 "id" 字段的对象数组


ISOLATION_CASES: list[IsolationCase] = []

# 只能通过父资源路由访问的子表：{子表: 父表}。
CHILD_TABLES: dict[str, str] = {
    "skill_versions": "skills",
    "skill_files": "skills",
    "agent_versions": "agents",
    "runs": "threads",
}


def register(case: IsolationCase) -> None:
    if any(c.name == case.name for c in ISOLATION_CASES):
        raise ValueError(f"isolation case {case.name!r} already registered")
    ISOLATION_CASES.append(case)
