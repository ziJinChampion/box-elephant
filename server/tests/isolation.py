from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from httpx import AsyncClient


@dataclass(frozen=True)
class IsolationCase:
    name: str
    create: Callable[[AsyncClient], Awaitable[str]]  # 用 project A 的 client 创建资源，返回资源 id
    item: Callable[[str], tuple[str, str]]  # 给定 id，返回 (HTTP 方法, URL)
    list_url: str  # 列表接口，返回带 "id" 字段的对象数组


ISOLATION_CASES: list[IsolationCase] = []


def register(case: IsolationCase) -> None:
    for existing in ISOLATION_CASES:
        if existing.name == case.name:
            if existing.create.__module__ == case.create.__module__:
                return  # same module imported twice
            raise ValueError(f"isolation case {case.name!r} already registered")
    ISOLATION_CASES.append(case)
