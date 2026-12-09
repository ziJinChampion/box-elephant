from fastapi.routing import APIRoute, iter_route_contexts

from box_elephant.db import Base, ProjectScoped, get_session
from box_elephant.tenancy.scope import AUTH_DEPENDENCIES, project_scope
from tests.isolation import CHILD_TABLES, ISOLATION_CASES

# 不属于任何 project 的表。往这里加表需要在评审中说明理由。
GLOBAL_TABLES = {
    "orgs",
    "projects",
    "users",
    "memberships",
    "sessions",
    "invites",
    "alembic_version",
}

# 不需要登录的路由。往这里加路由需要在评审中说明理由。
PUBLIC_ROUTES = {
    ("GET", "/healthz"),
    ("GET", "/api/v1/setup"),
    ("POST", "/api/v1/setup"),
    ("POST", "/api/v1/auth/login"),
    ("POST", "/api/v1/auth/signup"),
    ("POST", "/api/v1/auth/accept-invite"),
}


def _api_routes(app):
    # app.routes holds included routers unflattened (FastAPI >= 0.165); iterating it directly
    # would only see routes declared on the app itself.
    routes = [
        rc for rc in iter_route_contexts(app.routes) if isinstance(rc.original_route, APIRoute)
    ]
    assert any(rc.path.startswith("/api/") for rc in routes), "route walk found no API routes"
    return routes


def _all_dependency_calls(dependant) -> set:
    calls = {dependant.call}
    for sub in dependant.dependencies:
        calls |= _all_dependency_calls(sub)
    return calls


def test_every_table_is_project_scoped_or_explicitly_global(app):
    for mapper in Base.registry.mappers:
        table = mapper.local_table.name
        if table in GLOBAL_TABLES:
            continue
        assert issubclass(mapper.class_, ProjectScoped), (
            f"表 {table} 没有 project_id；继承 ProjectScoped，或加入 GLOBAL_TABLES 并说明理由"
        )


def test_every_route_requires_auth_or_is_explicitly_public(app):
    for route in _api_routes(app):
        for method in route.methods - {"HEAD", "OPTIONS"}:
            if (method, route.path) in PUBLIC_ROUTES:
                continue
            calls = _all_dependency_calls(route.dependant)
            assert calls & AUTH_DEPENDENCIES, f"{method} {route.path} 没有任何鉴权依赖"


def _all_dependants(dependant) -> list:
    found = [dependant]
    for sub in dependant.dependencies:
        found += _all_dependants(sub)
    return found


def test_no_route_uses_request_scoped_session(app):
    # Depends(get_session) without scope="function" commits after the response is sent, so a
    # failed commit would be reported as success. Every session must come from SessionDep.
    seen = 0
    for route in _api_routes(app):
        for dep in _all_dependants(route.dependant):
            if dep.call is get_session:
                seen += 1
                assert dep.scope == "function", (
                    f"{route.path}: {dep.name} 用了 Depends(get_session)；改用 SessionDep"
                )
    assert seen, "no route reaches get_session; the walk is broken"


def test_every_project_scoped_table_has_isolation_case(app):
    scoped_tables = {
        m.local_table.name for m in Base.registry.mappers if issubclass(m.class_, ProjectScoped)
    }
    covered = {case.table for case in ISOLATION_CASES}
    assert scoped_tables <= covered | CHILD_TABLES.keys(), (
        f"没有隔离用例的表: {scoped_tables - covered - CHILD_TABLES.keys()}"
    )
    assert set(CHILD_TABLES.values()) <= covered, "CHILD_TABLES 的父表必须有隔离用例"


def test_table_walk_is_not_vacuous(app):
    assert [m for m in Base.registry.mappers if m.local_table.name not in GLOBAL_TABLES]


EXCLUDED_PREFIXES = ("/api/v1/auth", "/api/v1/orgs/", "/api/v1/setup", "/healthz")


def test_resource_routes_require_project_scope(app):
    checked = 0
    for route in _api_routes(app):
        if route.path.startswith(EXCLUDED_PREFIXES):
            continue
        checked += 1
        assert project_scope in _all_dependency_calls(route.dependant), (
            f"{route.path} 没有 project_scope 依赖"
        )
    assert checked, "no resource routes checked"


def test_no_websocket_routes_or_mounts(app):
    from starlette.routing import Mount, WebSocketRoute

    for rc in iter_route_contexts(app.routes):
        assert not isinstance(rc.original_route, Mount | WebSocketRoute), (
            f"{rc.path}: 新增 WebSocket 路由或 Mount 的里程碑，必须先把鉴权和作用域检查"
            "扩展到它们，再放开这条断言"
        )
