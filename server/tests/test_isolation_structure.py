from fastapi.routing import APIRoute, iter_route_contexts

from box_elephant.db import Base, ProjectScoped, get_session
from box_elephant.tenancy.scope import AUTH_DEPENDENCIES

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
