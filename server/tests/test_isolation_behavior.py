import pytest

import tests.tenancy.test_api_keys_isolation  # noqa: F401  注册用例
from tests.factories import project_client
from tests.isolation import ISOLATION_CASES


@pytest.mark.parametrize("case", ISOLATION_CASES, ids=lambda c: c.name)
async def test_resource_invisible_from_other_project(app, db, case):
    client_a, _ = await project_client(app, db)
    client_b, _ = await project_client(app, db)
    resource_id = await case.create(client_a)

    method, url = case.item(resource_id)
    assert (await client_b.request(method, url)).status_code == 404
    assert resource_id not in [r["id"] for r in (await client_b.get(case.list_url)).json()]
    assert resource_id in [r["id"] for r in (await client_a.get(case.list_url)).json()]


def test_registry_is_not_empty():
    assert ISOLATION_CASES
