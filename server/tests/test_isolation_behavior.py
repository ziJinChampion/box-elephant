import pytest

import tests.tenancy.test_api_keys_isolation  # noqa: F401  注册用例
from box_elephant.tenancy.models import Project
from tests.factories import _new_client, project_client
from tests.isolation import ISOLATION_CASES


@pytest.mark.parametrize("variant", ["other_org", "same_org_other_project"])
@pytest.mark.parametrize("case", ISOLATION_CASES, ids=lambda c: c.name)
async def test_resource_invisible_from_other_project(app, db, case, variant):
    client_a, project_a = await project_client(app, db)
    if variant == "other_org":
        client_b, _ = await project_client(app, db)
    else:
        # Same user, same session, second project in the same org: catches org-level filtering.
        other = Project(org_id=project_a.org_id, name="other")
        db.add(other)
        await db.commit()
        client_b = _new_client(app)
        client_b.cookies = client_a.cookies
        client_b.headers["X-Project-Id"] = str(other.id)
    resource_id = await case.create(client_a)

    method, url = case.item(resource_id)
    assert (await client_b.request(method, url)).status_code == 404
    assert resource_id not in [r["id"] for r in (await client_b.get(case.list_url)).json()]
    assert resource_id in [r["id"] for r in (await client_a.get(case.list_url)).json()]


def test_registry_is_not_empty():
    assert ISOLATION_CASES
