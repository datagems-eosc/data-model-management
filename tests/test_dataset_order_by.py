"""The dataset search's orderBy values: which are passed on to MoMa, which are refused."""

import httpx
import pytest
from fastapi.testclient import TestClient

import dmm_api.resources.security as security
from dmm_api.main import app

TOKEN = {"Authorization": "Bearer token"}
SEARCH = "/api/v1/dataset/search"
SORT_FIELDS = [
    "id",
    "name",
    "headline",
    "size",
    "version",
    "datePublished",
    "uploadedBy",
    "status",
]


@pytest.fixture
def client():
    app.dependency_overrides[security.require_app_scope] = lambda: {}
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def moma(monkeypatch):
    """Records the query parameters of each MoMa search; finds nothing."""
    searches = []

    async def get(self, url, params=None, **kwargs):
        searches.append(params)
        return httpx.Response(
            200,
            json={"datasets": [], "page": 1, "pageSize": 25, "total": 0},
            request=httpx.Request("GET", url),
        )

    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    return searches


def _order_by(params):
    return [value for key, value in params if key == "orderBy"]


@pytest.mark.parametrize("field", SORT_FIELDS)
def test_each_sort_field_is_passed_on_to_moma(client, moma, field):
    response = client.get(SEARCH, params={"orderBy": field}, headers=TOKEN)

    assert response.status_code == 200
    assert len(moma) == 1
    assert _order_by(moma[0]) == [field]


def test_several_sort_fields_are_passed_on_in_order(client, moma):
    response = client.get(
        SEARCH, params=[("orderBy", "status"), ("orderBy", "size")], headers=TOKEN
    )

    assert response.status_code == 200
    assert len(moma) == 1
    assert _order_by(moma[0]) == ["status", "size"]


def test_license_is_not_a_sort_field(client, moma):
    response = client.get(SEARCH, params={"orderBy": "license"}, headers=TOKEN)

    assert response.status_code == 422
    (error,) = response.json()["detail"]
    assert error["loc"] == ["query", "orderBy", 0]
    assert error["input"] == "license"
    assert error["ctx"]["expected"] == (
        "'id', 'name', 'headline', 'size', 'version', "
        "'datePublished', 'uploadedBy' or 'status'"
    )
    assert moma == []
