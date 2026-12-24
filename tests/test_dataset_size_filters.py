"""The dataset search's size filters and size properties, as passed on to MoMa."""

import httpx
import pytest
from fastapi.testclient import TestClient

import dmm_api.resources.security as security
from dmm_api.main import app

TOKEN = {"Authorization": "Bearer token"}
SEARCH = "/api/v1/dataset/search"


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


def _values(params, key):
    return [value for name, value in params if name == key]


@pytest.mark.parametrize(
    "query, sent",
    [
        ({"minSizeBytes": 1000}, {"minSizeBytes": [1000], "maxSizeBytes": []}),
        ({"maxSizeBytes": 5000}, {"minSizeBytes": [], "maxSizeBytes": [5000]}),
        (
            {"minSizeBytes": 1000, "maxSizeBytes": 5000},
            {"minSizeBytes": [1000], "maxSizeBytes": [5000]},
        ),
        (
            {"minSizeBytes": 0, "maxSizeBytes": 0},
            {"minSizeBytes": [0], "maxSizeBytes": [0]},
        ),
        (
            {"minSizeBytes": 4096, "maxSizeBytes": 4096},
            {"minSizeBytes": [4096], "maxSizeBytes": [4096]},
        ),
        ({}, {"minSizeBytes": [], "maxSizeBytes": []}),
    ],
)
def test_the_size_bounds_given_are_passed_on_to_moma(client, moma, query, sent):
    response = client.get(SEARCH, params=query, headers=TOKEN)

    assert response.status_code == 200, response.text
    (params,) = moma
    assert {key: _values(params, key) for key in sent} == sent


def test_a_minimum_above_the_maximum_is_refused(client, moma):
    response = client.get(
        SEARCH, params={"minSizeBytes": 5001, "maxSizeBytes": 5000}, headers=TOKEN
    )

    assert response.status_code == 400
    assert response.json()["error"] == (
        "minSizeBytes must not be greater than maxSizeBytes."
    )
    assert moma == []


@pytest.mark.parametrize("name", ["minSizeBytes", "maxSizeBytes"])
def test_a_negative_size_bound_is_refused(client, moma, name):
    response = client.get(SEARCH, params={name: -1}, headers=TOKEN)

    assert response.status_code == 422
    (error,) = response.json()["detail"]
    assert error["loc"] == ["query", name]
    assert error["type"] == "greater_than_equal"
    assert moma == []


@pytest.mark.parametrize("prop", ["size", "encodingFormat"])
def test_the_size_properties_can_be_requested(client, moma, prop):
    response = client.get(SEARCH, params={"properties": prop}, headers=TOKEN)

    assert response.status_code == 200, response.text
    (params,) = moma
    assert _values(params, "properties") == [prop]
