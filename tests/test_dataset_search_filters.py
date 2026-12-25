"""The dataset search's filters: what they send to MoMa, and which values are refused.

Covered here: nodeIds, types, publishedFrom, publishedTo, status, direction,
like, license, uploadedBy, fieldsOfScience and mimeTypes.

Paging is in `test_dataset_search_paging.py`, sorting in `test_dataset_order_by.py`,
the size bounds in `test_dataset_size_filters.py` and `user_id` in
`test_dataset_user_filter.py`.
"""

import httpx
import pytest
from fastapi.testclient import TestClient

import dmm_api.resources.security as security
from dmm_api.main import app

TOKEN = {"Authorization": "Bearer token"}
SEARCH = "/api/v1/dataset/search"
NODE_A = "6f0b9a52-6a9f-4d0e-9d6b-1f6c2b9e0a11"
NODE_B = "0c8e3f4a-2b1d-4e5f-8a7b-9c0d1e2f3a44"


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
    "query, key, sent",
    [
        ([("nodeIds", NODE_A), ("nodeIds", NODE_B)], "nodeIds", [NODE_A, NODE_B]),
        ([("types", "CSV"), ("types", "PDF")], "types", ["CSV", "PDF"]),
        ([("publishedFrom", "2024-01-01")], "publishedFrom", ["2024-01-01"]),
        ([("publishedTo", "2024-12-31")], "publishedTo", ["2024-12-31"]),
        ([("status", "ready")], "status", ["ready"]),
        ([("status", "loaded")], "status", ["loaded"]),
        ([("status", "staged")], "status", ["staged"]),
        ([("like", "clim*")], "like", ["clim*"]),
        ([("license", "cc-by")], "license", ["cc-by"]),
        ([("uploadedBy", "user-42")], "uploadedBy", ["user-42"]),
        (
            [("fieldsOfScience", "Mathematics"), ("fieldsOfScience", "Physics")],
            "fieldsOfScience",
            ["Mathematics", "Physics"],
        ),
        (
            [("mimeTypes", "text/csv"), ("mimeTypes", "application/pdf")],
            "mimeTypes",
            ["text/csv", "application/pdf"],
        ),
        ([], "direction", ["asc"]),
        ([("direction", "1")], "direction", ["asc"]),
        ([("direction", "-1")], "direction", ["desc"]),
    ],
)
def test_each_filter_is_passed_on_to_moma(client, moma, query, key, sent):
    response = client.get(SEARCH, params=query, headers=TOKEN)

    assert response.status_code == 200, response.text
    (params,) = moma
    assert _values(params, key) == sent


@pytest.mark.parametrize(
    "key",
    [
        "nodeIds",
        "types",
        "publishedFrom",
        "publishedTo",
        "status",
        "like",
        "license",
        "uploadedBy",
        "fieldsOfScience",
        "mimeTypes",
    ],
)
def test_a_filter_not_given_is_not_sent(client, moma, key):
    response = client.get(SEARCH, headers=TOKEN)

    assert response.status_code == 200, response.text
    (params,) = moma
    assert _values(params, key) == []


@pytest.mark.parametrize(
    "key, value",
    [
        ("status", "archived"),
        ("status", "READY"),
        ("direction", "0"),
        ("direction", "2"),
        ("direction", "asc"),
        ("publishedFrom", "2024-13-01"),
        ("publishedTo", "31/12/2024"),
        ("types", "Spreadsheet"),
        ("mimeTypes", "text/x-unknown"),
    ],
)
def test_a_value_outside_the_documented_ones_is_refused(client, moma, key, value):
    response = client.get(SEARCH, params={key: value}, headers=TOKEN)

    assert response.status_code == 422
    (error,) = response.json()["detail"]
    assert error["loc"][:2] == ["query", key]
    assert error["input"] == value
    assert moma == []
