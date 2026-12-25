"""The dataset search's paging: offset and count, served exactly or refused.

MoMa pages by page number and page size, at most 100 a page. The stub below
pages a 300-dataset catalogue the same way, so each test can check which
datasets come back, not only the parameters sent.
"""

import httpx
import pytest
from fastapi.testclient import TestClient

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources import dataset

TOKEN = {"Authorization": "Bearer token"}
SEARCH = "/api/v1/dataset/search"
CATALOGUE = [f"dataset-{i:03d}" for i in range(300)]


@pytest.fixture
def client():
    app.dependency_overrides[security.require_app_scope] = lambda: {}
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def moma(monkeypatch):
    """Pages the catalogue as MoMa does; records the query parameters."""
    searches = []

    async def get(self, url, params=None, **kwargs):
        searches.append(params)
        sent = dict(params)
        page, page_size = sent["page"], sent["pageSize"]
        assert 1 <= page_size <= 100, "MoMa refuses a page size above 100"
        start = (page - 1) * page_size
        items = CATALOGUE[start : start + page_size]
        return httpx.Response(
            200,
            json={
                "datasets": [{"nodes": [{"id": i}], "edges": []} for i in items],
                "page": page,
                "pageSize": page_size,
                "total": len(CATALOGUE),
            },
            request=httpx.Request("GET", url),
        )

    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    return searches


def _ids(body):
    return [d["nodes"][0]["id"] for d in body["datasets"]]


@pytest.mark.parametrize(
    "query, first, count",
    [
        ({}, 0, 25),
        ({"offset": 25}, 25, 25),
        ({"count": 10}, 0, 10),
        ({"offset": 30, "count": 10}, 30, 10),
        ({"offset": 200, "count": 100}, 200, 100),
        ({"offset": 290, "count": 10}, 290, 10),
        ({"offset": 0, "count": 1}, 0, 1),
        ({"offset": 7, "count": 1}, 7, 1),
    ],
)
def test_the_reply_starts_at_offset_and_holds_count_datasets(
    client, moma, query, first, count
):
    response = client.get(SEARCH, params=query, headers=TOKEN)

    assert response.status_code == 200, response.text
    body = response.json()
    assert _ids(body) == CATALOGUE[first : first + count]
    assert (body["offset"], body["count"], body["total"]) == (first, count, 300)


def test_the_last_page_holds_what_is_left(client, moma):
    response = client.get(SEARCH, params={"offset": 280, "count": 40}, headers=TOKEN)

    assert response.status_code == 200, response.text
    body = response.json()
    assert _ids(body) == CATALOGUE[280:300]
    assert (body["offset"], body["count"]) == (280, 20)


@pytest.mark.parametrize(
    "query, page_size",
    [
        ({"offset": 10}, 25),
        ({"offset": 10, "count": 25}, 25),
        ({"offset": 250, "count": 100}, 100),
        ({"offset": 15, "count": 10}, 10),
    ],
)
def test_an_offset_off_a_page_boundary_is_refused(client, moma, query, page_size):
    response = client.get(SEARCH, params=query, headers=TOKEN)

    assert response.status_code == 400
    assert response.json()["error"] == (
        f"offset must be a multiple of count ({page_size}): "
        "results come in pages of count."
    )
    assert moma == []


@pytest.mark.parametrize(
    "query",
    [
        {"offset": 10},
        {"minSizeBytes": 5001, "maxSizeBytes": 5000},
    ],
)
def test_a_refused_search_with_user_id_reaches_neither_grafeo_nor_moma(
    client, moma, monkeypatch, query
):
    lookups = []
    monkeypatch.setattr(
        dataset,
        "get_datasets_by_user",
        lambda user_id: lookups.append(user_id) or ["dataset-000"],
    )

    response = client.get(
        SEARCH, params={**query, "user_id": "user-123"}, headers=TOKEN
    )

    assert response.status_code == 400
    assert lookups == []
    assert moma == []


@pytest.mark.parametrize("count", [101, 250])
def test_a_count_above_100_is_refused(client, moma, count):
    response = client.get(SEARCH, params={"count": count}, headers=TOKEN)

    assert response.status_code == 422
    (error,) = response.json()["detail"]
    assert error["loc"] == ["query", "count"]
    assert error["type"] == "less_than_equal"
    assert error["ctx"] == {"le": 100}
    assert moma == []


@pytest.mark.parametrize(
    "key, value, error_type",
    [("count", 0, "greater_than_equal"), ("offset", -25, "greater_than_equal")],
)
def test_a_count_below_1_or_a_negative_offset_is_refused(
    client, moma, key, value, error_type
):
    response = client.get(SEARCH, params={key: value}, headers=TOKEN)

    assert response.status_code == 422
    (error,) = response.json()["detail"]
    assert error["loc"] == ["query", key]
    assert error["type"] == error_type
    assert moma == []
