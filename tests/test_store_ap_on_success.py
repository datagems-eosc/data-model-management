"""The forwarding routes store an AP in Grafeo only after a successful call.

Issue #68, and item 5 of #75. Grafeo and the called services are stubbed.
"""

import json
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi.testclient import TestClient
from structlog.testing import capture_logs

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources import dataset

TESTS = Path(__file__).parent
TOKEN = {"Authorization": "Bearer token"}

# Route, example request, example reply.
FORWARDED = {
    "cross-dataset discovery": (
        "/api/v1/cross-dataset-discovery/search",
        TESTS / "cross-dataset" / "cdd-search-ap-request.json",
        TESTS / "cross-dataset" / "cdd-search-ap-response.json",
    ),
    "query disambiguation": (
        "/api/v1/query-disambiguation",
        TESTS / "query-disambiguation" / "query-disambiguation-request.json",
        TESTS / "query-disambiguation" / "query-disambiguation-response.json",
    ),
    "recommendations": (
        "/api/v1/dataset-recsys/recommend",
        TESTS / "dataset-recommendation" / "dataset-recommender-request.json",
        TESTS / "dataset-recommendation" / "dataset-recommender-response.json",
    ),
}
TEXT2SQL = (
    "/api/v1/in-dataset-discovery/text2sql",
    TESTS / "in-dataset" / "text2sql" / "in-dataset-request.json",
    TESTS / "in-dataset" / "text2sql" / "in-dataset-response.json",
)


def _load(path: Path) -> dict:
    return json.loads(path.read_text())


def _ap_id(ap: dict) -> str:
    (node,) = [n for n in ap["nodes"] if "Analytical_Pattern" in n["labels"]]
    return str(node["id"])


@pytest.fixture
def client():
    app.dependency_overrides[security.require_app_scope] = lambda: {}
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def stored(monkeypatch):
    """The id of each AP the route stores in Grafeo."""
    ids = []
    monkeypatch.setattr(
        dataset,
        "store_AP_in_grafeo",
        lambda ap: ids.append(_ap_id(ap.model_dump(by_alias=True))),
    )
    return ids


def _reply(monkeypatch, status_code, body):
    async def post(self, url, **kwargs):
        return httpx.Response(
            status_code, json=body, request=httpx.Request("POST", url)
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", post)


def _storage_failures(logs) -> list:
    return [e for e in logs if "ap storage failed" in e["event"].lower()]


@pytest.mark.parametrize("route", FORWARDED)
@pytest.mark.parametrize("status_code, expected_status", [(403, 424), (500, 502)])
@pytest.mark.parametrize("with_ap", [False, True])
def test_a_failed_call_stores_no_ap(
    client, monkeypatch, stored, route, status_code, expected_status, with_ap
):
    path, request, reply = FORWARDED[route]
    body = {"error": "denied"}
    if with_ap:
        # A service that echoes the AP it was sent, along with its error.
        body["ap"] = _load(request)["ap"]
    _reply(monkeypatch, status_code, body)
    with capture_logs() as logs:
        response = client.post(path, json=_load(request), headers=TOKEN)

    assert response.status_code == expected_status
    assert stored == []
    assert _storage_failures(logs) == []


@pytest.mark.parametrize("route", FORWARDED)
def test_a_successful_reply_stores_its_ap(client, monkeypatch, stored, route):
    path, request, reply = FORWARDED[route]
    _reply(monkeypatch, 200, _load(reply))
    response = client.post(path, json=_load(request), headers=TOKEN)

    assert response.status_code == 200
    assert stored == [_ap_id(_load(reply)["ap"])]


@pytest.mark.parametrize("route", FORWARDED)
def test_an_invalid_ap_in_a_successful_reply_is_logged_and_kept(
    client, monkeypatch, stored, route
):
    path, request, reply = FORWARDED[route]
    body = {"ap": {"nodes": "not a list"}, "metadata": {"n": 1}}
    _reply(monkeypatch, 200, body)
    with capture_logs() as logs:
        response = client.post(path, json=_load(request), headers=TOKEN)

    assert response.status_code == 200
    assert response.json()["content"] == body
    assert stored == []
    (failure,) = _storage_failures(logs)
    assert failure["log_level"] == "warning"


@pytest.fixture
def no_query(monkeypatch):
    """In-dataset discovery runs the query it gets back; here it fails."""

    async def fail(wrapped, token):
        raise RuntimeError("no query in this test")

    monkeypatch.setattr(dataset, "execute_query", fail)


@pytest.mark.parametrize("status_code, expected_status", [(403, 424), (500, 502)])
def test_in_dataset_discovery_stores_nothing_when_the_call_fails(
    client, monkeypatch, stored, no_query, status_code, expected_status
):
    path, request, reply = TEXT2SQL
    _reply(monkeypatch, status_code, {"error": "denied"})
    response = client.post(path, json=_load(request), headers=TOKEN)

    assert response.status_code == expected_status
    assert stored == []


@pytest.mark.parametrize(
    "route, source",
    [
        ("text2sql", "In-Dataset Discovery (text2sql)"),
        ("explore", "In-Dataset Discovery (explore)"),
    ],
)
@pytest.mark.parametrize("status_code", [302, 304])
def test_in_dataset_discovery_rejects_a_final_redirect_before_storage_or_query(
    client, monkeypatch, stored, route, source, status_code
):
    _, request, reply = TEXT2SQL
    _reply(monkeypatch, status_code, _load(reply))
    execute_query = AsyncMock()
    monkeypatch.setattr(dataset, "execute_query", execute_query)

    response = client.post(
        f"/api/v1/in-dataset-discovery/{route}", json=_load(request), headers=TOKEN
    )

    assert response.status_code == 502
    assert response.json()["code"] == "UPSTREAM_FAILED"
    assert response.json()["details"] == {"source": source, "statusCode": status_code}
    assert stored == []
    execute_query.assert_not_awaited()


def test_in_dataset_discovery_stores_nothing_when_its_query_fails(
    client, monkeypatch, stored, no_query
):
    # As /polyglot/query does: an AP has no field that records a failure, so
    # a stored AP would read as one that ran.
    path, request, reply = TEXT2SQL
    _reply(monkeypatch, 200, _load(reply))
    response = client.post(path, json=_load(request), headers=TOKEN)

    # The query step fails here, which the route reports as 207.
    assert response.json()["code"] == 207
    assert stored == []


def test_in_dataset_discovery_stores_the_ap_its_query_ran(client, monkeypatch, stored):
    # As /polyglot/query does: the AP log records the query that ran, not the
    # request sent to the service.
    path, request, reply = TEXT2SQL
    _reply(monkeypatch, 200, _load(reply))
    # The executed AP gets its own ID, to tell it from the service's reply.
    executed_ap = _load(reply)["ap"]
    for node in executed_ap["nodes"]:
        if "Analytical_Pattern" in node["labels"]:
            node["id"] = "executed-ap"
    executed = dataset.APRequest.model_validate(executed_ap)
    monkeypatch.setattr(
        dataset, "execute_query", AsyncMock(return_value=(executed, "s3://results"))
    )
    response = client.post(path, json=_load(request), headers=TOKEN)

    assert response.json()["code"] == 200
    assert stored == ["executed-ap"]
