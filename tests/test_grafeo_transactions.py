"""The service writes to and reads from Grafeo in real transactions (#85)."""

import pytest
import requests
from fastapi.testclient import TestClient

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.tools.AP import log_AP
from dmm_api.tools.AP.parse_AP import APRequest

AP = APRequest(
    nodes=[
        {"id": "task", "labels": ["Task"]},
        {"id": "ap", "labels": ["Analytical_Pattern"]},
    ],
    edges=[{"from": "task", "to": "ap", "labels": ["is_accomplished_by"]}],
)


class Server:
    """Records the calls to Grafeo and answers as its transaction API does."""

    def __init__(self):
        self.calls = []
        self.failing = None
        self.rows = []

    def post(self, url, json=None, headers=None):
        path = url.removeprefix(log_AP.GRAFEO_URL)
        self.calls.append((path, headers.get("X-Session-Id")))
        reply = requests.Response()
        reply.url = url
        query = (json or {}).get("query")
        failed = self.failing is not None and self.failing in (path, query)
        reply.status_code = 400 if failed else 200
        body = {"session_id": "s1"} if path == "/tx/begin" else {"rows": self.rows}
        reply.json = lambda: body
        return reply


@pytest.fixture
def server(monkeypatch):
    server = Server()
    monkeypatch.setattr(log_AP.requests, "post", server.post)
    return server


def test_an_ap_is_stored_in_one_committed_transaction(server):
    log_AP.store_AP_in_grafeo(AP)

    # Two duplicate checks, two nodes and one edge.
    queries = [("/tx/query", "s1")] * 5
    assert server.calls == [("/tx/begin", None), *queries, ("/tx/commit", "s1")]


def test_a_failed_write_rolls_back(server):
    server.failing = log_AP.AP_to_Grafeo(AP)[1][-1]

    with pytest.raises(ValueError, match="write query #3 failed"):
        log_AP.store_AP_in_grafeo(AP)

    assert server.calls[-1] == ("/tx/rollback", "s1")
    assert ("/tx/commit", "s1") not in server.calls


def test_a_duplicate_ap_rolls_back_once_and_writes_nothing(server):
    server.rows = [["found"]]

    with pytest.raises(ValueError, match="AP already exist"):
        log_AP.store_AP_in_grafeo(AP)

    assert server.calls == [
        ("/tx/begin", None),
        ("/tx/query", "s1"),
        ("/tx/rollback", "s1"),
    ]


def test_without_a_transaction_nothing_is_written(server):
    server.failing = "/tx/begin"

    with pytest.raises(requests.HTTPError):
        log_AP.store_AP_in_grafeo(AP)

    assert server.calls == [("/tx/begin", None)]


def test_a_failed_rollback_does_not_raise(server):
    server.failing = "/tx/rollback"

    log_AP.grafeo_rollback("s1")

    assert server.calls == [("/tx/rollback", "s1")]


def test_a_failed_search_closes_its_transaction(server, monkeypatch):
    monkeypatch.setitem(
        app.dependency_overrides, security.require_app_scope, lambda: {}
    )
    server.failing = "/tx/query"

    response = TestClient(app, raise_server_exceptions=False).get(
        "/api/v1/aplog/search", headers={"Authorization": "Bearer token"}
    )

    assert response.status_code == 500
    assert server.calls == [
        ("/tx/begin", None),
        ("/tx/query", "s1"),
        ("/tx/rollback", "s1"),
    ]
