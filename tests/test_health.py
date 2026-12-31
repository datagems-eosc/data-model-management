"""The health routes: liveness with the version, readiness checking Grafeo.

Neither takes a token, so the client sends none. Grafeo is stubbed; any
other outgoing request fails the test, since `conftest.py` loads `dev.env`.
"""

import httpx
import pytest
import requests
from fastapi.testclient import TestClient
from structlog.testing import capture_logs

from dmm_api import main
from dmm_api.config import APP_VERSION
from dmm_api.tools.AP import log_AP

HEALTH = "/api/v1/health"
READY = "/api/v1/health/ready"
GRAFEO = "http://grafeo.example:7474"


@pytest.fixture
def client(monkeypatch):
    def unexpected(self, *args, **kwargs):
        pytest.fail(f"unexpected outgoing request: {args}")

    async def unexpected_async(self, *args, **kwargs):
        pytest.fail(f"unexpected outgoing request: {args}")

    monkeypatch.setattr(requests.Session, "request", unexpected)
    for name in ("get", "post", "put", "patch", "delete", "request"):
        monkeypatch.setattr(httpx.AsyncClient, name, unexpected_async)
    monkeypatch.setattr(log_AP, "GRAFEO_URL", GRAFEO)
    monkeypatch.setattr(
        log_AP, "GRAFEO_HEADERS", {"Authorization": "Bearer service-token"}
    )
    return TestClient(main.app)


def _grafeo(monkeypatch, answer):
    """Make Grafeo answer `answer`: a status code, or an exception to raise."""
    calls = []

    async def post(self, url, json=None, headers=None, **kwargs):
        calls.append(
            {"url": url, "json": json, "headers": headers, "timeout": self.timeout}
        )
        if isinstance(answer, Exception):
            raise answer
        return httpx.Response(
            answer,
            json={"error": "Grafeo's own error text"} if answer != 200 else {},
            request=httpx.Request("POST", url),
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    return calls


def test_health_answers_with_the_version_and_calls_nothing(client):
    response = client.get(HEALTH)

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "version": APP_VERSION}


def test_ready_when_grafeo_answers(client, monkeypatch):
    calls = _grafeo(monkeypatch, 200)

    response = client.get(READY)

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "version": APP_VERSION,
        "checks": {"grafeo": "ok"},
    }
    (call,) = calls
    assert call["url"] == f"{GRAFEO}/cypher"
    assert call["json"] == {"query": "RETURN 1 AS ok"}
    assert call["headers"]["Authorization"] == "Bearer service-token"
    assert call["timeout"] == httpx.Timeout(4.0)


def _not_ready(response, check):
    """The 503 body: the checks, and the fields every error has."""
    return {
        "status": "unavailable",
        "version": APP_VERSION,
        "checks": {"grafeo": check},
        "source": "data-model-management",
        "code": "SERVICE_NOT_READY",
        "visibility": "system",
        "message": "The service cannot serve data.",
        "error": "The service cannot serve data.",
        "correlationId": response.headers["x-tracking-correlation"],
    }


@pytest.mark.parametrize(
    "failure",
    [
        httpx.ConnectError("connection refused"),
        httpx.ReadTimeout("timed out"),
    ],
    ids=["refused", "timeout"],
)
def test_not_ready_when_grafeo_does_not_answer(client, monkeypatch, failure):
    _grafeo(monkeypatch, failure)

    response = client.get(READY)

    assert response.status_code == 503
    assert response.json() == _not_ready(response, "unreachable")


@pytest.mark.parametrize("status_code", [401, 500])
def test_not_ready_when_grafeo_refuses_and_its_error_stays_out(
    client, monkeypatch, status_code
):
    _grafeo(monkeypatch, status_code)

    response = client.get(READY)

    assert response.status_code == 503
    assert response.json() == _not_ready(response, "error")


def test_both_routes_are_in_the_openapi_document(client):
    paths = client.get("/api/v1/openapi.json").json()["paths"]

    assert {HEALTH, READY} <= set(paths)
    assert "security" not in paths[HEALTH]["get"]
    assert "security" not in paths[READY]["get"]


def _summaries(logs) -> list:
    return [e for e in logs if e["event"] == "request finished"]


@pytest.mark.parametrize("root_path, path", [("", HEALTH), ("/dmm", "/dmm" + HEALTH)])
def test_a_successful_liveness_check_leaves_no_request_summary(
    client, monkeypatch, root_path, path
):
    # Dev sets ROOT_PATH=/dmm; a probe calls the pod without it, a client
    # through the gateway may call with it.
    monkeypatch.setattr(main.app, "root_path", root_path)
    with capture_logs() as logs:
        response = client.get(path)

    assert response.status_code == 200
    assert _summaries(logs) == []


def test_a_successful_readiness_check_leaves_no_request_summary(client, monkeypatch):
    _grafeo(monkeypatch, 200)
    with capture_logs() as logs:
        response = client.get(READY)

    assert response.status_code == 200
    assert _summaries(logs) == []


def test_a_failed_readiness_check_is_logged(client, monkeypatch):
    _grafeo(monkeypatch, httpx.ConnectError("connection refused"))
    with capture_logs() as logs:
        response = client.get(READY)

    assert response.status_code == 503
    (summary,) = _summaries(logs)
    assert (summary["path"], summary["status_code"], summary["outcome"]) == (
        READY,
        503,
        "server_error",
    )


def test_other_requests_still_leave_a_summary(client):
    with capture_logs() as logs:
        response = client.get("/api/v1")

    assert response.status_code == 200
    (summary,) = _summaries(logs)
    assert (summary["path"], summary["outcome"]) == ("/api/v1", "success")
