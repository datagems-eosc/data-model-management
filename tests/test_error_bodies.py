"""Error bodies carry no exception text; the log keeps it."""

import json
import traceback
from pathlib import Path

import duckdb
import httpx
import pytest
from fastapi.testclient import TestClient
from structlog.testing import capture_logs

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources import dataset

TESTS = Path(__file__).parent
QUERY_REQUEST = json.loads((TESTS / "query" / "query_CSV.json").read_text())
CDD_REQUEST = json.loads(
    (TESTS / "cross-dataset" / "cdd-search-ap-request.json").read_text()
)
TEXT2SQL = TESTS / "in-dataset" / "text2sql"
TOKEN = {"Authorization": "Bearer token"}


@pytest.fixture
def client():
    app.dependency_overrides[security.require_app_scope] = lambda: {}
    yield TestClient(app)
    app.dependency_overrides.clear()


def test_a_server_error_keeps_the_exception_out_of_the_body(client, monkeypatch):
    def fail(*args, **kwargs):
        raise RuntimeError("password=hunter2")

    monkeypatch.setattr(dataset, "get_results_uuid", fail)
    with capture_logs() as logs:
        response = client.get("/api/v1/polyglot/query/result/x", headers=TOKEN)

    assert response.status_code == 500
    assert response.json()["error"] == "Failed to retrieve query result"
    assert "hunter2" not in response.text
    (entry,) = [e for e in logs if e["event"] == "request failed with an exception"]
    assert isinstance(entry["exc_info"], RuntimeError)


PASSWORD = "SECRETPW"
SQL_ERROR = duckdb.BinderException('Referenced column "x" not found')
CONNECTION_ERROR = duckdb.IOException(
    f"Unable to connect to Postgres at dbname=db user=reader password={PASSWORD} "
    "host=db.internal port=5432: connection refused"
)


class _FakeDuckDB:
    """A DuckDB connection whose ATTACH or query fails as DuckDB's would."""

    def __init__(self, attach_error=None, query_error=None):
        self.attach_error = attach_error
        self.query_error = query_error

    def sql(self, statement):
        if statement.startswith("ATTACH") and self.attach_error:
            raise self.attach_error

    def execute(self, *args):
        raise self.query_error

    def close(self):
        pass


@pytest.fixture(params=["postgres", "mixed"])
def failing_query(request, monkeypatch):
    """Run the real query helper of one query type, against a fake DuckDB."""

    async def query_builder(ap, token=None):
        return {
            "software": "DuckDB",
            "type": request.param,
            "query": "SELECT x FROM t",
            "args_map": {"t": {"mimeType": "text/sql", "dbConnection": {"name": "db"}}},
        }

    monkeypatch.setenv("DATAGEMS_POSTGRES_HOST", "db.internal")
    monkeypatch.setenv("DATAGEMS_POSTGRES_PORT", "5432")
    monkeypatch.setenv("DS_READER_USER", "reader")
    monkeypatch.setenv("DS_READER_PS", PASSWORD)
    monkeypatch.setattr(dataset, "extract_query_from_AP", query_builder)
    monkeypatch.setattr(dataset, "query_rewriting", lambda qb: qb["query"])
    monkeypatch.setattr(dataset, "query_rewriting_views", lambda q, views: q)
    monkeypatch.setattr(dataset, "extract_alias", lambda q, args: args)
    monkeypatch.setattr(dataset, "write_views_minimal_extraction", lambda q, a: (a, q))

    def fail_with(attach_error=None, query_error=None):
        fake = _FakeDuckDB(attach_error, query_error)
        monkeypatch.setattr(dataset.duckdb, "connect", lambda **kwargs: fake)

    return fail_with


def test_a_failed_query_shows_what_is_wrong_with_the_sql(client, failing_query):
    failing_query(query_error=SQL_ERROR)
    response = client.post("/api/v1/polyglot/query", json=QUERY_REQUEST, headers=TOKEN)

    assert response.status_code == 500
    assert response.json()["error"] == f"Failed to execute query: {SQL_ERROR}"


def test_a_failed_connection_keeps_the_password_out_of_body_and_log(
    client, failing_query
):
    failing_query(attach_error=CONNECTION_ERROR)
    with capture_logs() as logs:
        response = client.post(
            "/api/v1/polyglot/query", json=QUERY_REQUEST, headers=TOKEN
        )

    assert response.status_code == 500
    assert response.json()["error"] == "Failed to execute query"
    (entry,) = [e for e in logs if e["event"] == "request failed with an exception"]
    logged = "".join(traceback.format_exception(entry["exc_info"]))
    assert PASSWORD not in logged
    assert "password=***" in logged


def _answer(status_code, **content):
    """A fake reply from a called service, with the request raise_for_status needs."""

    async def answer(self, url, **kwargs):
        return httpx.Response(
            status_code, **content, request=httpx.Request("POST", url)
        )

    return answer


def test_a_moma_error_keeps_moma_reply_out_of_the_body(client, monkeypatch):
    monkeypatch.setattr(
        httpx.AsyncClient, "get", _answer(500, text="trace at moma.internal")
    )
    with capture_logs() as logs:
        response = client.get("/api/v1/dataset/get/d1", headers=TOKEN)

    assert response.status_code == 502
    assert response.json()["details"] == {
        "dataset_id": "d1",
        "source": "MoMa",
        "statusCode": 500,
    }
    assert "moma.internal" not in response.text
    assert any(e.get("response_text") == "trace at moma.internal" for e in logs)


def test_an_unreachable_moma_keeps_the_exception_out_of_the_body(client, monkeypatch):
    async def fail(self, url, **kwargs):
        raise httpx.ConnectError("cannot connect to moma.internal:443")

    monkeypatch.setattr(httpx.AsyncClient, "get", fail)
    with capture_logs() as logs:
        response = client.get("/api/v1/dataset/get/d1", headers=TOKEN)

    assert response.status_code == 503
    assert response.json()["details"]["source"] == "MoMa"
    assert "moma.internal" not in response.text
    (entry,) = [e for e in logs if e["event"] == "request failed with an exception"]
    assert isinstance(entry["exc_info"], httpx.ConnectError)


FORWARDING_ROUTES = [
    ("POST", "/cross-dataset-discovery/search", "Cross-Dataset Discovery"),
    ("POST", "/in-dataset-discovery/text2sql", "In-Dataset Discovery (text2sql)"),
    ("POST", "/in-dataset-discovery/explore", "In-Dataset Discovery (explore)"),
    ("POST", "/query-disambiguation", "Query Disambiguation"),
    ("POST", "/dataset-recsys/recommend", "Dataset Recommendation System"),
    ("POST", "/dataset-linking/register", "MoMa"),
    ("GET", "/dataset-linking/link1", "MoMa"),
    ("DELETE", "/dataset-linking/link1", "MoMa"),
    ("GET", "/dataset-linking/list/d1", "MoMa"),
]
# On these lookups MoMa's 404 means the item does not exist: the caller's
# 404, not a failed service. Elsewhere a 404 means a wrong service URL.
NOT_FOUND = {
    ("GET", "/dataset-linking/link1"): "Dataset linking element link1 not found",
    ("DELETE", "/dataset-linking/link1"): "Dataset linking element link1 not found",
    ("GET", "/dataset-linking/list/d1"): "Dataset with ID d1 not found",
}


@pytest.mark.parametrize(
    "method, path, source, upstream_status, api_status",
    [
        (method, path, source, upstream_status, api_status)
        for method, path, source in FORWARDING_ROUTES
        for upstream_status, api_status in [
            (400, 400),
            (401, 401),
            (403, 403),
            (404, 502),
            (500, 502),
        ]
        if not (upstream_status == 404 and (method, path) in NOT_FOUND)
    ],
)
def test_a_forwarded_service_error_reports_the_upstream_status(
    client, monkeypatch, method, path, source, upstream_status, api_status
):
    monkeypatch.setattr(
        httpx.AsyncClient,
        method.lower(),
        _answer(upstream_status, json={"error": "query rejected by db.internal"}),
    )
    request_body = None
    if path.startswith("/in-dataset-discovery/"):
        request_body = json.loads((TEXT2SQL / "in-dataset-request.json").read_text())
    elif path == "/dataset-linking/register":
        request_body = json.loads(
            (TESTS / "dataset-linking" / "dataset-linking-FO.json").read_text()
        )
    elif method == "POST":
        request_body = CDD_REQUEST

    with capture_logs() as logs:
        response = client.request(
            method, f"/api/v1{path}", json=request_body, headers=TOKEN
        )

    assert response.status_code == api_status
    body = response.json()
    assert body["code"] == api_status
    assert body["correlationId"] == response.headers["x-tracking-correlation"]
    details = {"source": source, "statusCode": upstream_status}
    if path == "/dataset-linking/list/d1":
        details["dataset_id"] = "d1"
    assert body["details"] == details
    assert "db.internal" not in response.text
    assert any("db.internal" in e.get("response_text", "") for e in logs)


@pytest.mark.parametrize("method, path", list(NOT_FOUND))
def test_a_missing_dataset_linking_item_answers_404(client, monkeypatch, method, path):
    monkeypatch.setattr(
        httpx.AsyncClient,
        method.lower(),
        _answer(404, json={"error": "no such node in db.internal"}),
    )

    response = client.request(method, f"/api/v1{path}", headers=TOKEN)

    assert response.status_code == 404
    body = response.json()
    assert body["code"] == 404
    assert body["error"] == NOT_FOUND[(method, path)]
    assert "details" not in body
    assert body["correlationId"] == response.headers["x-tracking-correlation"]
    assert "db.internal" not in response.text


# MoMa answers a path it does not serve with 404 and ROUTE_NOT_FOUND: then our
# MoMa URL is wrong, a failed service, not a missing item.
@pytest.mark.parametrize("method, path", list(NOT_FOUND))
def test_a_lookup_on_a_path_moma_does_not_serve_answers_502(
    client, monkeypatch, method, path
):
    monkeypatch.setattr(
        httpx.AsyncClient,
        method.lower(),
        _answer(404, json={"source": "moma-management", "code": "ROUTE_NOT_FOUND"}),
    )

    response = client.request(method, f"/api/v1{path}", headers=TOKEN)

    assert response.status_code == 502
    details = {"source": "MoMa", "statusCode": 404}
    if path == "/dataset-linking/list/d1":
        details["dataset_id"] = "d1"
    assert response.json()["details"] == details


def test_an_unreachable_login_server_keeps_its_host_out_of_the_body(monkeypatch):
    async def fail():
        raise httpx.ConnectError("cannot connect to login.internal:443")

    monkeypatch.setattr(security, "_get_jwks", fail)
    response = TestClient(app).get(
        "/api/v1/polyglot/query/result/x", headers={"Authorization": "Bearer x"}
    )

    assert response.status_code == 503
    assert response.json()["error"] == "Could not fetch JWKS"


@pytest.mark.parametrize(
    "errors, shown",
    [({"query_error": SQL_ERROR}, True), ({"attach_error": CONNECTION_ERROR}, False)],
)
def test_a_query_after_text2sql_shows_only_what_is_wrong_with_the_sql(
    client, monkeypatch, failing_query, errors, shown
):
    failing_query(**errors)
    reply = json.loads((TEXT2SQL / "in-dataset-response.json").read_text())
    monkeypatch.setattr(httpx.AsyncClient, "post", _answer(200, json=reply))
    monkeypatch.setattr(dataset, "store_AP_in_grafeo", lambda ap: None)
    response = client.post(
        "/api/v1/in-dataset-discovery/text2sql",
        json=json.loads((TEXT2SQL / "in-dataset-request.json").read_text()),
        headers=TOKEN,
    )

    query_error = response.json()["content"]["query_error"]
    assert response.json()["code"] == 207
    assert (query_error == str(SQL_ERROR)) is shown
    assert PASSWORD not in response.text
