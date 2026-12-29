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
def client(monkeypatch):
    app.dependency_overrides[security.require_app_scope] = lambda: {}
    # test_ap_outcome.py checks what the AP log records.
    monkeypatch.setattr(dataset, "store_AP_in_grafeo", lambda ap: None)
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
SQL_ERROR = duckdb.BinderException(
    'Referenced column "x" not found. Context: host=db.internal'
)
SQL_ERROR_REASON = "The SQL query contains an unresolved name or incompatible types."
INVALID_DATABASE_REASON = (
    "A database connection name must start with a letter or underscore "
    "and contain only letters, digits, or underscores."
)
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

    monkeypatch.setenv("DATAGEMS_POSTGRES_HOST", "db.internal")
    monkeypatch.setenv("DATAGEMS_POSTGRES_PORT", "5432")
    monkeypatch.setenv("DS_READER_USER", "reader")
    monkeypatch.setenv("DS_READER_PS", PASSWORD)
    monkeypatch.setattr(dataset, "query_rewriting", lambda qb: qb["query"])
    monkeypatch.setattr(dataset, "query_rewriting_views", lambda q, views: q)
    monkeypatch.setattr(dataset, "extract_alias", lambda q, args: args)
    monkeypatch.setattr(dataset, "write_views_minimal_extraction", lambda q, a: (a, q))

    def fail_with(attach_error=None, query_error=None, db_name="db"):
        async def query_builder(ap, token=None):
            return {
                "software": "DuckDB",
                "type": request.param,
                "query": "SELECT x FROM t",
                "args_map": {
                    "t": {"mimeType": "text/sql", "dbConnection": {"name": db_name}}
                },
            }

        fake = _FakeDuckDB(attach_error, query_error)
        monkeypatch.setattr(dataset, "extract_query_from_AP", query_builder)
        monkeypatch.setattr(dataset.duckdb, "connect", lambda **kwargs: fake)

    return fail_with


def test_a_failed_query_shows_what_is_wrong_with_the_sql(client, failing_query):
    failing_query(query_error=SQL_ERROR)
    response = client.post("/api/v1/polyglot/query", json=QUERY_REQUEST, headers=TOKEN)

    assert response.status_code == 400
    assert response.json()["code"] == "QUERY_REFUSED"
    assert response.json()["error"] == SQL_ERROR_REASON
    assert "db.internal" not in response.text


def test_an_invalid_database_name_reports_a_safe_reason(client, failing_query):
    failing_query(db_name="invalid-db")
    response = client.post("/api/v1/polyglot/query", json=QUERY_REQUEST, headers=TOKEN)

    assert response.status_code == 400
    assert response.json()["code"] == "QUERY_REFUSED"
    assert response.json()["error"] == INVALID_DATABASE_REASON


@pytest.mark.parametrize(
    "nodes, reason",
    [
        ([], "The Analytical Pattern must include a SQL operator."),
        (
            [{"id": "sql", "labels": ["SQL_Operator"], "properties": {"query": " "}}],
            "The SQL operator must include a non-empty query.",
        ),
    ],
)
def test_missing_sql_input_reports_a_safe_reason(client, nodes, reason):
    response = client.post(
        "/api/v1/polyglot/query",
        json={"ap": {"nodes": nodes, "edges": []}},
        headers=TOKEN,
    )

    assert response.status_code == 400
    assert response.json()["code"] == "QUERY_REFUSED"
    assert response.json()["error"] == reason


@pytest.mark.parametrize("stage", ["attach_error", "query_error"])
def test_a_failed_connection_keeps_the_password_out_of_body_and_log(
    client, failing_query, stage
):
    failing_query(**{stage: CONNECTION_ERROR})
    with capture_logs() as logs:
        response = client.post(
            "/api/v1/polyglot/query", json=QUERY_REQUEST, headers=TOKEN
        )

    assert response.status_code == 500
    assert response.json()["error"] == "Failed to execute query"
    assert "db.internal" not in response.text
    assert PASSWORD not in response.text
    (entry,) = [e for e in logs if e["event"] == "request failed with an exception"]
    logged = "".join(traceback.format_exception(entry["exc_info"]))
    assert PASSWORD not in logged
    assert "password=***" in logged


@pytest.mark.parametrize(
    "error", [SQL_ERROR, duckdb.ConversionException("Connection setting is invalid")]
)
def test_source_setup_errors_are_generic(client, failing_query, error):
    failing_query(attach_error=error)
    response = client.post("/api/v1/polyglot/query", json=QUERY_REQUEST, headers=TOKEN)

    assert response.status_code == 500
    assert response.json()["error"] == "Failed to execute query"


def test_missing_postgres_configuration_is_generic(client, monkeypatch, failing_query):
    failing_query()
    monkeypatch.delenv("DATAGEMS_POSTGRES_HOST")
    response = client.post("/api/v1/polyglot/query", json=QUERY_REQUEST, headers=TOKEN)

    assert response.status_code == 500
    assert response.json()["error"] == "Failed to execute query"
    assert "DATAGEMS_POSTGRES_HOST" not in response.text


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


def test_an_unknown_dataset_answers_404_without_naming_the_database(
    client, monkeypatch
):
    monkeypatch.setattr(httpx.AsyncClient, "get", _answer(404, json={}))

    response = client.get("/api/v1/dataset/get/d1", headers=TOKEN)

    assert response.status_code == 404
    assert response.json()["error"] == "Dataset with ID d1 not found"


def test_croissant_of_a_moma_reply_without_a_dataset_node_answers_502(
    client, monkeypatch
):
    moma = {"nodes": [{"id": "f1", "labels": ["cr:FileObject"], "properties": {}}]}
    monkeypatch.setattr(httpx.AsyncClient, "get", _answer(200, json=moma))
    with capture_logs() as logs:
        response = client.get(
            "/api/v1/dataset/get/d1", params={"format": "croissant"}, headers=TOKEN
        )

    assert response.status_code == 502
    body = response.json()
    assert body["error"] == (
        "The metadata of dataset d1 has no Dataset node, so it cannot be "
        "converted to Croissant."
    )
    assert body["details"] == {"dataset_id": "d1", "source": "MoMa"}
    assert any(
        e["event"] == "MoMa reply has no Dataset node to convert"
        and e["nodes_count"] == 1
        for e in logs
    )


# (method, path, name in details.source, repository name, names an item)
FORWARDING_ROUTES = [
    (
        "POST",
        "/cross-dataset-discovery/search",
        "Cross-Dataset Discovery",
        "cross-dataset-discovery",
        False,
    ),
    (
        "POST",
        "/in-dataset-discovery/text2sql",
        "In-Dataset Discovery (text2sql)",
        "in-dataset-discovery",
        False,
    ),
    (
        "POST",
        "/in-dataset-discovery/explore",
        "In-Dataset Discovery (explore)",
        "in-dataset-discovery",
        False,
    ),
    (
        "POST",
        "/query-disambiguation",
        "Query Disambiguation",
        "dg-query-disambiguation",
        False,
    ),
    (
        "POST",
        "/dataset-recsys/recommend",
        "Dataset Recommendation System",
        "dataset-recsys",
        False,
    ),
    ("POST", "/dataset-linking/register", "MoMa", "moma-management", True),
    ("GET", "/dataset-linking/link1", "MoMa", "moma-management", True),
    ("DELETE", "/dataset-linking/link1", "MoMa", "moma-management", True),
    ("GET", "/dataset-linking/list/d1", "MoMa", "moma-management", True),
]
ITEM_ROUTES = [r for r in FORWARDING_ROUTES if r[4]]


def _forward(client, method, path):
    request_body = None
    if path.startswith("/in-dataset-discovery/"):
        request_body = json.loads((TEXT2SQL / "in-dataset-request.json").read_text())
    elif path == "/dataset-linking/register":
        request_body = json.loads(
            (TESTS / "dataset-linking" / "dataset-linking-FO.json").read_text()
        )
    elif method == "POST":
        request_body = CDD_REQUEST
    return client.request(method, f"/api/v1{path}", json=request_body, headers=TOKEN)


def _body_without_execution(response, path):
    """The body without the outcome of the AP's steps, which only the routes
    that run an AP give, and which test_ap_outcome.py checks."""
    body = response.json()
    for field in ("context", "details"):
        assert ("execution" in body[field]) is not path.startswith("/dataset-linking")
        body[field].pop("execution", None)
    return body


def _details(name, path, upstream_status):
    details = {"source": name, "statusCode": upstream_status}
    if path == "/dataset-linking/list/d1":
        details["dataset_id"] = "d1"
    return details


# A refusal (the caller's fault) answers 424; a service that broke, or could
# not be used, answers 502. A 404 refuses only on a route that names an item,
# and only in MoMa's own error format, which this body is not: see below.
# A final 3xx means the service did not answer the request: 502.
@pytest.mark.parametrize(
    "method, path, name, repo, upstream_status, api_status",
    [
        (method, path, name, repo, upstream_status, api_status)
        for method, path, name, repo, item in FORWARDING_ROUTES
        for upstream_status, api_status in [
            (302, 502),
            (400, 424),
            (401, 502),
            (403, 424),
            (404, 502),
            (409, 424),
            (422, 424),
            (500, 502),
            (503, 502),
        ]
    ],
)
def test_a_called_service_error_answers_by_whose_fault_it_is(
    client, monkeypatch, method, path, name, repo, upstream_status, api_status
):
    monkeypatch.setattr(
        httpx.AsyncClient,
        method.lower(),
        _answer(upstream_status, json={"error": "query rejected by db.internal"}),
    )

    with capture_logs() as logs:
        response = _forward(client, method, path)

    assert response.status_code == api_status
    body = _body_without_execution(response, path)
    message = (
        f"{name} refused the request."
        if api_status == 424
        else f"{name} failed to answer the request."
    )
    details = _details(name, path, upstream_status)
    assert body == {
        "code": "UPSTREAM_REFUSED" if api_status == 424 else "UPSTREAM_FAILED",
        "error": message,
        "details": details,
        "context": details,
        "source": "data-model-management",
        "visibility": "system",
        "message": message,
        # Not an error object: only what is known about it, never its body.
        "causes": [
            {
                "statusCode": upstream_status,
                "source": repo,
                "code": "UPSTREAM_ERROR",
                "visibility": "system",
                "message": f"{repo} answered {upstream_status}.",
            }
        ],
        "correlationId": response.headers["x-tracking-correlation"],
    }
    assert any("db.internal" in e.get("response_text", "") for e in logs)


ORIGIN = {
    "source": "dg-dataset-profiler",
    "code": "DATASET_NOT_FOUND",
    "visibility": "user",
    "message": "The dataset d1 does not exist or is not accessible.",
}


@pytest.mark.parametrize("method, path, name, repo, item", FORWARDING_ROUTES)
def test_a_called_service_error_object_is_forwarded_with_its_causes(
    client, monkeypatch, method, path, name, repo, item
):
    received = {
        "source": repo,
        "code": "FORBIDDEN",
        "visibility": "user",
        "message": "Forbidden: insufficient permissions on the dataset(s) involved.",
        "correlationId": "c-1",
        "causes": [{"statusCode": 404, **ORIGIN}],
    }
    monkeypatch.setattr(httpx.AsyncClient, method.lower(), _answer(403, json=received))

    response = _forward(client, method, path)

    assert response.status_code == 424
    assert response.json()["causes"] == [
        {
            "statusCode": 403,
            "source": repo,
            "code": "FORBIDDEN",
            "visibility": "user",
            "message": "Forbidden: insufficient permissions on the dataset(s) involved.",
            "correlationId": "c-1",
        },
        {"statusCode": 404, **ORIGIN},
    ]


@pytest.mark.parametrize("method, path, name, repo, item", FORWARDING_ROUTES)
def test_a_cause_carries_the_status_received_not_the_one_its_body_claims(
    client, monkeypatch, method, path, name, repo, item
):
    received = {**ORIGIN, "source": repo, "statusCode": 200}
    monkeypatch.setattr(httpx.AsyncClient, method.lower(), _answer(403, json=received))

    response = _forward(client, method, path)

    assert response.status_code == 424
    assert response.json()["causes"] == [{**received, "statusCode": 403}]


@pytest.mark.parametrize("method, path, name, repo, item", FORWARDING_ROUTES)
def test_a_body_that_is_almost_an_error_object_is_not_copied(
    client, monkeypatch, method, path, name, repo, item
):
    received = {
        "source": repo,
        "code": "FORBIDDEN",
        "message": "Forbidden",
        "stackTrace": "at svc.internal:8080",
    }
    monkeypatch.setattr(httpx.AsyncClient, method.lower(), _answer(403, json=received))

    response = _forward(client, method, path)

    assert response.status_code == 424
    assert response.json()["causes"] == [
        {
            "statusCode": 403,
            "source": repo,
            "code": "UPSTREAM_ERROR",
            "visibility": "system",
            "message": f"{repo} answered 403.",
        }
    ]


# MoMa answers an item it does not have with 404 in its own error format, as
# dev MoMa does: the caller asked for something that does not exist.
@pytest.mark.parametrize("method, path, name, repo, item", ITEM_ROUTES)
def test_an_item_moma_does_not_have_answers_424(
    client, monkeypatch, method, path, name, repo, item
):
    moma = {
        "source": "moma-management",
        "code": "NOT_FOUND",
        "visibility": "user",
        "message": "Not found",
    }
    monkeypatch.setattr(httpx.AsyncClient, method.lower(), _answer(404, json=moma))

    response = _forward(client, method, path)

    assert response.status_code == 424
    body = response.json()
    assert body["message"] == "MoMa refused the request."
    assert body["details"] == _details(name, path, 404)
    assert body["causes"] == [{**moma, "statusCode": 404}]


# MoMa answers a path it does not serve with 404 and ROUTE_NOT_FOUND, as dev
# MoMa does: then our MoMa URL is wrong, a failed service, not a missing item.
@pytest.mark.parametrize("method, path, name, repo, item", ITEM_ROUTES)
def test_a_path_moma_does_not_serve_answers_502(
    client, monkeypatch, method, path, name, repo, item
):
    moma = {
        "source": "moma-management",
        "code": "ROUTE_NOT_FOUND",
        "visibility": "system",
        "message": "Not Found",
    }
    monkeypatch.setattr(httpx.AsyncClient, method.lower(), _answer(404, json=moma))

    response = _forward(client, method, path)

    assert response.status_code == 502
    body = response.json()
    assert body["details"] == _details(name, path, 404)
    assert body["causes"] == [{"statusCode": 404, **moma}]


# No answer at all is 503, no answer in time 504, and an answer that is not a
# usable HTTP response 502. Nothing was received, so there are no causes.
@pytest.mark.parametrize(
    "method, path, name, repo, exc, api_status, message",
    [
        (method, path, name, repo, exc, api_status, message.format(name))
        for method, path, name, repo, item in FORWARDING_ROUTES
        for exc, api_status, message in [
            (
                httpx.ConnectError("cannot connect to svc.internal:443"),
                503,
                "{} could not be reached.",
            ),
            (
                httpx.ConnectTimeout("svc.internal timed out"),
                504,
                "{} did not answer in time.",
            ),
            (
                httpx.ReadTimeout("svc.internal timed out"),
                504,
                "{} did not answer in time.",
            ),
            (
                httpx.RemoteProtocolError("svc.internal closed the connection"),
                502,
                "{} failed to answer the request.",
            ),
            (
                httpx.TooManyRedirects("svc.internal redirected too often"),
                502,
                "{} failed to answer the request.",
            ),
        ]
    ],
)
def test_a_called_service_without_a_usable_answer_answers_by_what_went_wrong(
    client, monkeypatch, method, path, name, repo, exc, api_status, message
):
    async def fail(self, url, **kwargs):
        raise exc

    monkeypatch.setattr(httpx.AsyncClient, method.lower(), fail)
    with capture_logs() as logs:
        response = _forward(client, method, path)

    assert response.status_code == api_status
    details = {"source": name}
    if path == "/dataset-linking/list/d1":
        details["dataset_id"] = "d1"
    assert _body_without_execution(response, path) == {
        "code": {
            502: "UPSTREAM_FAILED",
            503: "UPSTREAM_UNREACHABLE",
            504: "UPSTREAM_TIMEOUT",
        }[api_status],
        "error": message,
        "details": details,
        "context": details,
        "source": "data-model-management",
        "visibility": "system",
        "message": message,
        "correlationId": response.headers["x-tracking-correlation"],
    }
    (entry,) = [e for e in logs if e["event"] == f"No usable answer from {name}"]
    assert entry["exc_info"] is True


def test_an_unreachable_login_server_keeps_its_host_out_of_the_body(monkeypatch):
    async def fail():
        raise httpx.ConnectError("cannot connect to login.internal:443")

    monkeypatch.setattr(security, "_get_jwks", fail)
    response = TestClient(app).get(
        "/api/v1/polyglot/query/result/x", headers={"Authorization": "Bearer x"}
    )

    assert response.status_code == 503
    assert response.json()["code"] == "TOKEN_KEYS_UNAVAILABLE"
    assert "login.internal" not in response.text


@pytest.mark.parametrize(
    "errors, reason",
    [
        ({"query_error": SQL_ERROR}, SQL_ERROR_REASON),
        (
            {
                "query_error": duckdb.CatalogException(
                    "Catalog Error: Scalar Function with name @@ does not exist! "
                    "Context: host=db.internal"
                )
            },
            "The SQL query uses an unsupported operator or operand types "
            "that the operator does not accept.",
        ),
        (
            {"query_error": duckdb.ParserException("Context: host=db.internal")},
            "The SQL query has invalid syntax.",
        ),
        ({"db_name": "invalid-db"}, INVALID_DATABASE_REASON),
        ({"attach_error": CONNECTION_ERROR}, "Failed to execute query"),
    ],
)
def test_a_query_after_text2sql_shows_only_what_is_wrong_with_the_sql(
    client, monkeypatch, failing_query, errors, reason
):
    failing_query(**errors)
    reply = json.loads((TEXT2SQL / "in-dataset-response.json").read_text())
    monkeypatch.setattr(httpx.AsyncClient, "post", _answer(200, json=reply))
    response = client.post(
        "/api/v1/in-dataset-discovery/text2sql",
        json=json.loads((TEXT2SQL / "in-dataset-request.json").read_text()),
        headers=TOKEN,
    )

    assert response.status_code == 424
    assert response.json()["code"] == "AP_EXECUTION_FAILED"
    assert [c["message"] for c in response.json()["causes"]] == [reason]
    assert PASSWORD not in response.text
    assert "db.internal" not in response.text
