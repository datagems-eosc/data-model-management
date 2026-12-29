"""Every error answers in the DataGEMS common format, and names nothing internal.

`test_error_bodies.py` checks what single errors say; this file walks the ways
a request can fail and checks what holds for all of them.
"""

import json
import re
from pathlib import Path

import httpx
import pytest
import requests
from fastapi.testclient import TestClient

import dmm_api.resources.security as security
from dmm_api.errors import ErrorBody, ErrorCode
from dmm_api.main import app
from dmm_api.resources import dataset
from dmm_api.tools.AP import log_AP

TESTS = Path(__file__).parent
DOCS = TESTS.parent / "docs" / "docs"
TOKEN = {"Authorization": "Bearer token"}
# What an exception or a called service says in these tests; none may reach
# the caller.
SECRET = "host=db.internal password=hunter2 at /app/dmm_api/x.py"
# Names, places and statements that say how the service is built.
INTERNAL = re.compile(
    r"neo4j|grafeo|duckdb|postgres|sqlglot|httpx|jwks|moma2|pydantic"
    r"|\bMATCH \(|/s3/|/app/|https?://|db\.internal|hunter2|Traceback",
    re.IGNORECASE,
)


@pytest.fixture
def client():
    app.dependency_overrides[security.require_app_scope] = lambda: {
        "realm_access": {"roles": ["dg_admin"]}
    }
    yield TestClient(app)
    app.dependency_overrides.clear()


def _check(response, status_code, code):
    """The body is an error in the common format, with this status and code."""
    body = response.json()
    assert (response.status_code, body["code"]) == (status_code, code)
    ErrorBody.model_validate(body, strict=True)
    assert body["source"] == "data-model-management"
    assert ErrorCode[code].status == status_code
    assert body["visibility"] == ErrorCode[code].visibility
    assert body["message"] == body["error"] != ""
    assert body.get("context") == body.get("details")
    assert body["correlationId"] == response.headers["x-tracking-correlation"]
    assert INTERNAL.findall(response.text) == []
    return body


def _ap(*labels):
    nodes = [
        {"id": f"n{i}", "labels": [label], "properties": {}}
        for i, label in enumerate(labels)
    ]
    return {"ap": {"nodes": nodes, "edges": []}}


BAD_FILE = {"files": {"file": ("ap.json", b"{not json")}}
BAD_AP_FILE = {"files": {"file": ("ap.json", b'{"ap": {"nodes": 1, "edges": []}}')}}
DATASET_AP = json.loads((TESTS / "load" / "zoo.json").read_text())

# Requests refused before any other service is called.
REFUSED = [
    ("GET", "/no/such/route", {}, 404, "ROUTE_NOT_FOUND"),
    ("PATCH", "/dataset/search", {}, 405, "METHOD_NOT_ALLOWED"),
    ("POST", "/convert", {}, 410, "ENDPOINT_GONE"),
    ("GET", "/dataset/search?count=0", {}, 422, "VALIDATION_ERROR"),
    ("GET", "/dataset/search?offset=3", {}, 400, "INVALID_PARAMETER"),
    (
        "GET",
        "/dataset/search?minSizeBytes=2&maxSizeBytes=1",
        {},
        400,
        "INVALID_PARAMETER",
    ),
    ("GET", "/dataset/search?user_id=a&user_id=b", {}, 400, "INVALID_PARAMETER"),
    ("GET", "/aplog/search?startDate=today", {}, 400, "INVALID_PARAMETER"),
    ("GET", "/aplog/search?operator=x", {}, 400, "INVALID_PARAMETER"),
    ("POST", "/dataset/register", {"json": {}}, 422, "VALIDATION_ERROR"),
    ("POST", "/dataset/register", {"content": b"{not json"}, 422, "VALIDATION_ERROR"),
    ("POST", "/dataset/register", {"json": _ap("User")}, 400, "INVALID_AP"),
    ("PUT", "/dataset/load", {"json": _ap("User")}, 400, "INVALID_AP"),
    ("PUT", "/dataset/load", {"json": _ap("sc:Dataset")}, 400, "INVALID_AP"),
    ("PUT", "/dataset/update", {"json": _ap("sc:Dataset")}, 400, "INVALID_AP"),
    ("PUT", "/dataset/update", {"json": _ap("User")}, 400, "INVALID_AP"),
    ("POST", "/polyglot/query", {"json": _ap("User")}, 400, "QUERY_REFUSED"),
    ("GET", "/polyglot/query/result/none", {}, 404, "QUERY_RESULT_NOT_FOUND"),
    ("POST", "/aplog/store", {}, 400, "INVALID_BODY"),
    ("POST", "/aplog/store", {"data": {"body": "{not json"}}, 400, "INVALID_BODY"),
    ("POST", "/aplog/store", {"data": {"body": "[]"}}, 400, "INVALID_BODY"),
    ("POST", "/aplog/store", BAD_FILE, 400, "INVALID_BODY"),
    ("POST", "/aplog/store", BAD_AP_FILE, 400, "INVALID_AP"),
    (
        "POST",
        "/aplog/store",
        {"data": {"body": json.dumps(_ap("User"))}},
        400,
        "INVALID_AP",
    ),
    *[
        ("POST", path, request, 400, code)
        for path in (
            "/cross-dataset-discovery/search",
            "/query-disambiguation",
            "/in-dataset-discovery/text2sql",
            "/in-dataset-discovery/explore",
            "/dataset-linking/register",
        )
        for request, code in ((BAD_FILE, "INVALID_BODY"), (BAD_AP_FILE, "INVALID_AP"))
    ],
    ("POST", "/dataset-recsys/recommend", BAD_FILE, 400, "INVALID_BODY"),
    # No step of the kind in-dataset discovery runs, and no AP to add one to.
    (
        "POST",
        "/in-dataset-discovery/text2sql",
        {"json": _ap("Analytical_Pattern", "Task")},
        400,
        "INVALID_AP",
    ),
    (
        "POST",
        "/in-dataset-discovery/explore",
        {"json": _ap("NLQ_Operator", "Task")},
        400,
        "INVALID_AP",
    ),
]


@pytest.mark.parametrize("method, path, request_args, status_code, code", REFUSED)
def test_a_refused_request(client, method, path, request_args, status_code, code):
    response = client.request(
        method, f"/api/v1{path}", headers=TOKEN, follow_redirects=False, **request_args
    )

    _check(response, status_code, code)


def test_a_request_without_a_token():
    for path in ("/polyglot/query/result/x", "/aplog/search"):
        _check(TestClient(app).get(f"/api/v1{path}"), 401, "TOKEN_MISSING")


def test_a_request_with_an_invalid_token(monkeypatch):
    async def no_keys():
        return {}

    monkeypatch.setattr(security, "_get_jwks", no_keys)
    response = TestClient(app).get("/api/v1/aplog/search", headers=TOKEN)

    _check(response, 401, "TOKEN_INVALID")


def test_a_token_for_another_service():
    app.dependency_overrides[security.require_valid_token] = lambda: {"aud": "other"}
    try:
        response = TestClient(app).get("/api/v1/aplog/search", headers=TOKEN)
    finally:
        app.dependency_overrides.clear()

    _check(response, 403, "TOKEN_AUDIENCE_MISSING")


def test_a_validation_error_lists_the_fields_and_keeps_the_frameworks_list(client):
    response = client.post(
        "/api/v1/dataset/register",
        json={"ap": {"nodes": [{"id": "a", "labels": []}, {"id": "b"}]}},
        headers=TOKEN,
    )

    body = _check(response, 422, "VALIDATION_ERROR")
    assert body["context"]["errors"] == [
        {"field": "ap.nodes[1].labels", "message": "Field required"},
        {"field": "ap.edges", "message": "Field required"},
    ]
    assert [e["loc"] for e in body["detail"]] == [
        ["body", "ap", "nodes", 1, "labels"],
        ["body", "ap", "edges"],
    ]


def test_a_refused_method_says_which_ones_are_accepted(client):
    response = client.patch("/api/v1/dataset/search", headers=TOKEN)

    assert response.headers["allow"] == "GET"


def test_an_invalid_operator_lists_the_accepted_ones(client):
    response = client.get("/api/v1/aplog/search?operator=x", headers=TOKEN)

    assert response.json()["context"] == {
        "allowed_values": [e.value for e in dataset.OPERATOR_LABELS]
    }


# The routes that call MoMa or Grafeo with nothing else in the way.
AP_BODY = {"data": {"body": json.dumps(_ap("Analytical_Pattern", "Task"))}}
UPDATE = {"json": _ap("sc:Dataset", "User")}
CALLS = [
    ("GET", "/dataset/search", {}),
    ("GET", "/dataset/get/d1", {}),
    ("POST", "/dataset/register", {"json": _ap("sc:Dataset")}),
    ("PUT", "/dataset/load", {"json": DATASET_AP}),
    ("PUT", "/dataset/update", UPDATE),
    ("GET", "/dataset-linking/list/d1", {}),
]


@pytest.mark.parametrize("method, path, request_args", CALLS)
@pytest.mark.parametrize("status_code", [401, 422, 500])
def test_an_error_from_moma_is_a_cause(
    client, monkeypatch, method, path, request_args, status_code
):
    received = {
        "source": "moma-management",
        "code": "INVALID",
        "visibility": "user",
        "message": "citeAs must be a string.",
    }

    async def answer(self, url, **kwargs):
        return httpx.Response(
            status_code, json=received, request=httpx.Request("GET", url)
        )

    monkeypatch.setattr(httpx.AsyncClient, "get", answer)
    response = client.request(method, f"/api/v1{path}", headers=TOKEN, **request_args)

    # Dataset linking tells a refusal apart; the dataset routes answer 502.
    refused = path.startswith("/dataset-linking") and status_code == 422
    body = _check(
        response,
        424 if refused else 502,
        "UPSTREAM_REFUSED" if refused else "UPSTREAM_FAILED",
    )
    assert body["causes"] == [{**received, "statusCode": status_code}]


@pytest.mark.parametrize("method, path, request_args", CALLS)
def test_an_unreachable_moma(client, monkeypatch, method, path, request_args):
    async def fail(self, url, **kwargs):
        raise httpx.ConnectError(SECRET)

    monkeypatch.setattr(httpx.AsyncClient, "get", fail)
    response = client.request(method, f"/api/v1{path}", headers=TOKEN, **request_args)

    body = _check(response, 503, "UPSTREAM_UNREACHABLE")
    assert "causes" not in body


@pytest.mark.parametrize(
    "answers, status_code, code",
    [
        (404, 404, "QUERY_SOURCE_NOT_FOUND"),
        (401, 502, "UPSTREAM_FAILED"),
        (403, 424, "UPSTREAM_REFUSED"),
        (500, 502, "UPSTREAM_FAILED"),
        (httpx.ConnectError(SECRET), 503, "UPSTREAM_UNREACHABLE"),
        (httpx.ReadTimeout(SECRET), 504, "UPSTREAM_TIMEOUT"),
    ],
)
def test_a_query_whose_file_cannot_be_looked_up(
    client, monkeypatch, answers, status_code, code
):
    async def answer(self, url, **kwargs):
        if isinstance(answers, Exception):
            raise answers
        return httpx.Response(answers, text=SECRET, request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx.AsyncClient, "get", answer)
    monkeypatch.setattr(dataset, "store_AP_in_grafeo", lambda ap: None)
    response = client.post(
        "/api/v1/polyglot/query",
        json=json.loads((TESTS / "query" / "query_CSV.json").read_text()),
        headers=TOKEN,
    )

    _check(response, status_code, code)


@pytest.mark.parametrize(
    "method, path, request_args",
    [
        ("GET", "/aplog/search", {}),
        ("GET", "/aplog/get/ap", {}),
        ("DELETE", "/aplog/delete/ap", {}),
        ("POST", "/aplog/store", AP_BODY),
        ("GET", "/dataset/search?user_id=a", {}),
    ],
)
@pytest.mark.parametrize("fails", ["begin", "query"])
def test_a_failing_graph_store(client, monkeypatch, method, path, request_args, fails):
    def answer(path, txId=None, body=None):
        if path == "/tx/begin" and fails == "query":
            return {"session_id": "s"}
        raise requests.HTTPError(SECRET)

    monkeypatch.setattr(log_AP, "_grafeo_post", answer)
    response = client.request(method, f"/api/v1{path}", headers=TOKEN, **request_args)

    _check(response, 500, "INTERNAL_ERROR")


def test_an_ap_that_is_already_stored(client, monkeypatch):
    monkeypatch.setattr(
        log_AP,
        "_grafeo_post",
        lambda path, txId=None, body=None: {"session_id": "s", "rows": [["n"]]},
    )
    response = client.post("/api/v1/aplog/store", headers=TOKEN, **AP_BODY)

    _check(response, 400, "AP_ALREADY_STORED")


@pytest.mark.parametrize("path", ["/aplog/search", "/aplog/get/ap"])
def test_an_unknown_ap_log(client, monkeypatch, path):
    monkeypatch.setattr(
        log_AP,
        "_grafeo_post",
        lambda path, txId=None, body=None: {
            "session_id": "s",
            "columns": [],
            "rows": [],
        },
    )

    _check(client.get(f"/api/v1{path}", headers=TOKEN), 404, "AP_LOG_NOT_FOUND")


def test_register_of_a_known_dataset(client, monkeypatch):
    async def exists(*args, **kwargs):
        return True, {"nodes": [], "edges": []}

    monkeypatch.setattr(dataset, "get_dataset_metadata", exists)
    response = client.post(
        "/api/v1/dataset/register", json=_ap("sc:Dataset"), headers=TOKEN
    )

    _check(response, 409, "DATASET_ALREADY_REGISTERED")


@pytest.mark.parametrize("moved_back", [True, False])
@pytest.mark.parametrize(
    "answers, status_code, code",
    [
        (500, 502, "UPSTREAM_FAILED"),
        (httpx.ConnectError(SECRET), 503, "UPSTREAM_UNREACHABLE"),
        (RuntimeError(SECRET), 500, "INTERNAL_ERROR"),
    ],
)
def test_a_load_that_fails_after_the_move_says_where_the_files_are(
    client, monkeypatch, tmp_path, answers, status_code, code, moved_back
):
    async def exists(*args, **kwargs):
        return True, {"nodes": [], "edges": []}

    async def patch(self, url, **kwargs):
        if not moved_back:
            # From here on, moving the files back fails.
            monkeypatch.setattr(dataset.shutil, "move", cannot_move)
        if isinstance(answers, Exception):
            raise answers
        return httpx.Response(answers, text=SECRET, request=httpx.Request("PATCH", url))

    def cannot_move(*args):
        raise OSError(SECRET)

    (node,) = [n for n in DATASET_AP["ap"]["nodes"] if "sc:Dataset" in n["labels"]]
    folder = tmp_path / node["properties"]["archivedAt"].removeprefix("s3://")
    folder.mkdir(parents=True)
    monkeypatch.setattr(dataset, "get_dataset_metadata", exists)
    monkeypatch.setattr(dataset, "S3_MOUNT", tmp_path)
    monkeypatch.setenv("SCRATCHPAD_DIR", str(tmp_path / "scratchpad"))
    monkeypatch.setenv("DATASET_DIR", str(tmp_path / "dataset"))
    monkeypatch.setattr(httpx.AsyncClient, "patch", patch)
    (tmp_path / "dataset").mkdir()

    response = client.put("/api/v1/dataset/load", json=DATASET_AP, headers=TOKEN)

    body = _check(response, status_code, code)
    assert body["context"]["rollback_failed"] is not moved_back
    assert folder.exists() is moved_back
    where = (
        f"The files were moved back to {node['properties']['archivedAt']}."
        if moved_back
        else "The files could not be moved back, and may be left at their new location."
    )
    assert body["message"].endswith(where)
    assert str(tmp_path) not in response.text


def test_the_documentation_lists_every_code():
    rows = re.findall(
        r"^\| `([A-Z_]+)` \| (\d{3}) \| (user|system) \|",
        (DOCS / "error-codes.md").read_text(),
        re.MULTILINE,
    )

    assert rows == [(c.name, str(c.status), c.visibility) for c in ErrorCode]


def test_the_openapi_document_gives_every_route_the_error_body():
    paths = app.openapi()["paths"]
    schemas = {
        (path, method): operation["responses"]["default"]["content"][
            "application/json"
        ]["schema"]["$ref"]
        for path, methods in paths.items()
        for method, operation in methods.items()
    }

    assert set(schemas.values()) == {"#/components/schemas/ErrorBody"}
    assert "HTTPValidationError" not in json.dumps(paths)
