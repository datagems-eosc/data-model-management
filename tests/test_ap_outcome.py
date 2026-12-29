"""A run's outcome, step by step, in the AP log and in the error response.

Issue #102: when an AP does not complete, the caller learns which step failed
and gets what the earlier ones answered, and the AP log records the error on
the step. Grafeo and the called services are stubbed.
"""

import json
from pathlib import Path

import httpx
import pandas as pd
import pytest
from fastapi.testclient import TestClient
from structlog.testing import capture_logs

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources import dataset
from dmm_api.tools.AP.outcome import with_outcome
from dmm_api.tools.AP.parse_AP import APRequest

TESTS = Path(__file__).parent
HEADERS = {"Authorization": "Bearer token", "x-tracking-correlation": "c-1"}


def _load(*parts):
    return json.loads(TESTS.joinpath(*parts).read_text())


# Services that run the whole AP: route, name, request, reply.
WHOLE_AP = [
    (
        "/cross-dataset-discovery/search",
        "Cross-Dataset Discovery",
        _load("cross-dataset", "cdd-search-ap-request.json"),
        _load("cross-dataset", "cdd-search-ap-response.json"),
    ),
    (
        "/query-disambiguation",
        "Query Disambiguation",
        _load("query-disambiguation", "query-disambiguation-request.json"),
        _load("query-disambiguation", "query-disambiguation-response.json"),
    ),
    (
        "/dataset-recsys/recommend",
        "Dataset Recommendation System",
        _load("dataset-recommendation", "dataset-recommender-request.json"),
        _load("dataset-recommendation", "dataset-recommender-response.json"),
    ),
]
DISCOVERY = ["/in-dataset-discovery/text2sql", "/in-dataset-discovery/explore"]
QUESTION = _load("in-dataset", "text2sql", "in-dataset-request.json")
ANSWER = _load("in-dataset", "text2sql", "in-dataset-response.json")
QUERY = _load("query", "query_CSV.json")

REFUSED = "The SQL query has invalid syntax."


@pytest.fixture
def client():
    app.dependency_overrides[security.require_app_scope] = lambda: {}
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def stored(monkeypatch):
    """The APs that the AP log is given."""
    aps = []
    monkeypatch.setattr(
        dataset, "store_AP_in_grafeo", lambda ap: aps.append(ap.model_dump())
    )
    return aps


@pytest.fixture
def answers(monkeypatch):
    """Sets what the called service answers, or raises."""

    def set_answer(answer, status_code=200):
        async def post(self, url, **kwargs):
            if isinstance(answer, Exception):
                raise answer
            return httpx.Response(
                status_code, json=answer, request=httpx.Request("POST", url)
            )

        monkeypatch.setattr(httpx.AsyncClient, "post", post)

    return set_answer


@pytest.fixture
def query(monkeypatch):
    """Sets how the query of a run ends: with an exception, or with rows."""

    def set_end(end):
        async def properties(node_id, token=None):
            return {"encodingFormat": "text/csv", "contentUrl": "s3://dataset/a.csv"}

        def run(query_builder):
            if isinstance(end, Exception):
                raise end
            return end

        monkeypatch.setattr(dataset, "get_node_properties", properties)
        monkeypatch.setattr(dataset, "execute_query_mixed", run)
        monkeypatch.setattr(dataset, "execute_query_postgres", run)
        monkeypatch.setattr(
            dataset, "upload_csv_to_results", lambda csv, id: ("/s3/results/r", id)
        )
        monkeypatch.setattr(dataset, "upload_ap_to_results", lambda *args: None)

    return set_end


def _post(client, path, body):
    return client.post(f"/api/v1{path}", json=body, headers=HEADERS)


def _operators(ap):
    return [n for n in ap["nodes"] if "Operator" in n["labels"]]


def _outcome(ap):
    """The status of the AP's task, then of each operator."""
    (task,) = [n for n in ap["nodes"] if "Task" in n["labels"]]
    outcome = [task["properties"].get("status")]
    for node in _operators(ap):
        kind = "SQL" if "SQL_Operator" in node["labels"] else "other"
        outcome.append(f"{kind}:{node['properties'].get('status')}")
    return outcome


def _ap_id(ap):
    (node,) = [n for n in ap["nodes"] if "Analytical_Pattern" in n["labels"]]
    return node["id"]


def _step_error(ap):
    """The error object of the one step that has one."""
    (text,) = [
        n["properties"]["error"] for n in ap["nodes"] if "error" in n["properties"]
    ]
    return json.loads(text)


def test_the_outcome_replaces_what_the_caller_sent():
    sent = {"status": "succeeded", "error": "mine", "name": "kept"}
    ap = APRequest(
        nodes=[
            {"id": "t", "labels": ["Task"], "properties": dict(sent)},
            {"id": 1, "labels": ["NLQ_Operator"], "properties": dict(sent)},
            {"id": "f", "labels": ["SQL_Operator"], "properties": dict(sent)},
            {"id": "s", "labels": ["Operator"], "properties": dict(sent)},
            {"id": "not-run", "labels": ["SQL_Operator"], "properties": dict(sent)},
            {"id": "d", "labels": ["sc:Dataset"], "properties": dict(sent)},
        ],
        edges=[],
    )
    before = ap.model_copy(deep=True)
    steps = {"1": "succeeded", "f": "failed", "s": "skipped"}

    recorded = with_outcome(ap, steps, {"code": "É"})

    assert {n.id: n.properties for n in recorded.nodes} == {
        "t": {"name": "kept", "status": "failed"},
        1: {"name": "kept", "status": "succeeded"},
        "f": {"name": "kept", "status": "failed", "error": '{"code": "É"}'},
        "s": {"name": "kept", "status": "skipped"},
        "not-run": {"name": "kept"},
        "d": sent,
    }
    assert ap == before


@pytest.mark.parametrize("path, name, request_body, reply", WHOLE_AP)
def test_a_successful_call_records_every_step_as_succeeded(
    client, answers, stored, path, name, request_body, reply
):
    answers(reply)
    response = _post(client, path, request_body)

    assert response.status_code == 200
    (ap,) = stored
    assert _ap_id(ap) == _ap_id(reply["ap"])
    assert _outcome(ap) == ["succeeded", "other:succeeded"]
    # The outcome is for the log: the caller gets the reply as it came.
    returned = {
        n["id"]: n.get("properties", {})
        for n in response.json()["content"]["ap"]["nodes"]
    }
    assert returned == {n["id"]: n.get("properties", {}) for n in reply["ap"]["nodes"]}


@pytest.mark.parametrize("path, name, request_body, reply", WHOLE_AP)
@pytest.mark.parametrize(
    "answer, upstream_status, status_code, code",
    [
        ({"error": "denied"}, 403, 424, "UPSTREAM_REFUSED"),
        # A service that echoes the AP it was sent, along with its error.
        ({"ap": {"nodes": [], "edges": []}}, 500, 502, "UPSTREAM_FAILED"),
        (httpx.ConnectError("svc.internal"), None, 503, "UPSTREAM_UNREACHABLE"),
        (httpx.ReadTimeout("svc.internal"), None, 504, "UPSTREAM_TIMEOUT"),
    ],
)
def test_a_failed_call_records_the_ap_that_was_sent_with_the_error(
    client,
    answers,
    stored,
    path,
    name,
    request_body,
    reply,
    answer,
    upstream_status,
    status_code,
    code,
):
    answers(answer, upstream_status)
    response = _post(client, path, request_body)

    body = response.json()
    assert (response.status_code, body["code"]) == (status_code, code)
    (ap,) = stored
    assert _ap_id(ap) == _ap_id(request_body["ap"])
    assert _outcome(ap) == ["failed", "other:failed"]
    context = {"source": name}
    if upstream_status:
        context["statusCode"] = upstream_status
    error = {
        "statusCode": status_code,
        "source": "data-model-management",
        "code": code,
        "visibility": "system",
        "message": body["message"],
        "correlationId": "c-1",
        "context": context,
    }
    if upstream_status:
        error["causes"] = body["causes"]
    assert _step_error(ap) == error
    (step,) = _operators(request_body["ap"])
    assert body["context"] == {
        **context,
        "execution": {
            "apId": _ap_id(request_body["ap"]),
            "executionId": "c-1",
            "status": "failed",
            "nodes": [
                {
                    "id": step["id"],
                    "labels": step["labels"],
                    "status": "failed",
                    "error": error,
                }
            ],
        },
    }


@pytest.mark.parametrize("path", DISCOVERY)
def test_a_failed_discovery_skips_the_query(client, answers, stored, path):
    answers({"error": "denied"}, 403)
    response = _post(client, path, QUESTION)

    assert response.status_code == 424
    assert response.json()["code"] == "UPSTREAM_REFUSED"
    (ap,) = stored
    # The request's own SQL operator, and the one this service adds.
    assert _outcome(ap) == ["failed", "other:failed", "SQL:skipped", "SQL:skipped"]
    assert _step_error(ap)["code"] == "UPSTREAM_REFUSED"
    nodes = response.json()["context"]["execution"]["nodes"]
    assert [n["status"] for n in nodes] == ["failed", "skipped", "skipped"]


@pytest.mark.parametrize("path", DISCOVERY)
@pytest.mark.parametrize(
    "reply",
    [
        [],
        {"metadata": {}},
        {"ap": {"nodes": "none"}},
        # The AP it was sent, without a SQL operator.
        {"ap": {"nodes": QUESTION["ap"]["nodes"][:4], "edges": []}},
    ],
)
def test_a_discovery_that_finds_no_query_has_failed(
    client, answers, stored, path, reply
):
    answers(reply)
    response = _post(client, path, QUESTION)

    assert response.status_code == 502
    assert response.json()["code"] == "UPSTREAM_FAILED"
    assert response.json()["message"].endswith(" returned no query to run.")
    (ap,) = stored
    assert _outcome(ap) == ["failed", "other:failed", "SQL:skipped", "SQL:skipped"]


@pytest.mark.parametrize("path", DISCOVERY)
def test_a_query_that_fails_after_the_discovery(client, answers, stored, query, path):
    answers({**ANSWER, "metadata": {"rows": 3}})
    query(dataset._QueryRefused(REFUSED))
    response = _post(client, path, QUESTION)

    error = {
        "statusCode": 400,
        "source": "data-model-management",
        "code": "QUERY_REFUSED",
        "visibility": "user",
        "message": REFUSED,
        "correlationId": "c-1",
    }
    discovery, sql = _operators(ANSWER["ap"])
    context = {
        "execution": {
            "apId": _ap_id(ANSWER["ap"]),
            "executionId": "c-1",
            "status": "failed",
            "nodes": [
                {
                    "id": discovery["id"],
                    "labels": discovery["labels"],
                    "status": "succeeded",
                    # As it came, the generated SQL included.
                    "response": {"ap": ANSWER["ap"], "metadata": {"rows": 3}},
                },
                {
                    "id": sql["id"],
                    "labels": sql["labels"],
                    "status": "failed",
                    "error": error,
                },
            ],
        }
    }
    assert response.status_code == 424
    assert response.json() == {
        "source": "data-model-management",
        "code": "AP_EXECUTION_FAILED",
        "visibility": "user",
        "message": "The analysis could not be completed.",
        "error": "The analysis could not be completed.",
        "correlationId": "c-1",
        "context": context,
        "details": context,
        "causes": [error],
    }
    (ap,) = stored
    assert _ap_id(ap) == _ap_id(ANSWER["ap"])
    assert _outcome(ap) == ["failed", "other:succeeded", "SQL:failed"]
    assert _step_error(ap) == error


def test_the_causes_of_a_failed_query_follow_it_closest_first(
    client, answers, stored, monkeypatch
):
    moma = {
        "source": "moma-management",
        "code": "FORBIDDEN",
        "visibility": "user",
        "message": "You may not read this file.",
    }

    async def get(self, url, **kwargs):
        return httpx.Response(403, json=moma, request=httpx.Request("GET", url))

    answers(ANSWER)
    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    response = _post(client, DISCOVERY[0], QUESTION)

    first, last = response.json()["causes"]
    assert (first["code"], first["statusCode"]) == ("UPSTREAM_REFUSED", 424)
    assert "causes" not in first
    assert last == {**moma, "statusCode": 403}
    # The log keeps the step's error whole.
    assert _step_error(stored[0]) == {**first, "causes": [last]}


def test_a_failure_of_the_service_itself_says_nothing_internal(
    client, answers, stored, query
):
    answers(ANSWER)
    query(RuntimeError("host=db.internal"))
    response = _post(client, DISCOVERY[0], QUESTION)

    assert response.status_code == 424
    (cause,) = response.json()["causes"]
    assert (cause["code"], cause["statusCode"]) == ("INTERNAL_ERROR", 500)
    assert "db.internal" not in response.text + json.dumps(stored)


def test_a_discovery_and_its_query_that_succeed(client, answers, stored, query):
    answers(ANSWER)
    query(pd.DataFrame({"a": [1]}))
    response = _post(client, DISCOVERY[0], QUESTION)

    assert response.status_code == 200
    (ap,) = stored
    assert _outcome(ap) == ["succeeded", "other:succeeded", "SQL:succeeded"]


def test_a_query_that_succeeds(client, stored, query):
    query(pd.DataFrame({"a": [1]}))
    response = _post(client, "/polyglot/query", QUERY)

    assert response.status_code == 200
    (ap,) = stored
    assert _outcome(ap) == ["succeeded", "SQL:succeeded"]


@pytest.mark.parametrize(
    "end, status_code, code",
    [
        (dataset._QueryRefused(REFUSED), 400, "QUERY_REFUSED"),
        (RuntimeError("host=db.internal"), 500, "INTERNAL_ERROR"),
    ],
)
def test_a_query_that_fails_keeps_its_status_and_is_recorded(
    client, stored, query, end, status_code, code
):
    query(end)
    response = _post(client, "/polyglot/query", QUERY)

    body = response.json()
    assert (response.status_code, body["code"]) == (status_code, code)
    (ap,) = stored
    assert _outcome(ap) == ["failed", "SQL:failed"]
    (node,) = body["context"]["execution"]["nodes"]
    assert node["error"] == _step_error(ap)
    assert (node["error"]["code"], node["error"]["statusCode"]) == (code, status_code)


def test_a_query_whose_result_cannot_be_kept_records_the_ap_that_was_sent(
    client, stored, query, monkeypatch
):
    def full(*args):
        raise RuntimeError("no space")

    query(pd.DataFrame({"a": [1]}))
    monkeypatch.setattr(dataset, "upload_csv_to_results", full)
    response = _post(client, "/polyglot/query", QUERY)

    assert response.status_code == 500
    # Without the node that the run had added for its output.
    (ap,) = stored
    assert [n["id"] for n in ap["nodes"]] == [n["id"] for n in QUERY["ap"]["nodes"]]


def test_an_ap_with_nothing_to_run_is_not_recorded(client, stored, query):
    query(pd.DataFrame())
    no_query = json.loads(json.dumps(QUERY))
    (operator,) = _operators(no_query["ap"])
    operator["properties"]["query"] = " "
    other_software = json.loads(json.dumps(QUERY))
    (operator,) = _operators(other_software["ap"])
    operator["properties"]["name"] = "Ontop"
    for body in (no_query, other_software):
        response = _post(client, "/polyglot/query", body)

        assert response.status_code == 400
        assert response.json()["code"] == "QUERY_REFUSED"
        assert "context" not in response.json()
    assert stored == []


def test_a_failure_that_cannot_be_recorded_still_reaches_the_caller(
    client, monkeypatch, query
):
    def fail(ap):
        raise RuntimeError("store down")

    monkeypatch.setattr(dataset, "store_AP_in_grafeo", fail)
    query(dataset._QueryRefused(REFUSED))
    with capture_logs() as logs:
        response = _post(client, "/polyglot/query", QUERY)

    assert response.status_code == 400
    assert response.json()["message"] == REFUSED
    (entry,) = [e for e in logs if e["event"] == "AP storage failed"]
    assert entry["log_level"] == "warning"
