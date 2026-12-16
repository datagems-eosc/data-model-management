"""The AP log search's startDate and endDate filters (issue #86).

A Task's startTime is the string the client sent. The filters compare its
date part, so they need dates from the caller and date-shaped startTimes in
Grafeo. Grafeo is stubbed here; the query was checked on Grafeo 0.5.44 and
0.6.3.
"""

import pytest
from fastapi.testclient import TestClient

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources import dataset

TOKEN = {"Authorization": "Bearer token"}
SEARCH = "/api/v1/aplog/search"
MATCH = (
    " MATCH (u:User)-[:request]->(t:Task)-[:is_accomplished_by]->"
    "(ap:Analytical_Pattern) "
)
DATED = "t.startTime =~ '[0-9]{4}-[0-9]{2}-[0-9]{2}.*'"
RETURN = "RETURN DISTINCT ap, u, t ORDER BY ap.startTime DESC"


@pytest.fixture
def client():
    app.dependency_overrides[security.require_app_scope] = lambda: {}
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def grafeo(monkeypatch):
    """Records each query the search runs; finds nothing."""
    queries = []
    monkeypatch.setattr(dataset, "grafeo_begin", lambda: None)
    monkeypatch.setattr(dataset, "grafeo_rollback", lambda tx: None)
    monkeypatch.setattr(
        dataset,
        "_run_grafeo_query_in_tx",
        lambda tx, query: queries.append(query) or [],
    )
    return queries


@pytest.mark.parametrize(
    ("params", "where"),
    [
        (
            {"startDate": "2026-03-01"},
            f"{DATED} AND substring(t.startTime, 0, 10) >= '2026-03-01'",
        ),
        (
            {"endDate": "2026-03-31"},
            f"{DATED} AND substring(t.startTime, 0, 10) <= '2026-03-31'",
        ),
        (
            {"startDate": "2026-03-01", "endDate": "2026-03-31"},
            f"{DATED} AND substring(t.startTime, 0, 10) >= '2026-03-01' "
            "AND substring(t.startTime, 0, 10) <= '2026-03-31'",
        ),
        (
            {"userId": "u1", "startDate": "2026-03-01"},
            f'u.id IN ["u1"] AND {DATED} '
            "AND substring(t.startTime, 0, 10) >= '2026-03-01'",
        ),
    ],
)
def test_the_date_filters_compare_the_date_part_of_dated_tasks(
    client, grafeo, params, where
):
    response = client.get(SEARCH, params=params, headers=TOKEN)

    assert response.status_code == 404
    assert grafeo == [f"{MATCH}WHERE {where} {RETURN}"]


def test_without_dates_the_search_has_no_date_clause(client, grafeo):
    client.get(SEARCH, headers=TOKEN)

    assert grafeo == [f"{MATCH}{RETURN}"]


@pytest.mark.parametrize("name", ["startDate", "endDate"])
@pytest.mark.parametrize(
    "value",
    [
        "2026-13-01",  # no such month
        "2026-02-30",  # no such day
        "2026-3-1",  # not zero-padded
        "2026-03-01T00:00:00Z",  # a timestamp, not a date
        "01/03/2026",
        "2026-03-01') OR true //",
    ],
)
def test_a_value_that_is_not_a_date_is_refused(client, grafeo, name, value):
    response = client.get(SEARCH, params={name: value}, headers=TOKEN)

    assert response.status_code == 400
    assert response.json()["error"] == f"{name} must be a date, YYYY-MM-DD"
    assert grafeo == []
