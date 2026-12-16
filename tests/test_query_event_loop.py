"""Checks that a running query leaves the service able to answer other requests.

A query runs DuckDB for as long as it takes. The health routes, which the
deployment's probes call, must still answer meanwhile.
"""

import asyncio
import threading
from pathlib import Path

import httpx
import pandas as pd
import pytest

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources import dataset

QUERY_MIXED = (Path(__file__).parent / "query" / "query_mixed.json").read_text()


@pytest.fixture
def slow_query(monkeypatch):
    """A mixed query that runs until the test releases it, 2 seconds at most.

    Yields the event the query sets when it starts, the event that releases
    it, and the list where it records whether it was released or timed out.
    """
    started = threading.Event()
    released = threading.Event()
    seen = []

    async def query_builder(ap_payload, token):
        return {
            "query": "SELECT 1",
            "software": "DuckDB Query Operator",
            "type": "mixed",
            "args_map": {},
        }

    def run(query_builder):
        started.set()
        seen.append(released.wait(timeout=2))
        return pd.DataFrame({"a": [1]})

    # MoMa, the results folder and Grafeo stay out of the test.
    monkeypatch.setattr(dataset, "extract_query_from_AP", query_builder)
    monkeypatch.setattr(dataset, "execute_query_mixed", run)
    monkeypatch.setattr(
        dataset,
        "upload_csv_to_results",
        lambda content, dataset_id: (f"s3://results/{dataset_id}", dataset_id),
    )
    monkeypatch.setattr(dataset, "upload_ap_to_results", lambda *args: None)
    monkeypatch.setattr(dataset, "store_AP_in_grafeo", lambda ap: None)
    app.dependency_overrides[security.require_app_scope] = lambda: {}
    yield started, released, seen
    released.set()
    app.dependency_overrides.clear()


def test_the_health_route_answers_while_a_query_runs(slow_query):
    started, released, seen = slow_query

    async def scenario():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as client:
            query = asyncio.create_task(
                client.post(
                    "/api/v1/polyglot/query",
                    content=QUERY_MIXED,
                    headers={
                        "Content-Type": "application/json",
                        "Authorization": "Bearer t",
                    },
                )
            )
            while not started.is_set() and not query.done():
                await asyncio.sleep(0.01)
            health = await client.get("/api/v1/health")
            released.set()
            return health, await query

    health, query = asyncio.run(scenario())

    assert health.status_code == 200
    assert seen == [True]
    assert query.status_code == 200
