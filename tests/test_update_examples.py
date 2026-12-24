"""The profile update examples, sent through PUT /dataset/update.

The examples under `tests/update/dataset_profile/` follow what the dataset
profiler sends. These tests check what the route makes of them: which nodes
and edges reach MoMa, that the dataset's `size` and `encodingFormat` arrive
as the profiler wrote them, and when the dataset is marked ready.

The examples are also the reference for the property naming the platform
agreed on, following Neo4j's naming recommendations within PG-JSON: property
keys in lowerCamelCase, no property whose value is null (Neo4j and MoMa store
none), and dates as ISO dates: `publishedDate` on the request's nodes, `datePublished`
on the dataset.

MoMa, Grafeo and the token check are stubbed. `conftest.py` loads `dev.env`,
so a call that was not stubbed would reach the dev deployment: every other
outgoing request fails the test instead.
"""

import json
import re
from datetime import date
from pathlib import Path

import httpx
import pytest
import requests
from fastapi.testclient import TestClient
from structlog.testing import capture_logs

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources import dataset

TOKEN = {"Authorization": "Bearer token"}
UPDATE = "/api/v1/dataset/update"
EXAMPLES = Path(__file__).parent / "update" / "dataset_profile"
# The nodes that describe the request itself; everything else in a profile
# AP describes the dataset.
AP_LABELS = {"Analytical_Pattern", "DataModelManagement_Operator", "User", "Task"}
EXAMPLE_NAMES = [
    "zoo_light.json",
    "zoo_heavy.json",
    "oasa_light.json",
    "database_light.json",
    "database_heavy.json",
]
LOWER_CAMEL_CASE = re.compile(r"[a-z][a-zA-Z0-9]*")


def _load(name: str) -> dict:
    return json.loads((EXAMPLES / name).read_text())


def _dataset_node(nodes: list[dict]) -> dict:
    (node,) = [n for n in nodes if "sc:Dataset" in n["labels"]]
    return node


def _edge_keys(edges: list[dict]) -> set[tuple]:
    return {(e["from"], e["to"], tuple(e["labels"])) for e in edges}


def _properties(name: str):
    """Yields (where, key, value) for every property of every node and edge."""
    ap = _load(name)["ap"]
    for node in ap["nodes"]:
        for key, value in node.get("properties", {}).items():
            yield f"node {node['id']}", key, value
    for edge in ap["edges"]:
        where = f"edge {edge['from']} -{edge['labels']}-> {edge['to']}"
        for key, value in edge.get("properties", {}).items():
            yield where, key, value


def _is_iso_date(value) -> bool:
    try:
        return date.fromisoformat(value).isoformat() == value
    except (TypeError, ValueError):
        return False


@pytest.fixture
def client():
    app.dependency_overrides[security.require_app_scope] = lambda: {}
    yield TestClient(app)
    app.dependency_overrides.clear()


@pytest.fixture
def services(monkeypatch):
    """Answers MoMa's existence check, records the upsert and the owner link."""
    calls = {"upserts": [], "owners": []}

    async def get(self, url, params=None, **kwargs):
        return httpx.Response(
            200,
            json={"datasets": [{"id": "found"}], "page": 1, "pageSize": 1, "total": 1},
            request=httpx.Request("GET", url),
        )

    async def post(self, url, json=None, **kwargs):
        calls["upserts"].append(json)
        return httpx.Response(200, json={}, request=httpx.Request("POST", url))

    async def unexpected_async(self, method_or_url, *args, **kwargs):
        pytest.fail(f"unexpected outgoing request: {method_or_url}")

    def unexpected_sync(self, method, url, *args, **kwargs):
        pytest.fail(f"unexpected outgoing request: {method} {url}")

    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    for name in ("put", "patch", "delete", "request"):
        monkeypatch.setattr(httpx.AsyncClient, name, unexpected_async)
    monkeypatch.setattr(requests.Session, "request", unexpected_sync)
    monkeypatch.setattr(
        dataset,
        "add_dataset_user_connection",
        lambda user_id, dataset_id: calls["owners"].append(dataset_id),
    )
    return calls


@pytest.mark.parametrize(
    "name, ready",
    [
        ("zoo_light.json", False),
        ("zoo_heavy.json", True),
        ("oasa_light.json", False),
        ("database_light.json", False),
        ("database_heavy.json", True),
    ],
)
def test_an_example_reaches_moma_as_the_profiler_wrote_it(
    client, services, name, ready
):
    example = _load(name)
    sent_nodes = example["ap"]["nodes"]
    sent_edges = example["ap"]["edges"]
    data_ids = {n["id"] for n in sent_nodes if not AP_LABELS & set(n["labels"])}
    sent_dataset = _dataset_node(sent_nodes)

    response = client.put(UPDATE, json=example, headers=TOKEN)

    assert response.status_code == 200, response.text
    (upsert,) = services["upserts"]
    assert {n["id"] for n in upsert["nodes"]} == data_ids
    assert _edge_keys(upsert["edges"]) == {
        key for key in _edge_keys(sent_edges) if {key[0], key[1]} <= data_ids
    }

    expected = dict(sent_dataset["properties"])
    if ready:
        expected["status"] = "ready"
    assert _dataset_node(upsert["nodes"])["properties"] == expected
    assert services["owners"] == ([sent_dataset["id"]] if ready else [])


def test_a_null_property_is_dropped_with_a_warning_and_the_others_reach_moma(
    client, services
):
    example = _load("zoo_light.json")
    sent_dataset = _dataset_node(example["ap"]["nodes"])
    sent_dataset["properties"].update(name="A new title", url=None, citeAs=None)
    expected = {
        key: value
        for key, value in sent_dataset["properties"].items()
        if key not in ("citeAs", "url")
    }

    with capture_logs() as logs:
        response = client.put(UPDATE, json=example, headers=TOKEN)

    assert response.status_code == 200, response.text
    (upsert,) = services["upserts"]
    assert _dataset_node(upsert["nodes"])["properties"] == expected
    warnings = [e for e in logs if e["log_level"] == "warning"]
    assert warnings == [
        {
            "event": "Dropped null properties from a dataset update",
            "log_level": "warning",
            "dataset_ids": [sent_dataset["id"]],
            "node_id": sent_dataset["id"],
            "labels": sent_dataset["labels"],
            "dropped_properties": ["citeAs", "url"],
        }
    ]


def test_a_null_on_a_file_node_is_dropped_with_a_warning_naming_that_node(
    client, services
):
    example = _load("zoo_light.json")
    nodes = example["ap"]["nodes"]
    file_node = next(n for n in nodes if "cr:FileObject" in n["labels"])
    file_node["properties"]["description"] = None
    expected = {
        key: value
        for key, value in file_node["properties"].items()
        if key != "description"
    }
    dataset_id = _dataset_node(nodes)["id"]

    with capture_logs() as logs:
        response = client.put(UPDATE, json=example, headers=TOKEN)

    assert response.status_code == 200, response.text
    (upsert,) = services["upserts"]
    (sent_file,) = [n for n in upsert["nodes"] if n["id"] == file_node["id"]]
    assert sent_file["properties"] == expected
    warnings = [e for e in logs if e["log_level"] == "warning"]
    assert warnings == [
        {
            "event": "Dropped null properties from a dataset update",
            "log_level": "warning",
            "dataset_ids": [dataset_id],
            "node_id": file_node["id"],
            "labels": file_node["labels"],
            "dropped_properties": ["description"],
        }
    ]


def test_an_update_without_nulls_logs_no_warning(client, services):
    with capture_logs() as logs:
        response = client.put(UPDATE, json=_load("zoo_light.json"), headers=TOKEN)

    assert response.status_code == 200, response.text
    assert [e for e in logs if e["log_level"] == "warning"] == []


@pytest.mark.parametrize(
    "name, profile_stage, ready",
    [
        ("zoo_light.json", "heavy", True),
        ("database_light.json", "heavy", True),
        ("zoo_heavy.json", "light", False),
        ("database_heavy.json", "light", False),
        ("zoo_light.json", "light", False),
        ("zoo_heavy.json", "heavy", True),
    ],
)
def test_profile_stage_decides_readiness_over_the_record_sets(
    client, services, name, profile_stage, ready
):
    example = _load(name)
    sent_dataset = _dataset_node(example["ap"]["nodes"])

    response = client.put(
        UPDATE, params={"profile_stage": profile_stage}, json=example, headers=TOKEN
    )

    assert response.status_code == 200, response.text
    properties = _dataset_node(services["upserts"][0]["nodes"])["properties"]
    assert properties.get("status") == (
        "ready" if ready else sent_dataset["properties"].get("status")
    )
    assert services["owners"] == ([sent_dataset["id"]] if ready else [])


def test_an_unknown_profile_stage_is_refused(client, services):
    response = client.put(
        UPDATE,
        params={"profile_stage": "medium"},
        json=_load("zoo_heavy.json"),
        headers=TOKEN,
    )

    assert response.status_code == 422
    (error,) = response.json()["detail"]
    assert error["loc"] == ["query", "profile_stage"]
    assert error["input"] == "medium"
    assert services["upserts"] == []


def test_an_unknown_dataset_is_refused_without_naming_the_database(
    client, services, monkeypatch
):
    async def get(self, url, params=None, **kwargs):
        return httpx.Response(
            200,
            json={"datasets": [], "page": 1, "pageSize": 1, "total": 0},
            request=httpx.Request("GET", url),
        )

    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    example = _load("zoo_light.json")
    dataset_id = _dataset_node(example["ap"]["nodes"])["id"]

    response = client.put(UPDATE, json=example, headers=TOKEN)

    assert response.status_code == 404, response.text
    assert response.json()["error"] == (
        f"Dataset with ID {dataset_id} not found. "
        "Please register it first using /dataset/register."
    )
    assert services["upserts"] == []


@pytest.mark.parametrize(
    "name, size",
    [
        ("zoo_light.json", 3907043),
        ("zoo_heavy.json", 3907043),
        ("oasa_light.json", 2407043),
        ("database_light.json", None),
        ("database_heavy.json", None),
    ],
)
def test_size_reaches_moma_as_an_integer_or_not_at_all(client, services, name, size):
    response = client.put(UPDATE, json=_load(name), headers=TOKEN)

    assert response.status_code == 200, response.text
    properties = _dataset_node(services["upserts"][0]["nodes"])["properties"]
    if size is None:
        assert "size" not in properties
    else:
        assert type(properties["size"]) is int
        assert properties["size"] == size


@pytest.mark.parametrize(
    "name, formats",
    [
        ("zoo_light.json", ["text/csv"]),
        ("oasa_light.json", ["text/csv"]),
        ("database_light.json", ["text/sql"]),
    ],
)
def test_encoding_format_reaches_moma_as_a_list(client, services, name, formats):
    response = client.put(UPDATE, json=_load(name), headers=TOKEN)

    assert response.status_code == 200, response.text
    properties = _dataset_node(services["upserts"][0]["nodes"])["properties"]
    assert properties["encodingFormat"] == formats


@pytest.mark.parametrize("name", EXAMPLE_NAMES)
def test_every_property_key_is_lower_camel_case(name):
    wrong = [
        (where, key)
        for where, key, _ in _properties(name)
        if not LOWER_CAMEL_CASE.fullmatch(key)
    ]
    assert wrong == []


@pytest.mark.parametrize("name", EXAMPLE_NAMES)
def test_no_property_is_null(name):
    null = [(where, key) for where, key, value in _properties(name) if value is None]
    assert null == []


@pytest.mark.parametrize("name", EXAMPLE_NAMES)
@pytest.mark.parametrize("date_key", ["publishedDate", "datePublished"])
def test_every_published_date_is_an_iso_date(name, date_key):
    dates = [
        (where, value) for where, key, value in _properties(name) if key == date_key
    ]
    assert dates != []
    assert [(where, v) for where, v in dates if not _is_iso_date(v)] == []
