import json
import re

import pytest
from fastapi.testclient import TestClient

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources import dataset

TOKEN = {"Authorization": "Bearer token"}
DELETE = "/api/v1/aplog/delete/"


class Grafeo:
    """Provide Grafeo's columnar results and stage node deletions until commit."""

    def __init__(self):
        self.ap_ids = {"del-ap": 2}
        self.nodes = {
            0: ["User"],
            1: ["Task"],
            2: ["Analytical_Pattern"],
            3: ["SQL_Operator"],
            4: ["cr__FileObject"],
            5: ["sc__Dataset"],
        }
        self.relationships = [
            {"_id": index, "_source": source, "_target": target, "_type": kind}
            for index, (source, target, kind) in enumerate(
                [
                    (0, 1, "request"),
                    (1, 2, "is_accomplished_by"),
                    (2, 3, "consist_of"),
                    (4, 3, "input"),
                    (5, 4, "distribution"),
                ]
            )
        ]
        self.staged = []
        self.queries = []
        self.fail_on = None
        self.committed = False
        self.rolled_back = False

    def add_relationship(self, source, target, kind):
        self.relationships.append(
            {
                "_id": len(self.relationships),
                "_source": source,
                "_target": target,
                "_type": kind,
            }
        )

    def execute(self, tx_id, query):
        assert tx_id == "test-tx"
        self.queries.append(query)
        if "RETURN DISTINCT id(ap) AS ap_id" in query:
            ap_literal = next(
                line.split(" = ", 1)[1]
                for line in query.splitlines()
                if "WHERE ap.id = " in line
            )
            ap_id = self.ap_ids.get(json.loads(ap_literal))
            return {
                "columns": ["ap_id", "node_id", "labels"],
                "rows": []
                if ap_id is None
                else [
                    [ap_id, node_id, labels] for node_id, labels in self.nodes.items()
                ],
            }

        if "RETURN r, labels(a) AS source_labels" in query:
            ids_match = re.search(r"id\(a\) IN \[([\d, ]+)\]", query)
            ids = {int(node_id) for node_id in ids_match[1].split(", ")}
            return {
                "columns": ["r", "source_labels", "target_labels"],
                "rows": [
                    [rel, self.nodes[rel["_source"]], self.nodes[rel["_target"]]]
                    for rel in self.relationships
                    if rel["_source"] in ids or rel["_target"] in ids
                ],
            }

        match = re.fullmatch(
            r"MATCH \(n\) WHERE id\(n\) = (\d+) DETACH DELETE n", query
        )
        assert match, query
        node_id = int(match[1])
        if node_id == self.fail_on:
            raise RuntimeError("delete failed")
        self.staged.append(node_id)
        return {"rows": []}

    def commit(self, tx_id):
        assert tx_id == "test-tx"
        for node_id in self.staged:
            del self.nodes[node_id]
        self.relationships = [
            rel
            for rel in self.relationships
            if rel["_source"] not in self.staged and rel["_target"] not in self.staged
        ]
        self.committed = True

    def rollback(self, tx_id):
        assert tx_id == "test-tx"
        self.rolled_back = True


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setitem(
        app.dependency_overrides, security.require_app_scope, lambda: {}
    )
    return TestClient(app)


@pytest.fixture
def grafeo(monkeypatch):
    graph = Grafeo()
    monkeypatch.setattr(dataset, "grafeo_begin", lambda: "test-tx")
    monkeypatch.setattr(dataset, "grafeo_execute", graph.execute)
    monkeypatch.setattr(dataset, "grafeo_commit", graph.commit)
    monkeypatch.setattr(dataset, "grafeo_rollback", graph.rollback)
    return graph


def test_delete_ap_uses_numeric_node_ids_and_preserves_catalogue_links(client, grafeo):
    response = client.delete(f"{DELETE}del-ap", headers=TOKEN)

    assert response.status_code == response.json()["code"] == 200
    assert set(grafeo.nodes) == {0, 4, 5}
    assert [rel["_id"] for rel in grafeo.relationships] == [4]
    assert grafeo.committed
    assert not grafeo.rolled_back


def test_delete_ap_keeps_other_aps_and_shared_components(client, grafeo):
    grafeo.ap_ids["other-ap"] = 7
    grafeo.nodes.update(
        {
            6: ["Task"],
            7: ["Analytical_Pattern"],
            8: ["SQL_Operator"],
            9: ["dg__DatabaseConnection"],
            10: ["Operator"],
            11: ["Operator"],
            12: ["Operator"],
        }
    )
    for source, target, kind in [
        (0, 6, "request"),
        (6, 7, "is_accomplished_by"),
        (7, 8, "consist_of"),
        (4, 8, "input"),
        (4, 9, "contained_in"),
        (2, 10, "consist_of"),
        (7, 10, "consist_of"),
        (10, 11, "follows"),
        (3, 12, "follows"),
        (1, 7, "is_accomplished_by"),
        (3, 11, "follows"),
    ]:
        grafeo.add_relationship(source, target, kind)

    response = client.delete(f"{DELETE}del-ap", headers=TOKEN)

    assert response.status_code == 200
    assert set(grafeo.nodes) == {0, 1, 4, 5, 6, 7, 8, 9, 10, 11}
    remaining_links = {rel["_id"] for rel in grafeo.relationships}
    assert remaining_links == {0, 4, 5, 6, 7, 8, 9, 11, 12, 14}


def test_delete_an_ap_with_internal_id_zero_and_no_task(client, grafeo):
    grafeo.ap_ids = {'del"ap': 0}
    grafeo.nodes = {0: ["Analytical_Pattern"]}
    grafeo.relationships = []

    response = client.delete(f'{DELETE}del"ap', headers=TOKEN)

    assert response.status_code == 200
    assert grafeo.nodes == {}


def test_delete_missing_ap_returns_404(client, grafeo):
    response = client.delete(f"{DELETE}missing", headers=TOKEN)

    assert response.status_code == 404
    assert grafeo.staged == []
    assert grafeo.rolled_back


def test_delete_ap_refuses_invalid_grafeo_data_before_writing(client, grafeo):
    grafeo.nodes[3] = None

    response = client.delete(f"{DELETE}del-ap", headers=TOKEN)

    assert response.status_code == 500
    assert grafeo.staged == []
    assert grafeo.rolled_back


def test_delete_ap_rolls_back_when_a_delete_fails(client, grafeo):
    grafeo.fail_on = 2
    original_nodes = grafeo.nodes.copy()
    original_relationships = grafeo.relationships.copy()

    response = client.delete(f"{DELETE}del-ap", headers=TOKEN)

    assert response.status_code == 500
    assert grafeo.staged == [1]
    assert grafeo.nodes == original_nodes
    assert grafeo.relationships == original_relationships
    assert grafeo.rolled_back
    assert not grafeo.committed


def test_delete_ap_requires_a_transaction(client, grafeo, monkeypatch):
    monkeypatch.setattr(dataset, "grafeo_begin", lambda: None)

    response = client.delete(f"{DELETE}del-ap", headers=TOKEN)

    assert response.status_code == 500
    assert grafeo.queries == []
    assert grafeo.staged == []
    assert not grafeo.committed
