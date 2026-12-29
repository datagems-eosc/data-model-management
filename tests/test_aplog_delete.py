"""DELETE /aplog/delete/{ap_id} removes what belongs to the AP alone (#90)."""

import json
import re

import pytest
import requests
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
        id_lists = [json.loads(ids) for ids in re.findall(r" IN (\[[\d, ]*\])", query)]
        if query.endswith("DETACH DELETE n"):
            assert query == f"MATCH (n) WHERE id(n) IN {id_lists[0]} DETACH DELETE n"
            for node_id in id_lists[0]:
                if node_id == self.fail_on:
                    raise RuntimeError("delete failed")
                self.staged.append(node_id)
            return {"rows": []}
        assert query.endswith(" RETURN DISTINCT id(n) AS id"), query
        found = {node_id for node_id in self.find(query, id_lists)}
        return {"columns": ["id"], "rows": [[node_id] for node_id in found]}

    def find(self, query, id_lists):
        """The nodes n that one of the delete's queries matches."""
        if query.startswith("MATCH (op)-[:output]->(n:ResultType) WHERE id(op) IN"):
            return [
                target
                for source, target in self.links("output")
                if source in id_lists[0] and "ResultType" in self.nodes[target]
            ]
        if query.startswith("MATCH (n)--(other) WHERE id(n) IN"):
            ends = [(rel["_source"], rel["_target"]) for rel in self.relationships]
            ends += [(target, source) for source, target in ends]
            return [n for n, o in ends if n in id_lists[0] and o not in id_lists[1]]

        literal = re.search(r'\.id (=|<>) ("(?:[^"\\]|\\.)*")', query)
        ap = self.ap_ids.get(json.loads(literal[2]))
        if query.startswith("MATCH (n:Analytical_Pattern) WHERE n.id ="):
            return [] if ap is None else [ap]
        if query.startswith("MATCH (n:Task)-[:is_accomplished_by]->(ap:Analytical"):
            parts = [
                (n, a)
                for n, a in self.links("is_accomplished_by")
                if "Task" in self.nodes[n]
            ]
        else:
            assert query.startswith("MATCH (ap:Analytical_Pattern)-[:consist_of]->(n)")
            parts = [(n, a) for a, n in self.links("consist_of")]
        if literal[1] == "<>":
            return [n for n, a in parts if n in id_lists[0] and a != ap]
        if "'Operator'" in query:
            parts = [
                (n, a)
                for n, a in parts
                if any(label.endswith("Operator") for label in self.nodes[n])
            ]
        return [n for n, a in parts if a == ap]

    def links(self, kind):
        return [
            (rel["_source"], rel["_target"])
            for rel in self.relationships
            if rel["_type"] == kind
        ]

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
        (7, 11, "consist_of"),
        (10, 11, "follows"),
        (1, 7, "is_accomplished_by"),
        (3, 11, "follows"),
    ]:
        grafeo.add_relationship(source, target, kind)

    response = client.delete(f"{DELETE}del-ap", headers=TOKEN)

    assert response.status_code == 200
    assert set(grafeo.nodes) == {0, 1, 4, 5, 6, 7, 8, 9, 10, 11}
    remaining_links = {rel["_id"] for rel in grafeo.relationships}
    assert remaining_links == {0, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14}


def test_delete_ap_keeps_a_file_set_only_it_reads(client, grafeo):
    grafeo.nodes[6] = ["cr__FileSet"]
    grafeo.add_relationship(6, 3, "input")
    grafeo.add_relationship(5, 6, "distribution")

    response = client.delete(f"{DELETE}del-ap", headers=TOKEN)

    assert response.status_code == 200
    assert set(grafeo.nodes) == {0, 4, 5, 6}


def test_delete_ap_removes_its_results_but_not_shared_ones(client, grafeo):
    grafeo.nodes.update({6: ["ResultType"], 7: ["ResultType"], 8: ["Operator"]})
    grafeo.add_relationship(3, 6, "output")
    grafeo.add_relationship(3, 7, "output")
    grafeo.add_relationship(8, 7, "output")

    response = client.delete(f"{DELETE}del-ap", headers=TOKEN)

    assert response.status_code == 200
    assert set(grafeo.nodes) == {0, 4, 5, 7, 8}


def test_delete_ap_keeps_a_dataset_written_as_one_of_its_steps(client, grafeo):
    grafeo.add_relationship(2, 5, "consist_of")

    response = client.delete(f"{DELETE}del-ap", headers=TOKEN)

    assert response.status_code == 200
    assert set(grafeo.nodes) == {0, 4, 5}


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
    assert response.json()["error"] == "AP log with id 'missing' not found"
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
    def refuse():
        raise requests.HTTPError("404 Client Error")

    monkeypatch.setattr(dataset, "grafeo_begin", refuse)

    response = client.delete(f"{DELETE}del-ap", headers=TOKEN)

    assert response.status_code == 500
    assert grafeo.queries == []
    assert grafeo.staged == []
    assert not grafeo.committed
