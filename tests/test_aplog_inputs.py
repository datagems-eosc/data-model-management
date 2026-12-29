"""The AP log's search and read reach an operator's inputs and its datasets.

A client links an input to its operator (`file -input-> operator`) and an
output from it, and the service stores the label `sc:Dataset` as `sc__Dataset`.
Grafeo is stubbed here; the queries were checked on Grafeo 0.6.3.
"""

import re

import pytest

from dmm_api.resources import dataset
from dmm_api.tools.AP import log_AP
from dmm_api.tools.AP.parse_AP import APRequest

STORED = "".join(
    log_AP.AP_to_Grafeo(
        APRequest(
            nodes=[
                {"id": "t", "labels": ["Task"]},
                {"id": "ap", "labels": ["Analytical_Pattern"]},
                {"id": "d", "labels": ["sc:Dataset"]},
                {"id": "f", "labels": ["cr:FileObject"]},
            ],
            edges=[],
        )
    )[1]
)


@pytest.mark.parametrize(
    ("filters", "labels"),
    [
        ({"datasetId": ["d"]}, {"ds": "sc__Dataset", "fo": "cr__FileObject"}),
        ({"fileObjectId": ["f"]}, {"fo": "cr__FileObject"}),
    ],
)
def test_the_id_filters_match_the_labels_the_service_stores(filters, labels):
    query = dataset.get_aps(**filters)

    assert dict(re.findall(r"\((ds|fo):(\w+)\)", query)) == labels
    assert all(f":{label} " in STORED for label in labels.values())


@pytest.mark.parametrize("filters", [{"datasetId": ["d"]}, {"fileObjectId": ["f"]}])
def test_the_id_filters_follow_inputs_and_outputs(filters):
    links = re.findall(r"<?-\[:input\|output\]->?", dataset.get_aps(**filters))

    assert set(links) == {"-[:input|output]-"}


def test_a_read_follows_inputs_and_outputs(monkeypatch):
    queries = []
    monkeypatch.setattr(
        dataset, "_run_grafeo_query_in_tx", lambda tx, q: queries.append(q) or []
    )

    dataset.get_full_aplogs(["ap"], "tx")

    links = re.findall(r"<?-\[r?:input\|output\]->?", " ".join(queries))
    assert links == [
        "-[r:input|output]-",
        "-[:input|output]-",
        "-[:input|output]-",
    ]


def test_a_read_keeps_the_links_of_grafeos_node_zero():
    ap = log_AP.Grafeo_to_AP(
        {
            "ap": {
                "nodes": {
                    0: {"_id": 0, "_labels": ["User"], "id": "u"},
                    1: {"_id": 1, "_labels": ["Task"], "id": "t"},
                },
                "edges": {
                    0: {"_id": 0, "_source": 0, "_target": 1, "_type": "request"}
                },
            }
        }
    )

    assert ap["ap"]["edges"] == [{"from": "u", "to": "t", "labels": ["request"]}]
