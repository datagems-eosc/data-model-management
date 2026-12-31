"""Croissant JSON-LD from a dataset's property graph, and the deprecated `POST /convert`."""

import json
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources.converter import convertProfile

PROFILE = Path(__file__).parent / "data" / "zoo" / "zoo_2024_pg.json"


def test_convert_answers_410_to_an_old_client_without_a_token():
    response = TestClient(app).post(
        "/api/v1/convert",
        params={"from": "moma", "to": "croissant"},
        files={"file": ("profile.json", PROFILE.read_bytes())},
    )

    assert response.status_code == 410
    message = (
        "POST /convert is deprecated since v0.3.1 and no longer converts. "
        "Use GET /api/v1/dataset/get/{dataset_id}?format=croissant."
    )
    assert response.json() == {
        "source": "data-model-management",
        "code": "ENDPOINT_GONE",
        "visibility": "system",
        "message": message,
        "error": message,
        "correlationId": response.headers["x-tracking-correlation"],
    }


def test_a_profile_still_converts_to_croissant():
    croissant = json.loads(convertProfile(json.loads(PROFILE.read_text())))
    assert croissant["@id"] == "8930240b-a0e8-46e7-ace8-aab2b42fcc01"


def test_croissant_context_carries_the_changes_the_changelog_names():
    """The `dg` and `@base` IRIs, `examples` no longer typed `@json`, and
    some of the profiler's terms DMM's context lacked, such as
    `encodingFormat` and `unitCode`.
    """
    context = json.loads(convertProfile(json.loads(PROFILE.read_text())))["@context"]

    assert context["@base"] == "https://datagems.eu/id/"
    assert context["@vocab"] == "https://schema.org/"
    assert context["@language"] == "en"
    assert context["dg"] == "https://datagems.eu/ns/"
    assert context["examples"] == "cr:examples"
    assert context["encodingFormat"] == {"@id": "sc:encodingFormat", "@language": None}
    assert context["unitCode"] == {"@id": "sc:unitCode", "@language": None}
    assert context["dataQuality"] == {"@id": "dg:hasDataQuality", "@type": "@json"}


def _profile_with_dataset_size(size):
    """The zoo profile, its dataset node carrying `size` as MoMa stores it.

    The node is picked as the converter picks it, by its `type` property.
    """
    pgjson = json.loads(PROFILE.read_text())
    (dataset,) = [
        n for n in pgjson["nodes"] if n["properties"].get("type") == "sc:Dataset"
    ]
    dataset["properties"]["size"] = size
    return pgjson


@pytest.mark.parametrize("size", [2114922, 0])
def test_the_dataset_size_in_bytes_becomes_a_quantitative_value(size):
    croissant = json.loads(convertProfile(_profile_with_dataset_size(size)))

    assert croissant["size"] == {
        "@type": "QuantitativeValue",
        "value": size,
        "unitCode": "AD",
    }


@pytest.mark.parametrize("absent", [True, False], ids=["absent", "null"])
def test_an_unknown_dataset_size_is_left_out(absent):
    pgjson = (
        json.loads(PROFILE.read_text()) if absent else _profile_with_dataset_size(None)
    )

    croissant = json.loads(convertProfile(pgjson))

    assert "size" not in croissant


def test_get_with_format_croissant_answers_the_size_as_a_quantitative_value(
    monkeypatch,
):
    profile = _profile_with_dataset_size(2114922)

    async def moma(self, url, **kwargs):
        return httpx.Response(200, json=profile, request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx.AsyncClient, "get", moma)
    app.dependency_overrides[security.require_app_scope] = lambda: {}
    try:
        response = TestClient(app).get(
            "/api/v1/dataset/get/8930240b-a0e8-46e7-ace8-aab2b42fcc01",
            params={"format": "croissant"},
            headers={"Authorization": "Bearer token"},
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.json()["message"] == (
        "Dataset with ID 8930240b-a0e8-46e7-ace8-aab2b42fcc01 retrieved successfully"
    )
    dataset = response.json()["dataset"]
    assert dataset["@id"] == "8930240b-a0e8-46e7-ace8-aab2b42fcc01"
    assert dataset["@context"]["dg"] == "https://datagems.eu/ns/"
    assert dataset["size"] == {
        "@type": "QuantitativeValue",
        "value": 2114922,
        "unitCode": "AD",
    }
