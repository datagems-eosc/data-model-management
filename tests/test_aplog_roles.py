"""Storing or deleting an AP log takes a role that may upload a dataset."""

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

import dmm_api.resources.security as security
from dmm_api.main import app
from dmm_api.resources import dataset

TOKEN = {"Authorization": "Bearer token"}
REFUSED = (
    "This operation needs one of the roles: dg_dataset-uploader, dg_system, dg_admin"
)
AP = '{"ap": {"nodes": [], "edges": []}}'


@pytest.fixture
def call(monkeypatch):
    """Store or delete an AP log with the given token claims."""
    done = []
    monkeypatch.setattr(dataset, "store_AP_in_grafeo", lambda ap: done.append("store"))
    monkeypatch.setattr(dataset, "grafeo_begin", lambda: "tx")
    monkeypatch.setattr(dataset, "grafeo_commit", lambda tx: done.append("delete"))
    monkeypatch.setattr(dataset, "_aplog_own_nodes", lambda tx, ap_id: [1])
    monkeypatch.setattr(dataset, "_run_grafeo_query_in_tx", lambda tx, query: [])

    def call(action, claims):
        monkeypatch.setitem(
            app.dependency_overrides, security.require_app_scope, lambda: claims
        )
        client = TestClient(app)
        if action == "store":
            url = "/api/v1/aplog/store"
            return client.post(url, data={"body": AP}, headers=TOKEN), done
        return client.delete("/api/v1/aplog/delete/ap", headers=TOKEN), done

    return call


@pytest.mark.parametrize("role", ["dg_dataset-uploader", "dg_system", "dg_admin"])
@pytest.mark.parametrize(("action", "status"), [("store", 201), ("delete", 200)])
def test_each_allowed_role_passes(call, action, status, role):
    response, done = call(action, {"realm_access": {"roles": ["other", role]}})

    assert response.status_code == status
    assert done == [action]


@pytest.mark.parametrize(
    "claims",
    [
        {},
        {"realm_access": None},
        {"realm_access": {}},
        {"realm_access": {"roles": []}},
        {"realm_access": {"roles": ["dg_user", "dg_dataset-curator"]}},
        {"roles": ["dg_admin"]},  # not where Keycloak puts realm roles
    ],
)
@pytest.mark.parametrize("action", ["store", "delete"])
def test_any_other_token_is_refused_before_anything_is_done(call, action, claims):
    response, done = call(action, claims)

    assert response.status_code == 403
    assert response.json()["error"] == REFUSED
    assert done == []


@pytest.mark.parametrize("action", ["store", "delete"])
def test_a_role_does_not_replace_the_audience(call, monkeypatch, action):
    def wrong_audience():
        raise HTTPException(status_code=403, detail="Token missing required audience")

    call(action, {})
    app.dependency_overrides[security.require_app_scope] = wrong_audience
    client = TestClient(app)
    response = (
        client.post("/api/v1/aplog/store", data={"body": AP}, headers=TOKEN)
        if action == "store"
        else client.delete("/api/v1/aplog/delete/ap", headers=TOKEN)
    )

    assert response.status_code == 403
    assert response.json()["error"] == "Token missing required audience"
