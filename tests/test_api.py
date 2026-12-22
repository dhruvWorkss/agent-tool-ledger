import pytest
from fastapi.testclient import TestClient

from toolledger import api
from toolledger.ledger import Ledger, NeedsReview, make_op_id


@pytest.fixture()
def client(tmp_path, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(api, "ledger", Ledger(str(tmp_path / "l.db"), lease_seconds=30, clock=lambda: clock[0]))
    api.ledger.run("r", "send_email", {"to": "a@x.com"}, lambda to: "sent")
    op = make_op_id("r", "charge", {"amount": 5})
    api.ledger._claim(op, "r", "charge", {"amount": 5}, "dead")
    clock[0] += 31
    with pytest.raises(NeedsReview):
        api.ledger.run("r", "charge", {"amount": 5}, lambda amount: "x")
    return TestClient(api.app), op


def test_lists_operations_with_counts(client):
    c, _ = client
    data = c.get("/api/ops").json()
    assert data["counts"] == {"succeeded": 1, "needs_review": 1}


def test_resolve_needs_the_admin_token_when_set(client, monkeypatch):
    c, op = client
    monkeypatch.setenv("ADMIN_TOKEN", "secret")
    assert c.post(f"/api/ops/{op}/resolve", json={"happened": False}).status_code == 401
    assert c.post(f"/api/ops/{op}/resolve", json={"happened": False}, headers={"X-Admin-Token": "secret"}).status_code == 200
    assert c.post(f"/api/ops/{op}/resolve", json={"happened": False}, headers={"X-Admin-Token": "secret"}).status_code == 409


def test_dashboard_page_is_served(client):
    assert "Tool ledger" in client[0].get("/").text
