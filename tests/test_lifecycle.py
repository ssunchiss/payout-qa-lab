import json

import allure
import pytest

from payout_lab.events import publish_one


@allure.feature("Payout lifecycle")
@pytest.mark.e2e
def test_rest_grpc_outbox_event_and_settlement(lab):
    with allure.step("Reserve funds and persist the outbox event atomically"):
        response = lab.submit(amount_minor=3500)
        assert response.status_code == 201
        created = response.json()
        assert created == {
            "id": created["id"], "status": "accepted", "amount_minor": 3500,
            "currency": "RUB", "wallet_id": "demo-wallet",
        }
        payout_url = f"/payouts/{created['id']}"
        assert lab.http.get(payout_url).json() == created
        state = lab.state()
        assert state["wallet"] == {"available": 6500, "reserved": 3500, "paid": 0}
        assert len(state["outbox"]) == 1
        event_id = state["outbox"][0]["event_id"]
        assert state["outbox"] == [{"event_id": event_id, "payout_id": created["id"], "published": 0}]
        assert state["processed"] == []
    with allure.step("Verify the versioned message and settle the payout"):
        assert publish_one(lab.store, lab.broker)
        payload = lab.broker.messages[0]
        allure.attach(payload, "Published event", allure.attachment_type.JSON)
        assert json.loads(payload) == {
            "version": 1, "type": "payout.accepted", "event_id": event_id,
            "payout_id": created["id"], "amount_minor": 3500,
            "currency": "RUB", "wallet_id": "demo-wallet",
        }
        assert lab.broker.deliver_one(lab.store.settle)
        assert not lab.broker.deliver_one(lab.store.settle)
        assert not publish_one(lab.store, lab.broker)
        settled = {**created, "status": "settled"}
        read = lab.http.get(payout_url)
        assert read.status_code == 200
        assert read.json() == settled
        state = lab.state()
        assert state["wallet"] == {"available": 6500, "reserved": 0, "paid": 3500}
        assert state["processed"] == [event_id]
        assert state["outbox"][0]["published"] == 1
    with allure.step("Replay the successful request while the gRPC service is unavailable"):
        lab.policy.mode = "unavailable"
        replay = lab.submit(amount_minor=3500)
        assert replay.status_code == 200
        assert replay.json() == settled
        assert lab.state() == state


@pytest.mark.e2e
def test_changed_payload_cannot_reuse_key(lab):
    assert lab.submit().status_code == 201
    original = lab.state()
    response = lab.submit(amount_minor=3501)
    assert response.status_code == 409
    assert response.json() == {"error": "idempotency_conflict"}
    assert lab.state() == original
