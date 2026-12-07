import json
import sqlite3

import allure
import pytest
from pydantic import ValidationError

from payout_lab.events import publish_one
from payout_lab.store import Store

pytestmark = [pytest.mark.resilience, allure.feature("Failure and recovery")]


@pytest.mark.parametrize("lab", [0.2], indirect=True)
def test_real_grpc_deadline_rolls_back_request_then_retry_works(lab):
    original = lab.state()
    lab.policy.mode = "stall"
    response = lab.submit()
    assert response.status_code == 504
    assert response.json() == {"error": "policy_timeout"}
    assert lab.state() == original
    lab.policy.mode = "normal"
    retry = lab.submit()
    assert retry.status_code == 201
    assert lab.state()["wallet"]["reserved"] == 3500


@pytest.mark.parametrize(
    ("mode", "status", "code"),
    [("unavailable", 503, "policy_unavailable"), ("unspecified", 502, "invalid_policy_decision")],
)
def test_policy_failure_does_not_reserve_or_enqueue(lab, mode, status, code):
    original = lab.state()
    lab.policy.mode = mode
    response = lab.submit()
    assert response.status_code == status
    assert response.json() == {"error": code}
    assert lab.state() == original


@pytest.mark.parametrize("keys", [("same", "same"), ("first", "second")], ids=["retry", "overspend"])
def test_concurrent_requests_reserve_only_once(lab, keys):
    responses = sorted(lab.collide(keys, amount_minor=7000), key=lambda response: response.status_code)
    if keys[0] == keys[1]:
        assert [response.status_code for response in responses] == [200, 201]
        assert responses[0].json() == responses[1].json()
    else:
        assert [response.status_code for response in responses] == [201, 409]
        assert responses[1].json() == {"error": "insufficient_funds"}
    state = lab.state()
    assert state["wallet"] == {"available": 3000, "reserved": 7000, "paid": 0}
    assert len(state["payouts"]) == len(state["outbox"]) == 1


def test_outbox_insert_failure_rolls_back_balance_and_payout(lab):
    original = lab.state()
    with lab.store.connection(write=True) as db:
        db.execute("""
            CREATE TRIGGER forced_outbox_failure BEFORE INSERT ON outbox
            BEGIN SELECT RAISE(ABORT, 'outbox write failed'); END
        """)
    with pytest.raises(sqlite3.IntegrityError, match="outbox write failed"):
        lab.store.accept("rollback-case", ("demo-wallet", 3500, "RUB"))
    assert lab.state() == original
    with lab.store.connection(write=True) as db:
        db.execute("DROP TRIGGER forced_outbox_failure")
    assert lab.submit(key="rollback-case").status_code == 201
    assert lab.state()["wallet"]["reserved"] == 3500


def test_unconfirmed_publish_redispatches_same_event_after_restart(lab, monkeypatch):
    assert lab.submit().status_code == 201
    publish = lab.broker.publish

    def accept_then_lose_ack(payload):
        publish(payload)
        raise ConnectionError("broker accepted message, but confirmation was lost")

    with monkeypatch.context() as fault:
        fault.setattr(lab.broker, "publish", accept_then_lose_ack)
        with pytest.raises(ConnectionError, match="confirmation was lost"):
            publish_one(lab.store, lab.broker)

    assert lab.state()["outbox"][0]["published"] == 0
    restarted = Store(lab.store.path)
    assert publish_one(restarted, lab.broker)
    assert len(lab.broker.messages) == 2
    assert lab.broker.messages[0] == lab.broker.messages[1]
    assert lab.broker.deliver_one(restarted.settle)
    settled = lab.state()
    assert lab.broker.deliver_one(restarted.settle)
    assert lab.state() == settled
    assert settled["wallet"]["paid"] == 3500
    assert len(settled["processed"]) == 1


def test_consumer_failure_after_commit_keeps_message_for_redelivery(lab):
    assert lab.submit().status_code == 201
    assert publish_one(lab.store, lab.broker)

    def lose_consumer_ack(payload):
        assert lab.store.settle(payload)
        raise ConnectionError("consumer confirmation was lost")

    with pytest.raises(ConnectionError, match="consumer confirmation was lost"):
        lab.broker.deliver_one(lose_consumer_ack)
    settled = lab.state()
    assert len(lab.broker.messages) == 1
    assert lab.broker.deliver_one(lab.store.settle)
    assert not lab.broker.messages
    assert lab.state() == settled
    assert settled["wallet"]["paid"] == 3500
    assert len(settled["processed"]) == 1


def test_tampered_event_is_rejected_without_settlement(lab):
    assert lab.submit().status_code == 201
    assert publish_one(lab.store, lab.broker)
    original = lab.state()
    payload = json.loads(lab.broker.messages[0])
    payload["amount_minor"] += 1
    with pytest.raises(ValueError, match="event does not match the outbox"):
        lab.store.settle(json.dumps(payload))
    assert lab.state() == original


@pytest.mark.parametrize("corruption", ["missing_version", "unknown_version", "extra_field"])
def test_invalid_event_contract_preserves_funds(lab, corruption):
    assert lab.submit().status_code == 201
    assert publish_one(lab.store, lab.broker)
    original = lab.state()
    payload = json.loads(lab.broker.messages[0])
    if corruption == "missing_version":
        del payload["version"]
    elif corruption == "unknown_version":
        payload["version"] = 2
    else:
        payload["extra"] = "unexpected"
    with pytest.raises(ValidationError):
        lab.store.settle(json.dumps(payload))
    assert lab.state() == original
