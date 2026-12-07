import grpc
import pytest

from payout_lab import policy_pb2

pytestmark = pytest.mark.contract


@pytest.mark.parametrize(
    ("changes", "code", "error"),
    [
        ({"amount_minor": 0}, 422, None),
        ({"amount_minor": "100"}, 422, None),
        ({"amount_minor": True}, 422, None),
        ({"amount_minor": 1000001}, 422, None),
        ({"wallet_id": "../foreign"}, 422, None),
        ({"currency": "USD"}, 422, None),
        ({"unexpected": "field"}, 422, None),
        ({"key": None}, 422, None),
        ({"key": "spaces here"}, 422, None),
        ({"wallet_id": "missing"}, 404, "wallet_not_found"),
        ({"amount_minor": 8001}, 403, "policy_declined"),
    ],
    ids=[
        "zero", "string-amount", "boolean-amount", "above-api-maximum",
        "invalid-wallet-format", "wrong-currency", "extra-field", "missing-key",
        "invalid-key", "unknown-wallet", "above-policy-limit",
    ],
)
def test_rest_rejection_has_no_side_effects(lab, changes, code, error):
    response = lab.submit(**changes)
    assert response.status_code == code
    if error is not None:
        assert response.json() == {"error": error}
    assert lab.state() == {
        "wallet": {"available": 10000, "reserved": 0, "paid": 0},
        "payouts": [], "outbox": [], "processed": [],
    }


def test_unknown_payout(lab):
    response = lab.http.get("/payouts/absent")
    assert response.status_code == 404
    assert response.json() == {"error": "payout_not_found"}


def test_openapi_declares_replay_and_idempotency_key(lab):
    response = lab.http.get("/openapi.json")
    assert response.status_code == 200
    spec = response.json()
    submit = spec["paths"]["/payouts"]["post"]
    assert submit["parameters"][0]["name"] == "Idempotency-Key"
    assert submit["parameters"][0]["in"] == "header"
    assert submit["parameters"][0]["required"]
    assert {"200", "201", "403", "404", "409", "422", "502", "503", "504"} == set(
        submit["responses"]
    )
    for status in ("200", "201"):
        schema = submit["responses"][status]["content"]["application/json"]["schema"]
        assert schema == {"$ref": "#/components/schemas/Payout"}


@pytest.mark.parametrize(
    ("amount", "verdict"),
    [(1, policy_pb2.APPROVE), (8000, policy_pb2.APPROVE), (8001, policy_pb2.DECLINE)],
)
def test_grpc_policy_boundary(lab, amount, verdict):
    response = lab.grpc.Check(
        policy_pb2.CheckRequest(wallet_id="demo-wallet", amount_minor=amount, currency="RUB"),
        timeout=2,
    )
    assert response.verdict == verdict


@pytest.mark.parametrize(
    "request_fields",
    [{"amount_minor": 0}, {"currency": "USD"}, {"wallet_id": ""}],
)
def test_grpc_rejects_bad_input(lab, request_fields):
    fields = {"wallet_id": "demo-wallet", "amount_minor": 1, "currency": "RUB"}
    with pytest.raises(grpc.RpcError) as error:
        lab.grpc.Check(policy_pb2.CheckRequest(**{**fields, **request_fields}), timeout=2)
    assert error.value.code() == grpc.StatusCode.INVALID_ARGUMENT
