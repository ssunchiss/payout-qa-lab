from typing import Annotated, Literal

import grpc
from fastapi import FastAPI, Header, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from payout_lab import policy_pb2
from payout_lab.store import Rejection


class CreatePayout(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    wallet_id: str = Field(pattern=r"^[a-z0-9-]{1,48}$")
    amount_minor: int = Field(gt=0, le=1_000_000)
    currency: Literal["RUB"]


class Payout(BaseModel):
    id: str
    wallet_id: str
    amount_minor: int
    currency: Literal["RUB"]
    status: Literal["accepted", "settled"]


class Error(BaseModel):
    error: str


def create_app(store, policy, deadline=0.5):
    app = FastAPI(title="Payout QA Lab", version="1.0.0")

    @app.exception_handler(Rejection)
    async def reject(_request: Request, error: Rejection):
        return JSONResponse(status_code=error.status, content={"error": error.code})

    @app.post(
        "/payouts", response_model=Payout, status_code=201,
        responses={200: {"model": Payout}, **{
            status: {"model": Error} for status in (403, 404, 409, 502, 503, 504)
        }},
    )
    def submit(
        body: CreatePayout,
        response: Response,
        key: Annotated[str, Header(alias="Idempotency-Key", pattern=r"^[A-Za-z0-9_-]{1,128}$")],
    ):
        fingerprint = (body.wallet_id, body.amount_minor, body.currency)
        replay = store.replay(key, fingerprint)
        if replay is not None:
            response.status_code = 200
            return replay
        try:
            decision = policy.Check(policy_pb2.CheckRequest(**body.model_dump()), timeout=deadline)
        except grpc.RpcError as error:
            status, code = {
                grpc.StatusCode.DEADLINE_EXCEEDED: (504, "policy_timeout"),
                grpc.StatusCode.UNAVAILABLE: (503, "policy_unavailable"),
            }.get(error.code(), (502, "policy_error"))
            raise Rejection(status, code) from error
        if decision.verdict == policy_pb2.DECLINE:
            raise Rejection(403, "policy_declined")
        if decision.verdict != policy_pb2.APPROVE:
            raise Rejection(502, "invalid_policy_decision")
        created, payout = store.accept(key, fingerprint)
        if not created:
            response.status_code = 200
        return payout

    @app.get("/payouts/{payout_id}", response_model=Payout, responses={404: {"model": Error}})
    def get_payout(payout_id: str):
        return store.get(payout_id)

    return app
