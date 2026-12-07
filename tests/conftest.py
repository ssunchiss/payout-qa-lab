import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from socket import socket
from threading import Barrier, Event, Thread
from time import monotonic

import allure
import grpc
import httpx
import pytest
import uvicorn

from payout_lab import policy_pb2, policy_pb2_grpc
from payout_lab.api import create_app
from payout_lab.events import MemoryBroker
from payout_lab.policy import DemoPolicy, policy_channel
from payout_lab.store import Store


class ControlledPolicy(DemoPolicy):
    mode = "normal"
    barrier = None

    def Check(self, request, context):
        if self.barrier is not None:
            self.barrier.wait(timeout=3)
        if self.mode == "unavailable":
            context.abort(grpc.StatusCode.UNAVAILABLE, "fault injection")
        if self.mode == "unspecified":
            return policy_pb2.CheckResponse()
        if self.mode == "stall":
            cancelled = Event()
            if context.add_callback(cancelled.set):
                cancelled.wait(timeout=3)
        return super().Check(request, context)


@contextmanager
def http_server(app):
    with socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="error"))
        worker = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        worker.start()
        try:
            cutoff = monotonic() + 5
            tick = Event()
            while not server.started and worker.is_alive() and monotonic() < cutoff:
                tick.wait(0.01)
            assert server.started, "local HTTP server did not start"
            yield f"http://127.0.0.1:{port}"
        finally:
            server.should_exit = True
            worker.join(timeout=5)
            assert not worker.is_alive(), "local HTTP server did not shut down"


@dataclass
class Lab:
    store: Store
    broker: MemoryBroker
    policy: ControlledPolicy
    grpc: policy_pb2_grpc.PolicyStub
    http: httpx.Client

    def submit(self, key="payout-1", amount_minor=3500, **changes):
        request = {"wallet_id": "demo-wallet", "amount_minor": amount_minor, "currency": "RUB"}
        headers = {} if key is None else {"Idempotency-Key": key}
        return self.http.post("/payouts", json={**request, **changes}, headers=headers)

    def state(self):
        with self.store.connection() as db:
            wallet = db.execute(
                "SELECT available, reserved, paid FROM wallets WHERE id = 'demo-wallet'"
            ).fetchone()
            results = {
                "wallet": dict(wallet),
                "payouts": [dict(row) for row in db.execute(
                    "SELECT id, status FROM payouts ORDER BY id"
                )],
                "outbox": [dict(row) for row in db.execute(
                    "SELECT event_id, payout_id, published FROM outbox ORDER BY event_id"
                )],
                "processed": [row[0] for row in db.execute(
                    "SELECT event_id FROM processed_events ORDER BY event_id"
                )],
            }
        allure.attach(json.dumps(results, indent=2), "SQL snapshot", allure.attachment_type.JSON)
        return results

    def collide(self, keys, amount_minor):
        self.policy.barrier = Barrier(len(keys))
        try:
            with ThreadPoolExecutor(max_workers=len(keys)) as pool:
                return list(pool.map(lambda key: self.submit(key, amount_minor), keys))
        finally:
            self.policy.barrier = None


@pytest.fixture
def lab(tmp_path, request):
    store = Store(tmp_path / "payouts.sqlite")
    policy = ControlledPolicy()
    deadline = getattr(request, "param", 2)
    with policy_channel(policy) as channel:
        stub = policy_pb2_grpc.PolicyStub(channel)
        with http_server(create_app(store, stub, deadline=deadline)) as base_url:
            with httpx.Client(base_url=base_url, timeout=5, trust_env=False) as http:
                yield Lab(store, MemoryBroker(), policy, stub, http)
