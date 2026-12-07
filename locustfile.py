from time import monotonic
from urllib.parse import urlsplit
from uuid import uuid4

import gevent
from locust import HttpUser, between, events, task
from locust.exception import StopUser

SETTLEMENT_TIMEOUT = 2


class PayoutUser(HttpUser):
    host = "http://127.0.0.1:8000"
    wait_time = between(0.05, 0.15)

    def on_start(self):
        target = urlsplit(self.host)
        if target.scheme != "http" or target.hostname != "127.0.0.1":
            self.environment.process_exit_code = 2
            raise StopUser("Use the local payout lab at http://127.0.0.1:<port>")
        self.client.trust_env = False

    @task
    def payout_lifecycle(self):
        payload = {"wallet_id": "load-wallet", "amount_minor": 1, "currency": "RUB"}
        headers = {"Idempotency-Key": uuid4().hex}
        with self.client.post(
            "/payouts", name="POST payout", json=payload, headers=headers,
            catch_response=True, timeout=3, allow_redirects=False,
        ) as created:
            if created.status_code != 201:
                created.failure(f"expected 201, got {created.status_code}")
                return
            payout_id = created.json()["id"]

        with self.client.post(
            "/payouts", name="POST payout replay", json=payload, headers=headers,
            catch_response=True, timeout=3, allow_redirects=False,
        ) as replayed:
            if replayed.status_code != 200 or replayed.json()["id"] != payout_id:
                replayed.failure("replay did not return the same payout")
                return

        cutoff = monotonic() + SETTLEMENT_TIMEOUT
        while True:
            with self.client.get(
                f"/payouts/{payout_id}", name="GET payout status", catch_response=True,
                timeout=3, allow_redirects=False,
            ) as response:
                if response.status_code != 200:
                    response.failure(f"expected 200, got {response.status_code}")
                    return
                payout = response.json()
                if payout["id"] != payout_id or payout["amount_minor"] != payload["amount_minor"]:
                    response.failure("unexpected payout details")
                    return
                if payout["status"] == "settled":
                    return
                if payout["status"] != "accepted" or monotonic() >= cutoff:
                    response.failure("settlement did not complete within 2 seconds")
                    return
            gevent.sleep(0.02)


@events.quitting.add_listener
def fail_empty_run(environment, **_kwargs):
    if environment.stats.total.num_requests == 0:
        environment.process_exit_code = environment.process_exit_code or 1
