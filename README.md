# Payout QA Lab

A local payout service and integration test suite built with Python, FastAPI, gRPC, and SQLite. The suite checks that a payout affects the wallet exactly once when requests race, a dependency times out, or an event is delivered again.

The REST API and gRPC policy service run on local sockets. Each test gets an isolated SQLite database. An in-memory broker lets the suite reproduce specific delivery failures with synthetic data.

## Quick start

Requires Python 3.13. From the repository root on macOS or Linux:

```bash
python3.13 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements.txt
.venv/bin/python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. payout_lab/policy.proto
.venv/bin/python -m pytest -q
```

On Windows, create the environment with `py -3.13 -m venv .venv` and use `.venv\Scripts\python.exe` in the remaining commands. Installation requires access to PyPI. The tests run locally without Docker, service accounts, or API keys.

## Payout lifecycle

```mermaid
sequenceDiagram
    participant Client as HTTP client
    participant API as FastAPI
    participant Policy as gRPC policy service
    participant DB as SQLite
    participant Worker as Outbox publisher
    participant Broker as In-memory broker
    participant Consumer as Settlement handler

    Client->>API: POST /payouts with Idempotency-Key
    API->>Policy: Check wallet, amount and currency
    Policy-->>API: APPROVE
    API->>DB: Reserve funds and insert payout and event in one transaction
    API-->>Client: 201 with status accepted
    Worker->>DB: Read pending outbox event
    Worker->>Broker: Publish payout.accepted v1
    Worker->>DB: Mark event as published
    Broker->>Consumer: Deliver event
    Consumer->>DB: Record event ID and settle payout in one transaction
    Client->>API: GET payout by ID
    API-->>Client: 200 with status settled
```

A successful submission moves the amount from `available` to `reserved`. Settlement moves it from `reserved` to `paid`. The client can repeat a successful request with the same idempotency key and payload to retrieve the same payout ID. The consumer tracks processed event IDs separately so that redelivery leaves the wallet unchanged.

## Test coverage

The suite contains 33 pytest cases across REST and gRPC contracts, payout lifecycle, and failure recovery.

| Scenario | What the test asserts |
| --- | --- |
| [Payout lifecycle](tests/test_lifecycle.py) | The REST response, published event, payout status, and SQL balances agree from reservation through settlement. An accepted request remains replayable when the policy service is unavailable. |
| [REST and gRPC contracts](tests/test_contract.py) | The API rejects invalid requests without writing payout state. Direct gRPC checks cover input validation and the policy limit. The OpenAPI document declares the idempotency header and response codes. |
| [Concurrent requests](tests/test_resilience.py) | Two requests for 7,000 minor units against a 10,000-unit wallet reserve funds once. A shared key returns the same ID. Distinct keys result in one acceptance and one insufficient-funds response. |
| [Transactional rollback](tests/test_resilience.py) | An injected outbox insert failure rolls back the reservation and payout. The same request succeeds once the failure is removed. |
| [Lost delivery acknowledgment](tests/test_resilience.py) | A publisher retry reuses the event ID. A consumer retry after settlement leaves balances and the processed-event record unchanged. |
| [Dependency and event failures](tests/test_resilience.py) | A gRPC deadline maps to HTTP 504 and a policy outage to HTTP 503. Invalid event payloads cannot settle a payout. |

Run the fault and concurrency cases with `.venv/bin/python -m pytest -v -m resilience`.

## Run the service and load smoke

Start the local API and event worker:

```bash
.venv/bin/python -m payout_lab --port 8000
```

The OpenAPI UI is at `http://127.0.0.1:8000/docs`. Submit a payout with:

```bash
curl -i http://127.0.0.1:8000/payouts \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-001' \
  --data '{"wallet_id":"demo-wallet","amount_minor":3500,"currency":"RUB"}'
```

Amounts are integers in minor units. Use the returned `id` in `GET /payouts/{id}` to read the current status.

Run the Locust scenario in another terminal while the service is running:

```bash
.venv/bin/python -m locust -f locustfile.py --headless -u 4 -r 4 -t 8s --stop-timeout 4 --csv load-report
```

Each iteration creates a payout, repeats the request with the same key, and waits for settlement. The run fails on request errors, unexpected results, a settlement timeout, or zero samples. The CSV output records creation, replay, and status checks separately. This short run checks behavior under concurrent requests on a local machine.

## Reports and CI

```bash
.venv/bin/python -m pytest --junitxml=junit.xml --alluredir=allure-results --clean-alluredir
allure serve allure-results
```

The report includes SQL snapshots and a sample event. Viewing it requires the Allure CLI. The included [GitLab CI configuration](.gitlab-ci.yml) generates the Protobuf code, runs pytest, and collects JUnit and Allure results.

## Scope

The broker models acknowledgment and redelivery in memory. Its queue is process-local, while SQLite persists payout and outbox state for the lifetime of the database file. Kafka persistence, partitioning, and consumer groups are outside this lab's coverage. The demo binds to loopback and uses a temporary database.
