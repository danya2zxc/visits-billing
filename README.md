# Visits and Billing

A FastAPI modular monolith that completes a caregiver visit and creates one billing record asynchronously. Visits and Billing own separate PostgreSQL schemas and exchange a versioned event through RabbitMQ. The API accepts completion while RabbitMQ is offline.

## Run locally

Use Docker with the Compose plugin. Run these commands from the repository root.

```sh
docker compose up --build --wait
visit_id=$(docker compose exec -T api python -m app.visits.seed)
curl --fail-with-body -X POST "http://localhost:${API_PORT:-8000}/api/visits/$visit_id/complete"
```

The seed creates a new synthetic 90-minute visit at an hourly rate of `40.00` and prints its UUID. The endpoint returns `{"id":"<visit UUID>","status":"completed"}`. The worker creates a `created` billing record for `60.00`. Check its state with this read-only query. If it is still processing, rerun the query after a moment.

```sh
docker compose exec -T postgres psql -U visits -d visits -c \
  "SELECT visit_id, amount, status FROM billing.billing_record WHERE visit_id = '$visit_id';"
```

OpenAPI is available at [localhost:8000/docs](http://localhost:8000/docs). Set `API_PORT`, `POSTGRES_PORT` or `RABBITMQ_PORT` when a default host port is occupied. The stack uses local development credentials and binds its exposed ports to loopback.

## Complete operation

`POST /api/visits/{id}/complete` takes a visit UUID and no request body.

| Current state | Response | Effect |
| --- | --- | --- |
| `in_progress` | `200` | Commit `completed` and one `VisitCompleted` event. |
| `completed` | `200` | Return the committed state. The original event drives billing. |
| `scheduled`, `canceled`, `missed` | `409` | Reject the transition. |
| Unknown UUID | `404` | Report a missing visit. |
| Malformed UUID | `422` | Reject the path parameter. |

The assignment leaves the set of allowed completion transitions open. This implementation permits `in_progress → completed`. A `200` confirms the Visits transaction. The billing record becomes visible after the consumer commits.

## Delivery and module boundaries

```text
POST complete
    │  PostgreSQL commit
    ├─ visits.visit → completed
    └─ visits.outbox → VisitCompleted v1
                           │
                           ▼
                       Visits relay → RabbitMQ → Billing consumer
                                                        │
                                               billing record commit → ACK
```

- **Visits** locks the visit row with `SELECT FOR UPDATE`. Status validation, the state change, and the outbox insert use one transaction. Concurrent requests serialize on that row and create one event.
- **Relay** locks one due outbox row with `FOR UPDATE SKIP LOCKED`. It marks the row published after a positive publisher confirmation for a routed persistent message. A return, timeout, or negative confirmation keeps the row eligible for retry. The worker reconnects automatically. The publish attempt has a deadline, and the delay between attempts is bounded with unlimited retries.
- **Billing** accepts `VisitCompleted` v1 and writes through `UNIQUE(visit_id)` and `ON CONFLICT DO NOTHING`. It acknowledges a successful insert or duplicate after the database commits. On a persistence error, Billing waits briefly and sends a persistent copy to the back of its own queue so other visits can progress. Billing acknowledges the original only after RabbitMQ confirms the copy. If the copy cannot be confirmed, Billing requeues the original. A replay preserves an existing `reversed` record. Invalid event bodies are rejected and logged without their contents.

The API and worker share an image and run as separate processes. API startup depends on PostgreSQL and a completed Alembic migration. Each business module accesses its own tables. Billing treats the UUID in the event as a reference and uses a snapshot of the hourly rate and duration. Visit descriptions stay in Visits.

Delivery is at least once. A crash after a broker confirm and before the next commit or ACK can leave two copies of the same event. The PostgreSQL uniqueness constraint keeps one billing record per visit. All copies carry the same event ID, and each AMQP publish has its own message ID so RabbitMQ returns can be associated with the right attempt.

The billing amount uses the elapsed UTC interval between the visit's timestamps and the captured hourly rate. The calculation uses `Decimal`, one currency and `ROUND_HALF_UP` to two decimal places. Automatic recovery assumes the PostgreSQL and RabbitMQ data volumes survive their respective outages.

This deployment expects the `visits.completed.v1` routing key to have one destination, the Billing queue. If the binding is removed externally, restore it to resume publication. The worker bounds PostgreSQL connection and command time. The initial AMQP handshake and channel setup share a five-second deadline. If channel setup stalls, the worker closes the partially opened connection before retrying or exiting on shutdown.

## Tests

Python 3.12 and [uv](https://docs.astral.sh/uv/) are sufficient for the pure contract and amount tests.

```sh
uv sync --locked
uv run --locked pytest -q tests/test_contract_and_amount.py
```

For the complete suite, start a fresh named Compose project using the normal port defaults. If the earlier quick-start stack is running, stop it first with `docker compose down`. The tests write synthetic records. The outage test stops and starts only the RabbitMQ service in the specified project.

```sh
docker compose -p visits-billing-test up --build --wait
TEST_DATABASE_URL=postgresql+asyncpg://visits:visits@127.0.0.1:5432/visits \
TEST_API_URL=http://127.0.0.1:8000 \
TEST_RABBITMQ_URL=amqp://visits:visits@127.0.0.1:5672/ \
TEST_COMPOSE_PROJECT=visits-billing-test TEST_BROKER_OUTAGE=1 \
  uv run --locked pytest -q
```

| Requirement | Implementation | Tests |
| --- | --- | --- |
| Atomic visit state and outbox event | `app/visits/service.py` | Invalid and repeated commands, concurrent completion and rollback in `tests/test_postgres.py`. |
| Automatic recovery after a broker outage or unroutable publish | `app/visits/relay.py`, `app/worker.py` | `tests/test_rabbitmq.py` stops only RabbitMQ and separately tests removing and restoring the routing binding. |
| One bill under redelivery | `app/billing/service.py`, `app/billing/subscriber.py` | Concurrent inserts, replay, an outbox write failure after broker acceptance, and `reversed` preservation. |
| Failed billing does not block another visit | `app/billing/subscriber.py` | The integration test rejects one insert in PostgreSQL and checks that another visit is billed before the constraint is removed. |
| Stable event data and amount | `app/contracts.py`, `app/billing/service.py` | Event fields, elapsed time and cent rounding in `tests/test_contract_and_amount.py` and `tests/test_postgres.py`. |

Static checks: `uv run --locked ruff check .` and `uv run --locked ruff format --check .`.

The latest clean Docker Compose run on Linux arm64 passed all 31 tests with PostgreSQL 18.6 and RabbitMQ 4.2.9. The outage test verifies that the same API and worker containers stay up and that recovery produces one billing record for the original event. A separate regression test sends SIGTERM while a test broker withholds `Channel.OpenOk` and checks that the worker exits normally.
