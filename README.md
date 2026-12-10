# Teton Notifications Service

Robust mobile notification service for the Teton AI engineering challenge.

## Quickstart

```bash
cp .env.example .env
make up                                     # Starts Postgres (5433) + Redis (6379)
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
make test                                   # Run unit tests
make run                                    # Starts service on :9090
```

Run against Teton's `mock_gateway` (listening on `:9000`):

```bash
make smoke SERVICE_URL=http://localhost:9090
```

## Observability

- **Trace any `event_id` in <1s:** `curl http://localhost:9090/events/<event_id>`
- **Queue depths & delivery counts:** `curl http://localhost:9090/metrics`
- **Structured JSON logs:** Every log line includes `event_id`, `user_id`, and `timestamp`.

## Structure

- `app/main.py` — FastAPI entrypoint, lifespan startup recovery, and dispatcher
- `app/api/routes.py` — `/notify`, `/devices`, `/events/{event_id}`, `/metrics`, `/callbacks/delivery`
- `app/worker/dispatcher.py` — Priority `BLPOP` dispatcher + per-user ordered drain + retries
- `app/worker/gateway_client.py` — Async `httpx` client for `mock_gateway` (`410`, `429`, `5xx`, timeouts)
- `app/worker/recovery.py` — Startup sweep for `kill -9` crash recovery
- `app/models.py` / `app/schemas.py` — SQLAlchemy models and Pydantic schemas
- `tests/test_notify.py` — Unit tests
