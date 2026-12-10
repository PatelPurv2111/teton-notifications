# Teton Notifications Service

Python-based robust mobile notification service for the Teton AI engineering challenge.

## Structure
- `app/main.py` — FastAPI application entrypoint
- `app/api/routes.py` — `/notify`, `/devices`, and observability endpoints
- `app/worker/dispatcher.py` — Priority queue worker with retries, per-user ordering, and crash recovery
- `app/worker/gateway_client.py` — Async client for `mock_gateway`
- `app/models.py` / `app/schemas.py` — Database models and Pydantic schemas
- `tests/` — Unit and integration tests
