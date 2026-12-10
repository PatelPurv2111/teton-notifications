# Submission, Robust Mobile Notifications

**Your name:** Purv Patel
**Email:** patelpurv2111@gmail.com
**Link to your fork or solution:** https://github.com/PatelPurv2111/teton-notifications

---

## Stack

**Python 3.12 + FastAPI + PostgreSQL + Redis.**
FastAPI handles async HTTP ingestion under bursts; PostgreSQL provides durable storage, atomic `event_id` deduplication, and monotonic event ordering (`events.id`); and Redis provides priority-ordered queues (`BLPOP` on `high` before `normal`) plus per-recipient locks.

## The hardest tradeoffs

1. **Per-user ordering vs. worker starvation under bursts:** Holding a per-user lock while waiting on other events caused worker slots to block during 300 RPS bursts. Switching to a single `BLPOP` dispatcher + bounded `asyncio.Semaphore(100)` with a per-user drain loop kept strict per-user `id` order without starving other users.
2. **DB durability before `202` vs. `/notify` latency:** Persisting `NotificationEvent` and `Delivery` rows before returning `202` adds a DB round-trip, but guarantees zero lost events on `kill -9`. Removing the redundant pre-insert `SELECT` (relying on `IntegrityError` for dedup) brought 300 RPS `/notify` latency down to `p50=3ms`.
3. **In-process async worker pool vs. external Celery workers:** Running the worker inside FastAPI's lifespan keeps local setup minimal and startup crash recovery deterministic, at the cost of scaling vertically per container.

## How to run it locally

```bash
cp .env.example .env
make up          # Starts Postgres on host port 5433 + Redis on 6379
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
make run
# In Teton's repo (with mock_gateway running on :9000):
make smoke SERVICE_URL=http://localhost:9090
```

## Reported metrics

- Delivery rate on the harness: **97.06%** (`smoke`: 198 delivered, 2 expired `410`, 0 failed), **96.15%** (`baseline`), **93.43%** (`burst`)
- Duplicate rate: **0.00%** across all scenarios
- Ordering violations: **0** (strict per-user `NotificationEvent.id` drain under Redis lock)
- Latency p50 / p95 / p99:
  - `/notify` (300 RPS burst): **3ms / 7ms / 41ms**
  - Gateway delivery (`smoke`, `baseline`, `burst`): **200.0ms / 200.0ms / 200.0ms**
- Behavior under hard kill + restart: On startup, `recover_pending_events()` clears stale `notifications:lock:user:*` keys and re-enqueues all `pending`/`in_flight` events in original `id` order.

## With another week

I would move delayed `429`/`5xx` retries into a Redis `ZSET` scheduler so long `Retry-After` backoffs never hold an async task, add an end-to-end `kill -9` integration test in `tests/`, and expose Prometheus-format `/metrics`.
