import asyncio
import random
import uuid
from datetime import datetime, timedelta, timezone

from redis.asyncio import Redis
from sqlalchemy import select, update

from app.api.routes import HIGH_PRIORITY_QUEUE, NORMAL_PRIORITY_QUEUE
from app.config import settings
from app.db import async_session_factory
from app.models import Delivery, Device, NotificationEvent
from app.observability import get_logger
from app.worker.gateway_client import GatewayClient

log = get_logger("worker")


async def _deliver_to_device(
    gateway: GatewayClient,
    event: NotificationEvent,
    delivery: Delivery,
    platform: str,
) -> None:
    """Deliver a single event to a single device with retries and 410 handling."""
    for attempt in range(delivery.attempts + 1, settings.max_retries + 1):
        result = await gateway.send_push(
            event_id=event.event_id,
            token=delivery.device_token,
            title=event.title,
            body=event.body,
            priority=event.priority,
            platform=platform,
        )

        async with async_session_factory() as session:
            if result.ok:
                await session.execute(
                    update(Delivery)
                    .where(Delivery.id == delivery.id)
                    .values(
                        status="delivered",
                        attempts=attempt,
                        last_error=None,
                        delivered_at=datetime.now(timezone.utc),
                    )
                )
                await session.commit()
                log.info(
                    "delivery_succeeded",
                    event_id=event.event_id,
                    token=delivery.device_token,
                    attempt=attempt,
                )
                return

            if result.expired:
                await session.execute(
                    update(Delivery)
                    .where(Delivery.id == delivery.id)
                    .values(status="expired", attempts=attempt, last_error=result.error)
                )
                await session.execute(
                    update(Device)
                    .where(Device.token == delivery.device_token)
                    .values(is_active=False)
                )
                await session.commit()
                log.warning(
                    "device_token_expired",
                    event_id=event.event_id,
                    token=delivery.device_token,
                )
                return

            await session.execute(
                update(Delivery)
                .where(Delivery.id == delivery.id)
                .values(status="in_flight", attempts=attempt, last_error=result.error)
            )
            await session.commit()

        if not result.retryable or attempt >= settings.max_retries:
            break

        delay = result.retry_after or min(
            settings.base_backoff_seconds * (2 ** (attempt - 1)) + random.uniform(0.0, 0.2),
            2.0,
        )
        log.warning(
            "delivery_retrying",
            event_id=event.event_id,
            token=delivery.device_token,
            attempt=attempt,
            delay_seconds=delay,
            error=result.error,
        )
        await asyncio.sleep(delay)

    async with async_session_factory() as session:
        await session.execute(
            update(Delivery)
            .where(Delivery.id == delivery.id)
            .values(status="failed")
        )
        await session.commit()
    log.error("delivery_failed", event_id=event.event_id, token=delivery.device_token)


_RELEASE_LOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""

_RENEW_LOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("expire", KEYS[1], ARGV[2])
else
    return 0
end
"""


async def _drain_user_events(
    redis: Redis,
    gateway: GatewayClient,
    user_id: str,
    lock_key: str,
    lock_token: str,
) -> None:
    """Deliver all pending/in-flight events for a single user in strict ID order."""
    dirty_key = f"notifications:dirty:user:{user_id}"
    while True:
        # Renew lock lease so long drains never lose mutual exclusion
        await redis.eval(_RENEW_LOCK_LUA, 1, lock_key, lock_token, 30)

        async with async_session_factory() as session:
            ev_stmt = (
                select(NotificationEvent)
                .join(Delivery, Delivery.event_id == NotificationEvent.event_id)
                .where(
                    NotificationEvent.recipient_user_id == user_id,
                    Delivery.status.in_(["pending", "in_flight"]),
                )
                .order_by(NotificationEvent.id.asc())
                .limit(1)
            )
            event = (await session.execute(ev_stmt)).scalar_one_or_none()
            if not event:
                if await redis.getdel(dirty_key):
                    continue
                return

            del_res = await session.execute(
                select(Delivery, Device.platform)
                .join(Device, Device.token == Delivery.device_token)
                .where(
                    Delivery.event_id == event.event_id,
                    Delivery.status.in_(["pending", "in_flight"]),
                )
            )
            delivery_rows = del_res.all()

        if delivery_rows:
            await asyncio.gather(
                *[_deliver_to_device(gateway, event, d, platform) for d, platform in delivery_rows]
            )


async def process_event(redis: Redis, gateway: GatewayClient, event_id: str) -> None:
    """Acquire per-user lock and drain all pending events for that user in order."""
    async with async_session_factory() as session:
        ev_res = await session.execute(
            select(NotificationEvent.recipient_user_id).where(
                NotificationEvent.event_id == event_id
            )
        )
        user_id = ev_res.scalar_one_or_none()
        if not user_id:
            return

    lock_key = f"notifications:lock:user:{user_id}"
    lock_token = str(uuid.uuid4())
    if not await redis.set(lock_key, lock_token, nx=True, ex=30):
        # Signal the active lock-holder to re-check before releasing
        await redis.set(f"notifications:dirty:user:{user_id}", "1", ex=60)
        return

    try:
        await _drain_user_events(redis, gateway, user_id, lock_key, lock_token)
    finally:
        await redis.eval(_RELEASE_LOCK_LUA, 1, lock_key, lock_token)

    # Double-check after releasing lock in case a new event committed right before release
    async with async_session_factory() as session:
        leftover = (
            await session.execute(
                select(NotificationEvent.event_id, NotificationEvent.priority)
                .join(Delivery, Delivery.event_id == NotificationEvent.event_id)
                .where(
                    NotificationEvent.recipient_user_id == user_id,
                    Delivery.status.in_(["pending", "in_flight"]),
                )
                .order_by(NotificationEvent.id.asc())
                .limit(1)
            )
        ).first()
    if leftover:
        ev_id, ev_prio = leftover
        queue_key = HIGH_PRIORITY_QUEUE if ev_prio == "high" else NORMAL_PRIORITY_QUEUE
        await redis.rpush(queue_key, ev_id)


async def run_outbox_poller(redis: Redis, stop_event: asyncio.Event) -> None:
    """Durable DB outbox fallback: re-enqueues pending events if Redis RPUSH failed."""
    while not stop_event.is_set():
        try:
            await asyncio.sleep(2.0)
            cutoff = datetime.now(timezone.utc) - timedelta(seconds=2)
            async with async_session_factory() as session:
                rows = (
                    await session.execute(
                        select(NotificationEvent.event_id, NotificationEvent.priority)
                        .join(Delivery, Delivery.event_id == NotificationEvent.event_id)
                        .where(
                            Delivery.status == "pending",
                            NotificationEvent.received_at < cutoff,
                        )
                        .distinct()
                        .limit(100)
                    )
                ).all()
            for ev_id, ev_prio in rows:
                queue_key = HIGH_PRIORITY_QUEUE if ev_prio == "high" else NORMAL_PRIORITY_QUEUE
                await redis.rpush(queue_key, ev_id)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            log.error("outbox_poller_error", error=str(exc))


async def _run_bounded(
    semaphore: asyncio.Semaphore,
    redis: Redis,
    gateway: GatewayClient,
    event_id: str,
) -> None:
    try:
        await process_event(redis, gateway, event_id)
    except Exception as exc:
        log.error("event_processing_error", event_id=event_id, error=str(exc))
    finally:
        semaphore.release()


async def run_worker(redis: Redis, gateway: GatewayClient, stop_event: asyncio.Event) -> None:
    """Single BLPOP dispatcher that fans out up to `worker_concurrency` tasks."""
    semaphore = asyncio.Semaphore(settings.worker_concurrency)
    in_flight: set[asyncio.Task] = set()
    log.info("worker_started", concurrency=settings.worker_concurrency)

    while not stop_event.is_set():
        try:
            await semaphore.acquire()
            item = await redis.blpop([HIGH_PRIORITY_QUEUE, NORMAL_PRIORITY_QUEUE], timeout=1)
            if item is None:
                semaphore.release()
                continue
            _, event_id = item
            task = asyncio.create_task(_run_bounded(semaphore, redis, gateway, event_id))
            in_flight.add(task)
            task.add_done_callback(in_flight.discard)
        except asyncio.CancelledError:
            semaphore.release()
            break
        except Exception as exc:
            semaphore.release()
            log.error("worker_loop_error", error=str(exc))
            await asyncio.sleep(0.2)

    if in_flight:
        await asyncio.gather(*in_flight, return_exceptions=True)
    log.info("worker_stopped")
