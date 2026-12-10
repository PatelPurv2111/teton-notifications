from redis.asyncio import Redis
from sqlalchemy import select

from app.api.routes import HIGH_PRIORITY_QUEUE, NORMAL_PRIORITY_QUEUE
from app.db import async_session_factory
from app.models import Delivery, NotificationEvent
from app.observability import get_logger

log = get_logger("recovery")


async def recover_pending_events(redis: Redis) -> int:
    """Clear stale per-user locks and re-enqueue pending/in-flight events after a crash."""
    stale_locks = [key async for key in redis.scan_iter("notifications:lock:user:*")]
    if stale_locks:
        await redis.delete(*stale_locks)
        log.warning("cleared_stale_user_locks", count=len(stale_locks))

    async with async_session_factory() as session:
        stmt = (
            select(NotificationEvent.id, NotificationEvent.event_id, NotificationEvent.priority)
            .join(Delivery, Delivery.event_id == NotificationEvent.event_id)
            .where(Delivery.status.in_(["pending", "in_flight"]))
            .distinct()
            .order_by(NotificationEvent.id.asc())
        )
        rows = (await session.execute(stmt)).all()

    for _, event_id, priority in rows:
        queue_key = HIGH_PRIORITY_QUEUE if priority == "high" else NORMAL_PRIORITY_QUEUE
        await redis.rpush(queue_key, event_id)

    if rows:
        log.warning("recovered_in_flight_events", count=len(rows))
    return len(rows)
