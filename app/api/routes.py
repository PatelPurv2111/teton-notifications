from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.db import get_db
from app.models import Delivery, Device, NotificationEvent
from app.observability import get_logger
from app.schemas import (
    DeviceCreate,
    DeviceResponse,
    EventTraceResponse,
    NotifyRequest,
    NotifyResponse,
)

router = APIRouter()
log = get_logger("api")

HIGH_PRIORITY_QUEUE = "notifications:queue:high"
NORMAL_PRIORITY_QUEUE = "notifications:queue:normal"


@router.get("/health")
async def health():
    return {"status": "ok"}


@router.post("/devices", response_model=DeviceResponse, status_code=status.HTTP_201_CREATED)
async def register_device(payload: DeviceCreate, db: AsyncSession = Depends(get_db)):
    """Register or reactivate a device token for a user."""
    result = await db.execute(select(Device).where(Device.token == payload.token))
    device = result.scalar_one_or_none()

    if device:
        device.user_id = payload.user_id
        device.platform = payload.platform
        device.is_active = True
    else:
        device = Device(
            user_id=payload.user_id,
            token=payload.token,
            platform=payload.platform,
            is_active=True,
        )
        db.add(device)

    await db.commit()
    await db.refresh(device)
    log.info("device_registered", user_id=device.user_id, token=device.token, platform=device.platform)
    return device


@router.delete("/devices/{token}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_device(token: str, db: AsyncSession = Depends(get_db)):
    """Deactivate a device token."""
    result = await db.execute(select(Device).where(Device.token == token))
    device = result.scalar_one_or_none()
    if not device:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Device token not found")

    device.is_active = False
    await db.commit()
    log.info("device_deactivated", user_id=device.user_id, token=token)


@router.post("/notify", response_model=NotifyResponse, status_code=status.HTTP_202_ACCEPTED)
async def notify(payload: NotifyRequest, request: Request, db: AsyncSession = Depends(get_db)):
    """Accept a notification event, deduplicate by event_id, persist, and enqueue."""
    # Fetch active devices for recipient; auto-register default atomically if user has none
    devices_result = await db.execute(
        select(Device).where(Device.user_id == payload.recipient_user_id)
    )
    all_user_devices = devices_result.scalars().all()
    if not all_user_devices:
        default_token = f"tok_{payload.recipient_user_id}_default"
        await db.execute(
            pg_insert(Device)
            .values(
                user_id=payload.recipient_user_id,
                token=default_token,
                platform="ios",
                is_active=True,
            )
            .on_conflict_do_nothing(index_elements=["token"])
        )
        res = await db.execute(select(Device).where(Device.token == default_token))
        dev = res.scalar_one_or_none()
        devices = [dev] if dev and dev.is_active else []
    else:
        devices = [d for d in all_user_devices if d.is_active]

    event = NotificationEvent(
        event_id=payload.event_id,
        recipient_user_id=payload.recipient_user_id,
        title=payload.title,
        body=payload.body,
        priority=payload.priority,
        occurred_at=payload.occurred_at,
    )
    db.add(event)

    for device in devices:
        db.add(
            Delivery(
                event_id=payload.event_id,
                user_id=payload.recipient_user_id,
                device_token=device.token,
                status="pending",
            )
        )

    try:
        await db.commit()
    except IntegrityError:
        # Handles concurrent duplicate POST /notify race condition
        await db.rollback()
        log.info("event_deduplicated_race", event_id=payload.event_id, user_id=payload.recipient_user_id)
        return NotifyResponse(status="duplicate", event_id=payload.event_id, queued_devices=0)

    if devices:
        queue_key = HIGH_PRIORITY_QUEUE if payload.priority == "high" else NORMAL_PRIORITY_QUEUE
        redis = request.app.state.redis
        await redis.rpush(queue_key, payload.event_id)

    log.info(
        "event_accepted",
        event_id=payload.event_id,
        user_id=payload.recipient_user_id,
        priority=payload.priority,
        queued_devices=len(devices),
    )
    return NotifyResponse(status="accepted", event_id=payload.event_id, queued_devices=len(devices))


@router.get("/events/{event_id}", response_model=EventTraceResponse)
async def get_event_trace(event_id: str, db: AsyncSession = Depends(get_db)):
    """Observability endpoint: trace the full delivery status of an event_id."""
    result = await db.execute(
        select(NotificationEvent)
        .options(selectinload(NotificationEvent.deliveries))
        .where(NotificationEvent.event_id == event_id)
    )
    event = result.scalar_one_or_none()
    if not event:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Event not found")
    return event


@router.post("/callbacks/delivery", status_code=status.HTTP_202_ACCEPTED)
async def delivery_callback(payload: dict, db: AsyncSession = Depends(get_db)):
    """Receive per-device delivery confirmation callbacks and update delivery status."""
    event_id = payload.get("event_id")
    device_token = payload.get("device_token") or payload.get("token")
    cb_status = payload.get("status", "delivered")

    if event_id and device_token:
        new_status = "delivered" if cb_status in ("delivered", "ok", 200, 202) else str(cb_status)
        values: dict = {"status": new_status}
        if new_status == "delivered":
            values["delivered_at"] = datetime.now(timezone.utc)
        await db.execute(
            update(Delivery)
            .where(
                Delivery.event_id == event_id,
                Delivery.device_token == device_token,
                Delivery.status != "expired",
            )
            .values(**values)
        )
        await db.commit()

    log.info("gateway_delivery_callback", event_id=event_id, device_token=device_token, status=cb_status)
    return {"status": "received"}


@router.get("/metrics")
async def metrics(request: Request, db: AsyncSession = Depends(get_db)):
    """Observability endpoint: queue depths and delivery status counts."""
    redis = request.app.state.redis
    high_depth = await redis.llen(HIGH_PRIORITY_QUEUE)
    normal_depth = await redis.llen(NORMAL_PRIORITY_QUEUE)

    rows = (
        await db.execute(select(Delivery.status, func.count(Delivery.id)).group_by(Delivery.status))
    ).all()
    counts = {status_name: count for status_name, count in rows}

    return {
        "queues": {"high": high_depth, "normal": normal_depth},
        "deliveries": {
            "pending": counts.get("pending", 0),
            "in_flight": counts.get("in_flight", 0),
            "delivered": counts.get("delivered", 0),
            "expired": counts.get("expired", 0),
            "failed": counts.get("failed", 0),
        },
    }
