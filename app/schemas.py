from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict


class DeviceCreate(BaseModel):
    user_id: str
    token: str
    platform: str


class DeviceResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    user_id: str
    token: str
    platform: str
    is_active: bool
    created_at: datetime


class NotifyRequest(BaseModel):
    event_id: str
    recipient_user_id: str
    title: str
    body: str
    priority: Literal["high", "normal"] = "normal"
    occurred_at: datetime


class NotifyResponse(BaseModel):
    status: str
    event_id: str
    queued_devices: int


class DeliveryStatusResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    device_token: str
    status: str
    attempts: int
    last_error: str | None
    updated_at: datetime
    delivered_at: datetime | None


class EventTraceResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    event_id: str
    recipient_user_id: str
    priority: str
    occurred_at: datetime
    received_at: datetime
    deliveries: list[DeliveryStatusResponse]
