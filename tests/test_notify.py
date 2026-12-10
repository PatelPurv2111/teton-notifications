from datetime import datetime, timezone

import httpx
import pytest

from app.schemas import DeviceCreate, NotifyRequest
from app.worker.gateway_client import GatewayClient


def test_notify_request_schema_defaults():
    req = NotifyRequest(
        event_id="evt_123",
        recipient_user_id="user_1",
        title="Fall detected",
        body="Room 14",
        occurred_at=datetime.now(timezone.utc),
    )
    assert req.priority == "normal"


def test_notify_request_high_priority():
    req = NotifyRequest(
        event_id="evt_456",
        recipient_user_id="user_2",
        title="Fall detected",
        body="Room 14",
        priority="high",
        occurred_at=datetime.now(timezone.utc),
    )
    assert req.priority == "high"


def test_device_create_schema():
    dev = DeviceCreate(user_id="user_1", token="tok_abc", platform="apns")
    assert dev.platform == "apns"


@pytest.mark.asyncio
async def test_gateway_client_success():
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json={"ok": True}))
    client = GatewayClient()
    client._client = httpx.AsyncClient(base_url="http://mock", transport=transport)

    res = await client.send_push(
        event_id="evt_1", token="tok_1", title="Test", body="Msg", priority="high"
    )
    await client.close()
    assert res.ok is True
    assert res.expired is False


@pytest.mark.asyncio
async def test_gateway_client_410_expired():
    transport = httpx.MockTransport(lambda request: httpx.Response(410))
    client = GatewayClient()
    client._client = httpx.AsyncClient(base_url="http://mock", transport=transport)

    res = await client.send_push(
        event_id="evt_2", token="tok_dead", title="Test", body="Msg", priority="normal"
    )
    await client.close()
    assert res.ok is False
    assert res.expired is True
    assert res.retryable is False


@pytest.mark.asyncio
async def test_gateway_client_429_retry_after():
    transport = httpx.MockTransport(
        lambda request: httpx.Response(429, headers={"Retry-After": "3"})
    )
    client = GatewayClient()
    client._client = httpx.AsyncClient(base_url="http://mock", transport=transport)

    res = await client.send_push(
        event_id="evt_3", token="tok_1", title="Test", body="Msg", priority="high"
    )
    await client.close()
    assert res.ok is False
    assert res.retryable is True
    assert res.retry_after == 3.0


@pytest.mark.asyncio
async def test_gateway_client_5xx_retryable():
    transport = httpx.MockTransport(lambda request: httpx.Response(503))
    client = GatewayClient()
    client._client = httpx.AsyncClient(base_url="http://mock", transport=transport)

    res = await client.send_push(
        event_id="evt_4", token="tok_1", title="Test", body="Msg", priority="high"
    )
    await client.close()
    assert res.ok is False
    assert res.retryable is True


@pytest.mark.asyncio
async def test_gateway_client_timeout_retryable():
    def raise_timeout(request: httpx.Request):
        raise httpx.ReadTimeout("timed out", request=request)

    transport = httpx.MockTransport(raise_timeout)
    client = GatewayClient()
    client._client = httpx.AsyncClient(base_url="http://mock", transport=transport)

    res = await client.send_push(
        event_id="evt_5", token="tok_1", title="Test", body="Msg", priority="high"
    )
    await client.close()
    assert res.ok is False
    assert res.retryable is True
