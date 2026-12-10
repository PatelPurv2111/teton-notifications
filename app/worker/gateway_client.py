from dataclasses import dataclass

import httpx

from app.config import settings


@dataclass
class GatewayResult:
    ok: bool
    expired: bool = False
    retryable: bool = False
    retry_after: float | None = None
    error: str | None = None


class GatewayClient:
    """Async HTTP client for the push notification gateway."""

    def __init__(self) -> None:
        self._client = httpx.AsyncClient(
            base_url=settings.gateway_url,
            timeout=httpx.Timeout(settings.gateway_timeout_seconds),
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def send_push(
        self,
        *,
        event_id: str,
        token: str,
        title: str,
        body: str,
        priority: str,
        platform: str = "ios",
    ) -> GatewayResult:
        try:
            resp = await self._client.post(
                settings.gateway_push_path,
                json={
                    "event_id": event_id,
                    "device_token": token,
                    "platform": platform,
                    "title": title,
                    "body": body,
                    "priority": priority,
                },
            )
        except (httpx.TimeoutException, httpx.RequestError) as exc:
            return GatewayResult(ok=False, retryable=True, error=str(exc))

        if 200 <= resp.status_code < 300:
            return GatewayResult(ok=True)

        if resp.status_code == 410:
            return GatewayResult(ok=False, expired=True, error="410 Gone")

        if resp.status_code == 429:
            retry_after_raw = resp.headers.get("Retry-After")
            retry_after = float(retry_after_raw) if retry_after_raw and retry_after_raw.isdigit() else 1.0
            return GatewayResult(
                ok=False,
                retryable=True,
                retry_after=retry_after,
                error="429 Too Many Requests",
            )

        if resp.status_code >= 500:
            return GatewayResult(ok=False, retryable=True, error=f"HTTP {resp.status_code}")

        return GatewayResult(ok=False, retryable=False, error=f"HTTP {resp.status_code}")
