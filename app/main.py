import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI
from redis.asyncio import Redis

from app.api.routes import router
from app.config import settings
from app.db import Base, engine
from app.observability import configure_logging, get_logger
from app.worker.dispatcher import run_outbox_poller, run_worker
from app.worker.gateway_client import GatewayClient
from app.worker.recovery import recover_pending_events

log = get_logger("main")


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    redis = Redis.from_url(settings.redis_url, decode_responses=True, max_connections=200)
    gateway = GatewayClient()
    stop_event = asyncio.Event()

    app.state.redis = redis
    await recover_pending_events(redis)

    worker_task = asyncio.create_task(run_worker(redis, gateway, stop_event))
    outbox_task = asyncio.create_task(run_outbox_poller(redis, stop_event))
    log.info("service_started", port=settings.service_port, workers=settings.worker_concurrency)

    try:
        yield
    finally:
        stop_event.set()
        worker_task.cancel()
        outbox_task.cancel()
        await asyncio.gather(worker_task, outbox_task, return_exceptions=True)
        await gateway.close()
        await redis.aclose()
        await engine.dispose()
        log.info("service_stopped")


app = FastAPI(title="Teton Notifications Service", version="0.1.0", lifespan=lifespan)
app.include_router(router)
