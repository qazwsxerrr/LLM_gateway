from __future__ import annotations

import asyncio
import contextlib
import sys

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

import httpx
import redis.asyncio as aioredis
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from loguru import logger
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.billing import SettlementQueue, cleanup_old_channel_logs
from app.routes import router as api_router
from app.schema import ensure_tables
from app.settings import PROJECT_ROOT, get_settings


async def _periodic_channel_log_cleanup(pool: AsyncConnectionPool, interval_sec: int = 300) -> None:
    while True:
        await asyncio.sleep(interval_sec)
        try:
            await cleanup_old_channel_logs(pool, retention_days=30)
        except Exception as exc:
            logger.error("Periodic channel log cleanup error: {}", exc)


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    if sys.platform == "win32" and isinstance(
        asyncio.get_running_loop(), getattr(asyncio, "ProactorEventLoop", ())
    ):
        raise RuntimeError(
            "Windows psycopg async requires SelectorEventLoop. "
            "Start with 'python -m app.main' or 'uvicorn app.main:app --loop none'."
        )

    settings = get_settings()
    pool = AsyncConnectionPool(
        conninfo=settings.DATABASE_URL,
        min_size=1,
        max_size=10,
        open=False,
        kwargs={"row_factory": dict_row},
    )
    await pool.open()
    redis = aioredis.from_url(settings.REDIS_URL, decode_responses=True)
    await redis.ping()
    http_client = httpx.AsyncClient(
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
        follow_redirects=True,
        trust_env=settings.UPSTREAM_TRUST_ENV,
    )

    await ensure_tables(pool, settings)

    settlement_queue = SettlementQueue(pool, redis, worker_count=4)
    settlement_queue.start()

    app.state.settings = settings
    app.state.pool = pool
    app.state.redis = redis
    app.state.http_client = http_client
    app.state.settlement_queue = settlement_queue

    cleanup_task = asyncio.create_task(_periodic_channel_log_cleanup(pool, interval_sec=300))
    logger.info("LLM Gateway started on {}:{}", settings.GATEWAY_HOST, settings.GATEWAY_PORT)
    try:
        yield
    finally:
        cleanup_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await cleanup_task
        await settlement_queue.shutdown()
        await http_client.aclose()
        await redis.aclose()
        await pool.close()


def create_app() -> FastAPI:
    application = FastAPI(
        title="LLM Gateway",
        version="1.0.0",
        lifespan=lifespan,
    )
    application.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @application.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "service": "llm-gateway"}

    application.include_router(api_router)

    dist_dir = PROJECT_ROOT / "frontend" / "dist"
    if (dist_dir / "index.html").is_file():
        application.mount("/", StaticFiles(directory=str(dist_dir), html=True), name="frontend")

    return application


app = create_app()


if __name__ == "__main__":
    cfg = get_settings()
    uvicorn.run(
        "app.main:app",
        host=cfg.GATEWAY_HOST,
        port=cfg.GATEWAY_PORT,
        loop="none" if sys.platform == "win32" else "auto",
    )
