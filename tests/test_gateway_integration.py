from __future__ import annotations

import asyncio
import json
import sys
import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

import os
from pathlib import Path
import httpx
import psycopg
import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from dotenv import dotenv_values
from fastapi import FastAPI, HTTPException
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

_ENV_FILE = Path(__file__).resolve().parent.parent / ".env"
_ENV = dotenv_values(_ENV_FILE) if _ENV_FILE.is_file() else {}
_BASE_DB_URL = (
    os.environ.get("DATABASE_URL")
    or _ENV.get("DATABASE_URL")
    or "postgresql://mcp_user:password@127.0.0.1:5432/mcp_gateway"
)
_REDIS_TEST_URL = "redis://127.0.0.1:6379/15"
os.environ.setdefault("DATABASE_URL", _BASE_DB_URL)

from app.auth import generate_api_key
from app.billing import (
    SettlementJob,
    SettlementQueue,
    _WIN5M_SLIDING_LUA,
    _win5m_keys,
    apply_settlement_job,
    reserve_inflight,
)
from app.main import create_app
from app.proxy import drain_background_streams
from app.router_cfg import invalidate_routing_cache, record_circuit_failure
from app.schema import ensure_tables
from app.settings import Settings


class _AsyncByteStream(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for c in self._chunks:
            yield c


def _make_settings(db_url: str, admin_token: str = "") -> Settings:
    return Settings(
        _env_file=None,
        DATABASE_URL=db_url,
        REDIS_URL=_REDIS_TEST_URL,
        ADMIN_API_TOKEN=admin_token,
        SILICONFLOW_API_KEY="sk-test-sf",
        OPENAI_API_KEY="sk-test-oai",
        TENCENT_TOKENHUB_API_KEY="sk-test-th",
    )


async def _clear_test_redis(redis: Any) -> None:
    keys = [k async for k in redis.scan_iter("llm:*")]
    if keys:
        await redis.delete(*keys)


@pytest_asyncio.fixture
async def env_ctx():
    schema = f"test_llm_gw_{uuid.uuid4().hex[:10]}"
    async with await psycopg.AsyncConnection.connect(_BASE_DB_URL, autocommit=True) as admin_conn:
        async with admin_conn.cursor() as cur:
            await cur.execute(f"CREATE SCHEMA {schema}")

    sep = "&" if "?" in _BASE_DB_URL else "?"
    scoped_db_url = f"{_BASE_DB_URL}{sep}options=-csearch_path%3D{schema}"

    pool = AsyncConnectionPool(
        conninfo=scoped_db_url,
        min_size=1,
        max_size=6,
        open=False,
        kwargs={"row_factory": dict_row},
    )
    await pool.open()
    redis = aioredis.from_url(_REDIS_TEST_URL, decode_responses=True)
    await _clear_test_redis(redis)
    invalidate_routing_cache()

    settings = _make_settings(scoped_db_url)
    await ensure_tables(pool, settings, redis=redis)
    sq = SettlementQueue(pool, redis, worker_count=2, max_retries=2)
    sq.start()

    try:
        yield {
            "pool": pool,
            "redis": redis,
            "settings": settings,
            "settlement_queue": sq,
            "schema": schema,
            "db_url": scoped_db_url,
        }
    finally:
        await drain_background_streams(timeout_sec=5.0)
        await sq.shutdown(timeout_sec=5.0)
        await _clear_test_redis(redis)
        await redis.aclose()
        await pool.close()
        async with await psycopg.AsyncConnection.connect(_BASE_DB_URL, autocommit=True) as admin_conn:
            async with admin_conn.cursor() as cur:
                await cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        invalidate_routing_cache()


def _attach_state(app: FastAPI, env: dict[str, Any], transport: httpx.AsyncBaseTransport) -> httpx.AsyncClient:
    app.state.settings = env["settings"]
    app.state.pool = env["pool"]
    app.state.redis = env["redis"]
    app.state.settlement_queue = env["settlement_queue"]
    http_client = httpx.AsyncClient(transport=transport)
    app.state.http_client = http_client
    return http_client


async def _create_user_and_key(
    pool: AsyncConnectionPool,
    *,
    user_id: str,
    tier: str = "pro",
    balance: str = "1000",
    daily_limit: str = "50000",
    alert_5m_tokens: int = 100000,
) -> str:
    raw_key, key_hash, key_masked = generate_api_key()
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO llm_user_account (
                    user_id, display_name, tier, balance_points, daily_limit_points, alert_5m_tokens
                ) VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (user_id, user_id, tier, Decimal(balance), Decimal(daily_limit), alert_5m_tokens),
            )
            await cur.execute(
                """
                INSERT INTO llm_api_key (user_id, key_name, key_hash, key_masked)
                VALUES (%s, %s, %s, %s)
                """,
                (user_id, "test-key", key_hash, key_masked),
            )
        await conn.commit()
    return raw_key


async def _insert_model(
    pool: AsyncConnectionPool,
    *,
    model_name: str,
    upstream_url: str,
    billing_mode: str = "per_token",
    input_rate: str = "1000",
    output_rate: str = "3000",
    call_points: str = "0",
    rpm_limit: int = 120,
    max_retries: int = 0,
    allowed_tiers: list[str] | None = None,
) -> None:
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO llm_model_config (
                    model_name, upstream_model, endpoint_type, upstream_url, api_key_env,
                    billing_mode, input_points_per_1m, output_points_per_1m,
                    cache_points_per_1m, cache_write_points_per_1m, call_points,
                    default_max_tokens, rpm_limit, timeout_sec, max_retries, allowed_tiers, is_enabled
                ) VALUES (
                    %s, %s, 'chat', %s, 'OPENAI_API_KEY',
                    %s, %s, %s, 0, 0, %s,
                    256, %s, 10.0, %s, %s, TRUE
                )
                """,
                (
                    model_name,
                    model_name,
                    upstream_url,
                    billing_mode,
                    Decimal(input_rate),
                    Decimal(output_rate),
                    Decimal(call_points),
                    rpm_limit,
                    max_retries,
                    allowed_tiers or ["basic", "pro"],
                ),
            )
        await conn.commit()
    invalidate_routing_cache()


async def _insert_group(
    pool: AsyncConnectionPool,
    *,
    group_name: str,
    primary_model: str,
    fallback_models: list[str] | None = None,
    schedule_window: str = "",
    schedule_primary_model: str = "",
) -> None:
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO llm_route_group (
                    group_name, endpoint_type, primary_model, fallback_models,
                    schedule_window, schedule_primary_model, is_enabled
                ) VALUES (%s, 'chat', %s, %s, %s, %s, TRUE)
                """,
                (
                    group_name,
                    primary_model,
                    fallback_models or [],
                    schedule_window,
                    schedule_primary_model,
                ),
            )
        await conn.commit()
    invalidate_routing_cache()


@pytest.mark.asyncio
async def test_legacy_micro_migration_and_one_time_seed() -> None:
    schema = f"test_llm_mig_{uuid.uuid4().hex[:10]}"
    async with await psycopg.AsyncConnection.connect(_BASE_DB_URL, autocommit=True) as conn:
        async with conn.cursor() as cur:
            await cur.execute(f"CREATE SCHEMA {schema}")
            await cur.execute(f"SET search_path TO {schema}")
            await cur.execute(
                """
                CREATE TABLE llm_model_config (
                    model_name TEXT PRIMARY KEY,
                    upstream_model TEXT NOT NULL,
                    endpoint_type TEXT NOT NULL,
                    upstream_url TEXT NOT NULL,
                    api_key_env TEXT NOT NULL,
                    billing_mode TEXT NOT NULL,
                    input_points_per_1m BIGINT NOT NULL DEFAULT 0,
                    output_points_per_1m BIGINT NOT NULL DEFAULT 0,
                    cache_points_per_1m BIGINT NOT NULL DEFAULT 0,
                    call_price_micro BIGINT NOT NULL DEFAULT 0,
                    default_max_tokens INT NOT NULL DEFAULT 2048,
                    rpm_limit INT NOT NULL DEFAULT 120,
                    timeout_sec DOUBLE PRECISION NOT NULL DEFAULT 30.0,
                    max_retries SMALLINT NOT NULL DEFAULT 0,
                    allowed_tiers TEXT[] NOT NULL DEFAULT ARRAY['basic','pro']::TEXT[],
                    is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                INSERT INTO llm_model_config (
                    model_name, upstream_model, endpoint_type, upstream_url, api_key_env,
                    billing_mode, input_points_per_1m, output_points_per_1m, cache_points_per_1m, call_price_micro
                ) VALUES ('m_old', 'm_old', 'chat', 'https://a.test/v1', 'OPENAI_API_KEY', 'per_call', 0, 0, 0, 2500);

                CREATE TABLE llm_user_account (
                    user_id TEXT PRIMARY KEY,
                    display_name TEXT NOT NULL DEFAULT '',
                    tier TEXT NOT NULL DEFAULT 'basic',
                    balance_micro BIGINT NOT NULL DEFAULT 0 CHECK (balance_micro >= -999999),
                    frozen_micro BIGINT NOT NULL DEFAULT 0,
                    daily_limit_micro BIGINT NOT NULL DEFAULT 50000000,
                    alert_5m_tokens BIGINT NOT NULL DEFAULT 100000,
                    is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                INSERT INTO llm_user_account (user_id, balance_micro, daily_limit_micro)
                VALUES ('u_old', -159, 1234567);

                CREATE TABLE llm_usage_log (
                    request_id TEXT PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    requested_model TEXT NOT NULL,
                    actual_model TEXT NOT NULL,
                    used_fallback BOOLEAN NOT NULL DEFAULT FALSE,
                    endpoint_type TEXT NOT NULL,
                    prompt_tokens INT NOT NULL DEFAULT 0,
                    completion_tokens INT NOT NULL DEFAULT 0,
                    usage_source TEXT NOT NULL DEFAULT 'upstream',
                    held_micro BIGINT NOT NULL DEFAULT 0,
                    cost_micro BIGINT NOT NULL DEFAULT 0,
                    status TEXT NOT NULL CHECK (status IN ('holding','settled','refunded','failed')),
                    http_status SMALLINT,
                    latency_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
                    error_msg TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                INSERT INTO llm_usage_log (request_id, user_id, requested_model, actual_model, endpoint_type, cost_micro, status)
                VALUES ('r1', 'u_old', 'm_old', 'm_old', 'chat', 5, 'settled');
                """
            )

    sep = "&" if "?" in _BASE_DB_URL else "?"
    scoped_url = f"{_BASE_DB_URL}{sep}options=-csearch_path%3D{schema}"
    pool = AsyncConnectionPool(conninfo=scoped_url, min_size=1, max_size=2, open=False, kwargs={"row_factory": dict_row})
    await pool.open()
    redis = aioredis.from_url(_REDIS_TEST_URL, decode_responses=True)
    await redis.set("llm:quota:day:u_old:20261229", "99999")
    try:
        await ensure_tables(pool, _make_settings(scoped_url), redis=redis)
        assert await redis.get("llm:quota:day:u_old:20261229") is None

        async with pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute("SELECT call_points FROM llm_model_config WHERE model_name = 'm_old'")
                assert (await cur.fetchone())["call_points"] == Decimal("2.50000000")
                await cur.execute("SELECT balance_points, daily_limit_points FROM llm_user_account WHERE user_id = 'u_old'")
                u = await cur.fetchone()
                assert u["balance_points"] == Decimal("-0.15900000")
                assert u["daily_limit_points"] == Decimal("1234.56700000")
                await cur.execute("SELECT cost_points FROM llm_usage_log WHERE request_id = 'r1'")
                assert (await cur.fetchone())["cost_points"] == Decimal("0.00500000")
                # Verify old *_micro columns are completely removed
                await cur.execute(
                    """
                    SELECT column_name FROM information_schema.columns
                    WHERE table_schema = current_schema() AND column_name LIKE '%micro%'
                    """
                )
                assert await cur.fetchall() == []
                # E06: Deleting a seeded/existing model won't revive it on re-run
                await cur.execute("INSERT INTO llm_model_config (model_name, upstream_model, endpoint_type, upstream_url, api_key_env, billing_mode) VALUES ('m_keep','m_keep','chat','https://a.test/v1','OPENAI_API_KEY','per_token')")
                await cur.execute("DELETE FROM llm_model_config WHERE model_name = 'm_old'")
            await conn.commit()

        await ensure_tables(pool, _make_settings(scoped_url), redis=redis)
        async with pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute("SELECT model_name FROM llm_model_config ORDER BY model_name")
                names = [r["model_name"] for r in await cur.fetchall()]
                assert names == ["m_keep"]
    finally:
        await _clear_test_redis(redis)
        await redis.aclose()
        await pool.close()
        async with await psycopg.AsyncConnection.connect(_BASE_DB_URL, autocommit=True) as conn:
            async with conn.cursor() as cur:
                await cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


@pytest.mark.asyncio
async def test_fake_200_responses_fallback_without_billing(env_ctx: dict[str, Any]) -> None:
    pool = env_ctx["pool"]
    await _insert_model(pool, model_name="m_bad", upstream_url="https://bad.test/v1")
    await _insert_model(pool, model_name="m_good", upstream_url="https://good.test/v1", input_rate="1000", output_rate="3000")
    await _insert_group(pool, group_name="g_fake", primary_model="m_bad", fallback_models=["m_good"])
    api_key = await _create_user_and_key(pool, user_id="u_fake", balance="100")

    cases = [
        ("nonstream_err", False),
        ("nonstream_empty", False),
        ("sse_err_done", True),
        ("sse_heartbeat_eof", True),
    ]
    current_case = {"name": ""}

    def handler(req: httpx.Request) -> httpx.Response:
        if "bad.test" in str(req.url):
            name = current_case["name"]
            if name == "nonstream_err":
                return httpx.Response(200, json={"error": {"message": "fake ok err"}})
            if name == "nonstream_empty":
                return httpx.Response(200, content=b"")
            if name == "sse_err_done":
                return httpx.Response(
                    200,
                    headers={"content-type": "text/event-stream"},
                    stream=_AsyncByteStream([b'data: {"error":{"message":"boom"}}\n\ndata: [DONE]\n\n']),
                )
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=_AsyncByteStream([b": keep-alive\n\n: ping\n\n"]),
            )
        if current_case["name"].startswith("sse_"):
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=_AsyncByteStream(
                    [
                        b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n',
                        b'data: {"usage":{"prompt_tokens":100,"completion_tokens":20}}\n\ndata: [DONE]\n\n',
                    ]
                ),
            )
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "ok"}}], "usage": {"prompt_tokens": 100, "completion_tokens": 20}},
        )

    app = create_app()
    http_client = _attach_state(app, env_ctx, httpx.MockTransport(handler))
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            for name, is_stream in cases:
                current_case["name"] = name
                # Clear breaker state so every fake-200 sample is actually dispatched to m_bad
                await env_ctx["redis"].delete("llm:cb:fail:m_bad", "llm:cb:open:m_bad", "llm:cb:probe:m_bad")
                r = await client.post(
                    "/v1/chat/completions",
                    headers={"Authorization": f"Bearer {api_key}"},
                    json={"model": "g_fake", "stream": is_stream, "messages": [{"role": "user", "content": "hi"}]},
                )
                assert r.status_code == 200, name
                assert r.headers["X-Actual-Model"] == "m_good", name
                assert r.headers["X-Used-Fallback"] == "true", name
        await drain_background_streams()
        await env_ctx["settlement_queue"].flush()
    finally:
        await http_client.aclose()

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT balance_points FROM llm_user_account WHERE user_id = 'u_fake'")
            # 4 calls * (100*1000 + 20*3000)/1e6 = 4 * 0.16 = 0.64 -> 99.36
            assert (await cur.fetchone())["balance_points"] == Decimal("99.36000000")


@pytest.mark.asyncio
async def test_mixed_group_blocks_unaffordable_per_call_fallback(env_ctx: dict[str, Any]) -> None:
    pool = env_ctx["pool"]
    await _insert_model(pool, model_name="m_tok", upstream_url="https://tok.test/v1")
    await _insert_model(
        pool,
        model_name="m_exp",
        upstream_url="https://exp.test/v1",
        billing_mode="per_call",
        call_points="1000",
    )
    await _insert_group(pool, group_name="g_mix", primary_model="m_tok", fallback_models=["m_exp"])
    api_key = await _create_user_and_key(pool, user_id="u_mix", balance="92.112", daily_limit="100")

    exp_hits = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal exp_hits
        if "exp.test" in str(req.url):
            exp_hits += 1
            return httpx.Response(200, json={"choices": [{"message": {"content": "expensive"}}]})
        return httpx.Response(503, text="down")

    app = create_app()
    http_client = _attach_state(app, env_ctx, httpx.MockTransport(handler))
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            r = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={"model": "g_mix", "n": 2, "messages": [{"role": "user", "content": "hi"}]},
            )
        assert r.status_code == 402
        assert exp_hits == 0
        await env_ctx["settlement_queue"].flush()
    finally:
        await http_client.aclose()

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT balance_points FROM llm_user_account WHERE user_id = 'u_mix'")
            assert (await cur.fetchone())["balance_points"] == Decimal("92.11200000")


@pytest.mark.asyncio
async def test_stale_balance_snapshot_cannot_overdraft_per_call(env_ctx: dict[str, Any]) -> None:
    pool = env_ctx["pool"]
    redis = env_ctx["redis"]
    await _create_user_and_key(pool, user_id="u_stale", balance="1", daily_limit="0")
    stale_user = {"user_id": "u_stale", "balance_points": Decimal("1"), "daily_limit_points": Decimal("0")}

    res1 = await reserve_inflight(
        pool, redis, request_id="req_1", user=stale_user, estimate_points=Decimal("0.8"), is_fixed_call_price=True
    )
    job1 = SettlementJob(
        request_id="req_1",
        user_id="u_stale",
        key_name="k",
        requested_model="m_c",
        actual_model="m_c",
        used_fallback=False,
        endpoint_type="chat",
        status="settled",
        billing_mode="per_call",
        call_points="0.8",
        units=1,
        reservation=res1,
    )
    await apply_settlement_job(pool, redis, job1)

    with pytest.raises(HTTPException) as exc_info:
        await reserve_inflight(
            pool, redis, request_id="req_2", user=stale_user, estimate_points=Decimal("0.8"), is_fixed_call_price=True
        )
    assert exc_info.value.status_code == 402

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT balance_points FROM llm_user_account WHERE user_id = 'u_stale'")
            assert (await cur.fetchone())["balance_points"] == Decimal("0.20000000")


@pytest.mark.asyncio
async def test_settlement_retry_and_recovery_and_channel_isolation(env_ctx: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    pool = env_ctx["pool"]
    redis = env_ctx["redis"]
    await _create_user_and_key(pool, user_id="u_retry", balance="10")

    # Simulate transient DB error on first settlement attempt
    orig_conn = pool.connection
    calls = {"n": 0}

    class _FailOnceCtx:
        async def __aenter__(self):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient db blip")
            self._inner = orig_conn()
            return await self._inner.__aenter__()

        async def __aexit__(self, *args):
            if hasattr(self, "_inner"):
                return await self._inner.__aexit__(*args)

    monkeypatch.setattr(pool, "connection", lambda: _FailOnceCtx())
    await env_ctx["settlement_queue"].submit(
        SettlementJob(
            request_id="req_retry_1",
            user_id="u_retry",
            key_name="k",
            requested_model="m",
            actual_model="m",
            used_fallback=False,
            endpoint_type="chat",
            status="settled",
            billing_mode="per_call",
            call_points="2",
            units=1,
        )
    )
    await env_ctx["settlement_queue"].flush()
    assert calls["n"] >= 2
    monkeypatch.setattr(pool, "connection", orig_conn)

    # Simulate recovery of a job left in processing queue
    stuck_job = SettlementJob(
        request_id="req_rec_1",
        user_id="u_retry",
        key_name="k",
        requested_model="m",
        actual_model="m",
        used_fallback=False,
        endpoint_type="chat",
        status="settled",
        billing_mode="per_call",
        call_points="3",
        units=1,
    )
    await redis.lpush(env_ctx["settlement_queue"].processing_key, stuck_job.to_json())
    recovered = await env_ctx["settlement_queue"].recover_inflight()
    assert recovered == 1
    await env_ctx["settlement_queue"].flush()

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT balance_points FROM llm_user_account WHERE user_id = 'u_retry'")
            assert (await cur.fetchone())["balance_points"] == Decimal("5.00000000")

    # D03: Channel telemetry failure must not block failover or billing
    import app.proxy as proxy_mod

    async def boom_channel(*args, **kwargs):
        raise RuntimeError("channel table down")

    monkeypatch.setattr(proxy_mod, "record_channel_call", boom_channel)
    await _insert_model(pool, model_name="m_ch1", upstream_url="https://ch1.test/v1")
    await _insert_model(pool, model_name="m_ch2", upstream_url="https://ch2.test/v1")
    await _insert_group(pool, group_name="g_ch", primary_model="m_ch1", fallback_models=["m_ch2"])
    api_key = await _create_user_and_key(pool, user_id="u_ch", balance="10")

    def ch_handler(req: httpx.Request) -> httpx.Response:
        if "ch1.test" in str(req.url):
            return httpx.Response(503, text="err")
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "ok"}}], "usage": {"prompt_tokens": 10, "completion_tokens": 10}},
        )

    app = create_app()
    http_client = _attach_state(app, env_ctx, httpx.MockTransport(ch_handler))
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            r = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={"model": "g_ch", "messages": [{"role": "user", "content": "hi"}]},
            )
            assert r.status_code == 200
            assert r.headers["X-Actual-Model"] == "m_ch2"
        await env_ctx["settlement_queue"].flush()
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_admin_guards_idempotent_adjust_and_schedule_visibility(env_ctx: dict[str, Any]) -> None:
    pool = env_ctx["pool"]
    await _insert_model(pool, model_name="deepseek-ai/Test-V3", upstream_url="https://a.test/v1", allowed_tiers=["pro"])
    await _insert_model(pool, model_name="m_basic", upstream_url="https://b.test/v1", allowed_tiers=["basic", "pro"])
    # Create a group whose primary is pro-only and schedule_primary is basic-only in a window guaranteed NOT matching now
    not_now = (datetime.now() + timedelta(hours=3)).strftime("%H:00")
    not_now_end = (datetime.now() + timedelta(hours=4)).strftime("%H:00")
    await _insert_group(
        pool,
        group_name="g_sched",
        primary_model="deepseek-ai/Test-V3",
        schedule_window=f"{not_now}-{not_now_end}",
        schedule_primary_model="m_basic",
    )

    app = create_app()
    http_client = _attach_state(app, env_ctx, httpx.MockTransport(lambda req: httpx.Response(200)))
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8010") as client:
            # Health check probes PG + Redis
            h = await client.get("/health")
            assert h.status_code == 200
            assert h.json()["postgres"] == "ok"
            assert h.json()["redis"] == "ok"

            # Forwarded header blocks empty-token loopback admin
            blocked = await client.get("/admin/api/overview", headers={"X-Forwarded-For": "1.2.3.4"})
            assert blocked.status_code == 401

            # E01: Empty allowed_tiers rejected
            bad_m = await client.post(
                "/admin/api/models",
                json={"model_name": "m_empty_tier", "upstream_url": "https://x.test/v1", "allowed_tiers": []},
            )
            assert bad_m.status_code == 422

            # PATCH toggle works on model name containing slash
            pm = await client.patch("/admin/api/models/deepseek-ai/Test-V3", json={"is_enabled": True})
            assert pm.status_code == 200
            assert pm.json()["item"]["is_enabled"] is True

            # A05: Create user returns 409 on duplicate
            cu1 = await client.post(
                "/admin/api/users",
                json={"user_id": "u_idem", "initial_balance_points": "0", "tier": "basic"},
            )
            assert cu1.status_code == 201
            cu2 = await client.post(
                "/admin/api/users",
                json={"user_id": "u_idem", "initial_balance_points": "0", "tier": "basic"},
            )
            assert cu2.status_code == 409

            # Idempotent balance adjustment
            a1 = await client.post(
                "/admin/api/users/u_idem/adjust-balance",
                json={"delta_points": "10.5", "idempotency_key": "op-1", "reason": "topup"},
            )
            a2 = await client.post(
                "/admin/api/users/u_idem/adjust-balance",
                json={"delta_points": "10.5", "idempotency_key": "op-1", "reason": "topup"},
            )
            assert a1.status_code == 200 and a1.json()["deduplicated"] is False
            assert a2.status_code == 200 and a2.json()["deduplicated"] is True
            assert a2.json()["item"]["balance_points"] == "10.5"

            # E02: basic user must NOT see g_sched outside schedule_window
            key_basic = await _create_user_and_key(pool, user_id="u_basic_vis", tier="basic", balance="10")
            models_resp = await client.get("/v1/models", headers={"Authorization": f"Bearer {key_basic}"})
            assert models_resp.status_code == 200
            visible_ids = {item["id"] for item in models_resp.json()["data"]}
            assert "g_sched" not in visible_ids
    finally:
        await http_client.aclose()


@pytest.mark.asyncio
async def test_rpm_per_attempt_circuit_breaker_truncated_and_sliding_window(env_ctx: dict[str, Any]) -> None:
    pool = env_ctx["pool"]
    redis = env_ctx["redis"]
    await _insert_model(pool, model_name="m_rpm", upstream_url="https://rpm.test/v1", rpm_limit=1, max_retries=1)
    await _insert_model(pool, model_name="m_unlim", upstream_url="https://unlim.test/v1", rpm_limit=0)
    await _insert_model(pool, model_name="m_cb1", upstream_url="https://cb1.test/v1")
    await _insert_model(pool, model_name="m_cb2", upstream_url="https://cb2.test/v1")
    await _insert_group(pool, group_name="g_cb", primary_model="m_cb1", fallback_models=["m_cb2"])
    api_key = await _create_user_and_key(pool, user_id="u_ops", balance="100", alert_5m_tokens=100)

    hits = {"rpm": 0, "unlim": 0, "cb1": 0, "cb2": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        u = str(req.url)
        if "rpm.test" in u:
            hits["rpm"] += 1
            return httpx.Response(503, text="err")
        if "unlim.test" in u:
            hits["unlim"] += 1
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=_AsyncByteStream([b'data: {"choices":[{"delta":{"content":"abc"}}]}\n\n']),
            )
        if "cb1.test" in u:
            hits["cb1"] += 1
            return httpx.Response(503, text="down")
        hits["cb2"] += 1
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "ok"}}], "usage": {"prompt_tokens": 10, "completion_tokens": 5}},
        )

    app = create_app()
    http_client = _attach_state(app, env_ctx, httpx.MockTransport(handler))
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            # C05: RPM=1 with max_retries=1 must hit upstream only ONCE
            r_rpm = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={"model": "m_rpm", "messages": [{"role": "user", "content": "hi"}]},
            )
            assert r_rpm.status_code == 429
            assert hits["rpm"] == 1

            # E03 + D01: rpm_limit=0 allows calls; truncated stream settles with error_msg
            r_tr = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={"model": "m_unlim", "stream": True, "messages": [{"role": "user", "content": "hi"}]},
            )
            assert r_tr.status_code == 200
            assert hits["unlim"] == 1
            await drain_background_streams()

            # C01: After 3 consecutive failures, circuit opens and skips m_cb1
            await record_circuit_failure(redis, "m_cb1")
            await record_circuit_failure(redis, "m_cb1")
            await record_circuit_failure(redis, "m_cb1")
            r_cb = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={"model": "g_cb", "messages": [{"role": "user", "content": "hi"}]},
            )
            assert r_cb.status_code == 200
            assert hits["cb1"] == 0
            assert hits["cb2"] == 1
        await env_ctx["settlement_queue"].flush()
    finally:
        await http_client.aclose()

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT status, error_msg FROM llm_usage_log WHERE actual_model = 'm_unlim'")
            row = await cur.fetchone()
            assert row["status"] == "settled"
            assert row["error_msg"] is not None and "truncated" in row["error_msg"].lower()

    # D06: Sliding 5m window counts previous 1-minute bucket + current bucket
    prev_keys = _win5m_keys("u_slide", now=datetime.now() - timedelta(minutes=1))
    await redis.eval(_WIN5M_SLIDING_LUA, len(prev_keys), *prev_keys, 60, 360)
    cur_keys = _win5m_keys("u_slide", now=datetime.now())
    total_win = int(await redis.eval(_WIN5M_SLIDING_LUA, len(cur_keys), *cur_keys, 60, 360))
    assert total_win == 120
