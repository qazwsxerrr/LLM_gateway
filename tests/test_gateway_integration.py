from __future__ import annotations

import asyncio, json, os, sys, uuid
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path
from typing import Any

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

import httpx, psycopg, pytest, pytest_asyncio, redis.asyncio as aioredis
from dotenv import dotenv_values
from fastapi import FastAPI, HTTPException
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

_ENV_FILE = Path(__file__).resolve().parent.parent / ".env"
_ENV = dotenv_values(_ENV_FILE) if _ENV_FILE.is_file() else {}
_BASE_DB_URL = os.environ.get("DATABASE_URL") or _ENV.get("DATABASE_URL") or "postgresql://mcp_user:password@127.0.0.1:5432/mcp_gateway"
_REDIS_TEST_URL = "redis://127.0.0.1:6379/15"
os.environ.setdefault("DATABASE_URL", _BASE_DB_URL)

from app.auth import generate_api_key
from app.billing import SettlementJob, SettlementQueue, get_users_inflight_points, reserve_inflight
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


async def _balance(pool: AsyncConnectionPool, user_id: str) -> Decimal:
    async with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT balance_points FROM llm_user_account WHERE user_id = %s", (user_id,))
        return (await cur.fetchone())["balance_points"]


def _attach_state(app: FastAPI, env: dict[str, Any], transport: httpx.AsyncBaseTransport) -> httpx.AsyncClient:
    app.state.settings, app.state.pool, app.state.redis, app.state.settlement_queue = (
        env["settings"], env["pool"], env["redis"], env["settlement_queue"],
    )
    app.state.http_client = httpx.AsyncClient(transport=transport)
    return app.state.http_client


async def _create_user(pool: AsyncConnectionPool, user_id: str, balance: str = "100", daily_limit: str = "50000") -> str:
    raw_key, key_hash, key_masked = generate_api_key()
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "INSERT INTO llm_user_account (user_id, display_name, tier, balance_points, daily_limit_points, alert_5m_tokens) VALUES (%s, %s, 'pro', %s, %s, 100000)",
            (user_id, user_id, Decimal(balance), Decimal(daily_limit)),
        )
        await cur.execute("INSERT INTO llm_api_key (user_id, key_name, key_hash, key_masked) VALUES (%s, 'test-key', %s, %s)", (user_id, key_hash, key_masked))
        await conn.commit()
    return raw_key


async def _insert_model(pool: AsyncConnectionPool, name: str, url: str, billing_mode: str = "per_token", call_points: str = "0", rpm_limit: int = 120) -> None:
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """INSERT INTO llm_model_config (
                model_name, upstream_model, endpoint_type, upstream_url, api_key_env, billing_mode,
                input_points_per_1m, output_points_per_1m, cache_points_per_1m, cache_write_points_per_1m,
                call_points, default_max_tokens, rpm_limit, timeout_sec, max_retries, allowed_tiers, is_enabled
            ) VALUES (%s, %s, 'chat', %s, 'OPENAI_API_KEY', %s, 1000, 3000, 0, 0, %s, 256, %s, 10.0, 0, ARRAY['basic','pro'], TRUE)""",
            (name, name, url, billing_mode, Decimal(call_points), rpm_limit),
        )
        await conn.commit()
    invalidate_routing_cache()


async def _insert_group(pool: AsyncConnectionPool, name: str, primary: str, fallbacks: list[str]) -> None:
    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute("INSERT INTO llm_route_group (group_name, endpoint_type, primary_model, fallback_models, is_enabled) VALUES (%s, 'chat', %s, %s, TRUE)", (name, primary, fallbacks))
        await conn.commit()
    invalidate_routing_cache()


@pytest_asyncio.fixture
async def env_ctx():
    schema = f"test_llm_gw_{uuid.uuid4().hex[:10]}"
    async with await psycopg.AsyncConnection.connect(_BASE_DB_URL, autocommit=True) as c, c.cursor() as cur:
        await cur.execute(f"CREATE SCHEMA {schema}")
    db_url = f"{_BASE_DB_URL}{'&' if '?' in _BASE_DB_URL else '?'}options=-csearch_path%3D{schema}"
    pool = AsyncConnectionPool(conninfo=db_url, min_size=1, max_size=6, open=False, kwargs={"row_factory": dict_row})
    await pool.open()
    redis = aioredis.from_url(_REDIS_TEST_URL, decode_responses=True)
    if keys := [k async for k in redis.scan_iter("llm:*")]:
        await redis.delete(*keys)
    invalidate_routing_cache()
    settings = Settings(_env_file=None, DATABASE_URL=db_url, REDIS_URL=_REDIS_TEST_URL, ADMIN_API_TOKEN="", SILICONFLOW_API_KEY="sk-sf", OPENAI_API_KEY="sk-oai", TENCENT_TOKENHUB_API_KEY="sk-th")
    await ensure_tables(pool, settings, redis=redis)
    sq = SettlementQueue(pool, redis, worker_count=2, max_retries=2)
    sq.start()
    try:
        yield {"pool": pool, "redis": redis, "settings": settings, "settlement_queue": sq}
    finally:
        await drain_background_streams(timeout_sec=5.0)
        await sq.shutdown(timeout_sec=5.0)
        if keys := [k async for k in redis.scan_iter("llm:*")]:
            await redis.delete(*keys)
        await redis.aclose()
        await pool.close()
        async with await psycopg.AsyncConnection.connect(_BASE_DB_URL, autocommit=True) as c, c.cursor() as cur:
            await cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        invalidate_routing_cache()


@pytest.mark.asyncio
async def test_chat_fallback_and_billing(env_ctx: dict[str, Any]) -> None:
    pool = env_ctx["pool"]
    await _insert_model(pool, "m_bad", "https://bad.test/v1")
    await _insert_model(pool, "m_good", "https://good.test/v1")
    await _insert_model(pool, "m_exp", "https://exp.test/v1", billing_mode="per_call", call_points="500")
    await _insert_group(pool, "g_fb", "m_bad", ["m_good"])
    await _insert_group(pool, "g_exp", "m_bad", ["m_exp"])
    api_key = await _create_user(pool, "u_chat", balance="100")
    exp_hits = 0
    bad_sse = {"chunk": b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\ndata: {"choices":[{"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n'}

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal exp_hits
        is_stream = bool(json.loads(req.content).get("stream"))
        if "bad.test" in str(req.url):
            if is_stream:
                return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=_AsyncByteStream([bad_sse["chunk"]]))
            return httpx.Response(200, json={"error": {"message": "boom"}})
        if "exp.test" in str(req.url):
            exp_hits += 1
            return httpx.Response(200, json={"choices": [{"message": {"content": "expensive"}}]})
        if is_stream:
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=_AsyncByteStream([b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n', b'data: {"usage":{"prompt_tokens":100,"completion_tokens":20}}\n\ndata: [DONE]\n\n']))
        return httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}], "usage": {"prompt_tokens": 100, "completion_tokens": 20}})

    app = create_app()
    http_client = _attach_state(app, env_ctx, httpx.MockTransport(handler))
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            hdr = {"Authorization": f"Bearer {api_key}"}
            assert (await client.post("/v1/chat/completions", headers=hdr, json={"model": "m_bad", "messages": [{"role": "user", "content": "hi"}]})).status_code == 502
            r = await client.post("/v1/chat/completions", headers=hdr, json={"model": "g_fb", "stream": False, "messages": [{"role": "user", "content": "hi"}]})
            assert r.status_code == 200 and r.headers["X-Actual-Model"] == "m_good" and r.headers["X-Used-Fallback"] == "true"
            for chunk in (
                b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\ndata: {"choices":[{"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n',
                b'data: {"type":"error","message":"boom"}\n\ndata: {"choices":[{"delta":{"content":"later"}}]}\n\n',
            ):
                bad_sse["chunk"] = chunk
                await env_ctx["redis"].delete("llm:cb:fail:m_bad", "llm:cb:open:m_bad", "llm:cb:probe:m_bad")
                r = await client.post("/v1/chat/completions", headers=hdr, json={"model": "g_fb", "stream": True, "messages": [{"role": "user", "content": "hi"}]})
                assert r.status_code == 200 and r.headers["X-Actual-Model"] == "m_good" and r.headers["X-Used-Fallback"] == "true"
            assert (await client.post("/v1/chat/completions", headers=hdr, json={"model": "g_exp", "messages": [{"role": "user", "content": "hi"}]})).status_code == 402 and exp_hits == 0
        await drain_background_streams()
        await env_ctx["settlement_queue"].flush()
    finally:
        await http_client.aclose()
    assert await _balance(pool, "u_chat") == Decimal("99.52000000")


@pytest.mark.asyncio
async def test_inflight_and_settlement_recovery(env_ctx: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    pool, redis = env_ctx["pool"], env_ctx["redis"]
    await _create_user(pool, "u_rec", balance="10", daily_limit="9")
    snap = {"user_id": "u_rec", "balance_points": Decimal("10"), "daily_limit_points": Decimal("9")}
    res1 = await reserve_inflight(pool, redis, request_id="req_r1", user=snap, estimate_points=Decimal("8"), is_fixed_call_price=True)
    res1.stop_renewal()
    assert (await get_users_inflight_points(redis, ["u_rec"]))["u_rec"] == Decimal("8.00000000")
    with pytest.raises(HTTPException) as exc:
        await reserve_inflight(pool, redis, request_id="req_r2", user=snap, estimate_points=Decimal("3"), is_fixed_call_price=True)
    assert exc.value.status_code == 402

    job = SettlementJob(request_id="req_r1", user_id="u_rec", key_name="k", requested_model="m", actual_model="m", used_fallback=False, endpoint_type="chat", status="settled", billing_mode="per_call", call_points="8", units=1)
    sq = SettlementQueue(pool, redis, worker_count=1, max_retries=0, key_prefix="llm:test_rec")
    await redis.lpush(sq.processing_key, job.to_json())
    assert await sq.recover_inflight() == 1
    sq.start()
    try:
        await sq.flush(timeout_sec=5.0)
    finally:
        await sq.shutdown(timeout_sec=5.0)
    assert (await get_users_inflight_points(redis, ["u_rec"]))["u_rec"] == Decimal("0") and await _balance(pool, "u_rec") == Decimal("2.00000000")
    assert await redis.keys("llm:quota:day:*") == []

    with pytest.raises(HTTPException) as exc_day:
        await reserve_inflight(pool, redis, request_id="req_day", user=snap, estimate_points=Decimal("2"), is_fixed_call_price=True)
    assert exc_day.value.status_code == 429

    orig_eval = redis.eval

    async def boom_eval(*args, **kwargs):
        raise ConnectionError("redis down")

    monkeypatch.setattr(redis, "eval", boom_eval)
    try:
        job_fb = SettlementJob(request_id="req_fb", user_id="u_rec", key_name="k", requested_model="m", actual_model="m", used_fallback=False, endpoint_type="chat", status="settled", billing_mode="per_call", call_points="1", units=1)
        await env_ctx["settlement_queue"].submit(job_fb)
    finally:
        monkeypatch.setattr(redis, "eval", orig_eval)
    assert await _balance(pool, "u_rec") == Decimal("1.00000000")


@pytest.mark.asyncio
async def test_admin_rpm_and_circuit_breaker(env_ctx: dict[str, Any]) -> None:
    pool, redis = env_ctx["pool"], env_ctx["redis"]
    await _insert_model(pool, "m_rpm", "https://rpm.test/v1", rpm_limit=1)
    await _insert_model(pool, "m_cb1", "https://cb1.test/v1")
    await _insert_model(pool, "m_cb2", "https://cb2.test/v1")
    await _insert_group(pool, "g_cb", "m_cb1", ["m_cb2"])
    api_key = await _create_user(pool, "u_ops", balance="100")
    cb1_hits = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal cb1_hits
        if "cb1.test" in str(req.url):
            cb1_hits += 1
            return httpx.Response(503, text="down")
        return httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}], "usage": {"prompt_tokens": 10, "completion_tokens": 5}})

    app = create_app()
    http_client = _attach_state(app, env_ctx, httpx.MockTransport(handler))
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8010") as client:
            h = await client.get("/health")
            assert h.status_code == 200 and h.json()["postgres"] == "ok" and h.json()["redis"] == "ok"
            assert (await client.post("/admin/api/users", json={"user_id": "u_adm", "initial_balance_points": "0", "tier": "basic"})).status_code == 201
            assert (await client.post("/admin/api/users", json={"user_id": "u_adm", "initial_balance_points": "0", "tier": "basic"})).status_code == 409
            payload = {"delta_points": "10.5", "idempotency_key": "op-1", "reason": "topup"}
            a1 = await client.post("/admin/api/users/u_adm/adjust-balance", json=payload)
            a2 = await client.post("/admin/api/users/u_adm/adjust-balance", json=payload)
            assert a1.status_code == 200 and not a1.json()["deduplicated"] and a2.status_code == 200 and a2.json()["deduplicated"] and a2.json()["item"]["balance_points"] == "10.5"

            hdr = {"Authorization": f"Bearer {api_key}"}
            assert (await client.post("/v1/chat/completions", headers=hdr, json={"model": "m_rpm", "messages": [{"role": "user", "content": "hi"}]})).status_code == 200
            assert (await client.post("/v1/chat/completions", headers=hdr, json={"model": "m_rpm", "messages": [{"role": "user", "content": "hi"}]})).status_code == 429
            for _ in range(3):
                await record_circuit_failure(redis, "m_cb1")
            r_cb = await client.post("/v1/chat/completions", headers=hdr, json={"model": "g_cb", "messages": [{"role": "user", "content": "hi"}]})
            assert r_cb.status_code == 200 and r_cb.headers["X-Actual-Model"] == "m_cb2" and r_cb.headers["X-Used-Fallback"] == "true" and cb1_hits == 0
        await env_ctx["settlement_queue"].flush()
    finally:
        await http_client.aclose()
