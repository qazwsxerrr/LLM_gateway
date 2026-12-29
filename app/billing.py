from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import tiktoken
from fastapi import HTTPException
from loguru import logger
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

MICRO_PER_POINT = 1000
_ENCODING = tiktoken.get_encoding("o200k_base")
_TOKEN_CHUNK_CHARS = 2048

INFLIGHT_TTL_MS = 15 * 60 * 1000
INFLIGHT_RENEW_INTERVAL_SEC = 300.0

_WIN5M_LUA = """
local v = redis.call('INCRBY', KEYS[1], ARGV[1])
if redis.call('TTL', KEYS[1]) < 0 then
    redis.call('EXPIRE', KEYS[1], 300)
end
return v
"""

_RESERVE_INFLIGHT_LUA = """
local zkey = KEYS[1]
local hkey = KEYS[2]
local now_ms = tonumber(ARGV[1])
local expire_at_ms = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])
local req_id = ARGV[4]
local amount = tonumber(ARGV[5])
local balance = tonumber(ARGV[6])
local require_full = tonumber(ARGV[7])

local expired = redis.call('ZRANGEBYSCORE', zkey, '-inf', now_ms)
if #expired > 0 then
    for i = 1, #expired, 100 do
        local last = math.min(i + 99, #expired)
        redis.call('ZREM', zkey, unpack(expired, i, last))
        redis.call('HDEL', hkey, unpack(expired, i, last))
    end
end

local count = redis.call('ZCARD', zkey)
local sum = 0
if count == 0 then
    redis.call('DEL', hkey)
else
    local vals = redis.call('HVALS', hkey)
    for _, v in ipairs(vals) do
        sum = sum + (tonumber(v) or 0)
    end
end

if require_full == 1 then
    if (balance - sum) < amount then
        return {0, sum, count}
    end
else
    if count > 0 and (balance - sum) < amount then
        return {0, sum, count}
    end
end

if amount > 0 then
    redis.call('ZADD', zkey, expire_at_ms, req_id)
    redis.call('HSET', hkey, req_id, amount)
    redis.call('PEXPIRE', zkey, ttl_ms)
    redis.call('PEXPIRE', hkey, ttl_ms)
end

return {1, sum, count}
"""

_RENEW_INFLIGHT_LUA = """
local zkey = KEYS[1]
local hkey = KEYS[2]
local now_ms = tonumber(ARGV[1])
local new_expire_at_ms = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])
local req_id = ARGV[4]

local score = redis.call('ZSCORE', zkey, req_id)
if not score then
    redis.call('HDEL', hkey, req_id)
    return 0
end
if tonumber(score) <= now_ms then
    redis.call('ZREM', zkey, req_id)
    redis.call('HDEL', hkey, req_id)
    return 0
end
redis.call('ZADD', zkey, 'XX', new_expire_at_ms, req_id)
redis.call('PEXPIRE', zkey, ttl_ms)
redis.call('PEXPIRE', hkey, ttl_ms)
return 1
"""

_RELEASE_INFLIGHT_LUA = """
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[1])
return 1
"""

_SUM_INFLIGHT_LUA = """
local zkey = KEYS[1]
local hkey = KEYS[2]
local now_ms = tonumber(ARGV[1])

local expired = redis.call('ZRANGEBYSCORE', zkey, '-inf', now_ms)
if #expired > 0 then
    for i = 1, #expired, 100 do
        local last = math.min(i + 99, #expired)
        redis.call('ZREM', zkey, unpack(expired, i, last))
        redis.call('HDEL', hkey, unpack(expired, i, last))
    end
end

if redis.call('ZCARD', zkey) == 0 then
    redis.call('DEL', hkey)
    return 0
end

local vals = redis.call('HVALS', hkey)
local sum = 0
for _, v in ipairs(vals) do
    sum = sum + (tonumber(v) or 0)
end
return sum
"""


def _inflight_zkey(user_id: str) -> str:
    return f"llm:inflight:z:{user_id}"


def _inflight_hkey(user_id: str) -> str:
    return f"llm:inflight:h:{user_id}"


def today_local_start(now: datetime | None = None) -> datetime:
    dt = (now or datetime.now()).astimezone()
    return dt.replace(hour=0, minute=0, second=0, microsecond=0)


def today_ymd(now: datetime | None = None) -> str:
    return (now or datetime.now()).strftime("%Y%m%d")


def micro_to_points(micro: int) -> float:
    return round(int(micro) / 1000.0, 3)


def points_to_micro(points: float) -> int:
    return int(round(float(points) * 1000))


def count_text_tokens(text: str) -> int:
    if not text:
        return 0
    total = 0
    for i in range(0, len(text), _TOKEN_CHUNK_CHARS):
        total += len(_ENCODING.encode(text[i : i + _TOKEN_CHUNK_CHARS], disallowed_special=()))
    return total


def calc_token_cost_micro(
    prompt_tokens: int,
    completion_tokens: int,
    input_points_per_1m: int,
    output_points_per_1m: int,
    cached_tokens: int = 0,
    cache_points_per_1m: int = 0,
    cache_write_tokens: int = 0,
    cache_write_points_per_1m: int = 0,
) -> int:
    p_tok = max(0, int(prompt_tokens))
    c_read = min(p_tok, max(0, int(cached_tokens)))
    c_write = min(max(0, p_tok - c_read), max(0, int(cache_write_tokens)))
    p_miss = max(0, p_tok - c_read - c_write)
    cw_rate = (
        int(cache_write_points_per_1m)
        if int(cache_write_points_per_1m) > 0
        else int(input_points_per_1m)
    )
    numer = (
        p_miss * int(input_points_per_1m)
        + c_read * int(cache_points_per_1m)
        + c_write * cw_rate
        + max(0, int(completion_tokens)) * int(output_points_per_1m)
    )
    return (numer + 999) // 1000 if numer > 0 else 0


def calc_call_cost_micro(units: int, call_price_micro: int) -> int:
    return max(1, int(units)) * int(call_price_micro)


def extract_units(payload: dict[str, Any]) -> int:
    raw_n = payload.get("n")
    if raw_n is None:
        return 1
    try:
        return max(1, int(raw_n))
    except (TypeError, ValueError):
        return 1


def extract_max_output_tokens(payload: dict[str, Any], default_max_tokens: int) -> int:
    gen_camel = payload.get("generationConfig")
    gen_snake = payload.get("generation_config")
    candidates = (
        payload.get("max_tokens"),
        payload.get("max_completion_tokens"),
        payload.get("max_output_tokens"),
        gen_camel.get("maxOutputTokens") if isinstance(gen_camel, dict) else None,
        gen_snake.get("max_output_tokens") if isinstance(gen_snake, dict) else None,
    )
    for raw in candidates:
        if raw is None or isinstance(raw, bool):
            continue
        try:
            val = int(raw)
        except (TypeError, ValueError):
            continue
        if val > 0:
            return val
    return max(1, int(default_max_tokens or 2048))


def estimate_candidate_inflight_micro(
    model_cfg: dict[str, Any],
    payload: dict[str, Any],
    raw_body_len: int,
) -> tuple[int, int]:
    units = extract_units(payload)
    if model_cfg["billing_mode"] == "per_call":
        return calc_call_cost_micro(units, int(model_cfg["call_price_micro"])), units

    in_rate = int(model_cfg["input_points_per_1m"])
    out_rate = int(model_cfg["output_points_per_1m"])
    if in_rate == 0 and out_rate == 0:
        return 0, units

    est_input = max(1, int(raw_body_len) // 4)
    if model_cfg["endpoint_type"] in ("embeddings", "rerank"):
        est_output = 0
    else:
        est_output = extract_max_output_tokens(
            payload, int(model_cfg.get("default_max_tokens") or 2048)
        )

    return calc_token_cost_micro(est_input, est_output, in_rate, out_rate), units


def estimate_fallback_prompt_tokens(
    endpoint_type: str,
    payload: dict[str, Any],
    raw_body_len: int,
) -> int:
    total = 0
    if endpoint_type == "chat":
        messages = payload.get("messages")
        if isinstance(messages, list):
            for msg in messages:
                if not isinstance(msg, dict):
                    continue
                for str_key in ("role", "name", "tool_call_id", "reasoning_content"):
                    val = msg.get(str_key)
                    if isinstance(val, str) and val:
                        total += count_text_tokens(val)
                content = msg.get("content")
                if isinstance(content, str):
                    total += count_text_tokens(content)
                elif isinstance(content, list):
                    for part in content:
                        if isinstance(part, dict):
                            ptype = part.get("type")
                            if ptype in ("text", "input_text", "output_text"):
                                total += count_text_tokens(str(part.get("text") or ""))
                            else:
                                total += 256
                        elif isinstance(part, str):
                            total += count_text_tokens(part)
                for json_key in ("tool_calls", "function_call"):
                    val = msg.get(json_key)
                    if val:
                        total += count_text_tokens(json.dumps(val, ensure_ascii=False))
            total += len(messages) * 3

        tools = payload.get("tools")
        if tools:
            total += count_text_tokens(json.dumps(tools, ensure_ascii=False))
            if isinstance(tools, list):
                total += len(tools) * 8
        for top_key in ("functions", "response_format"):
            val = payload.get(top_key)
            if val:
                total += count_text_tokens(json.dumps(val, ensure_ascii=False))
    elif endpoint_type == "embeddings":
        inp = payload.get("input")
        if isinstance(inp, str):
            total += count_text_tokens(inp)
        elif isinstance(inp, list):
            for item in inp:
                if isinstance(item, str):
                    total += count_text_tokens(item)
                elif isinstance(item, list):
                    total += len(item)
                elif isinstance(item, dict):
                    total += count_text_tokens(json.dumps(item, ensure_ascii=False))
    elif endpoint_type == "rerank":
        total += count_text_tokens(str(payload.get("query") or ""))
        for doc in payload.get("documents") or []:
            if isinstance(doc, str):
                total += count_text_tokens(doc)
            elif isinstance(doc, dict):
                text = doc.get("text")
                total += count_text_tokens(
                    text if isinstance(text, str) else json.dumps(doc, ensure_ascii=False)
                )
    else:
        return max(1, int(raw_body_len) // 4)

    if total > 0:
        return total
    return max(1, int(raw_body_len) // 4) if (payload or raw_body_len > 0) else 0


@dataclass
class InflightReservation:
    redis: Any
    user_id: str
    request_id: str
    estimate_micro: int
    ttl_ms: int = INFLIGHT_TTL_MS
    renew_interval_sec: float = INFLIGHT_RENEW_INTERVAL_SEC
    _renew_task: asyncio.Task[None] | None = field(default=None, init=False, repr=False)
    _handed_off: bool = field(default=False, init=False, repr=False)
    _released: bool = field(default=False, init=False, repr=False)

    def start_renewal(self) -> None:
        if (
            self.estimate_micro <= 0
            or self._released
            or self._handed_off
            or self._renew_task is not None
        ):
            return
        self._renew_task = asyncio.create_task(self._renew_loop())

    async def _renew_loop(self) -> None:
        try:
            while not self._released and not self._handed_off:
                await asyncio.sleep(self.renew_interval_sec)
                if self._released or self._handed_off:
                    break
                now_ms = int(time.time() * 1000)
                ok = await self.redis.eval(
                    _RENEW_INFLIGHT_LUA,
                    2,
                    _inflight_zkey(self.user_id),
                    _inflight_hkey(self.user_id),
                    now_ms,
                    now_ms + self.ttl_ms,
                    self.ttl_ms,
                    self.request_id,
                )
                if not ok:
                    break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "Inflight reservation renewal failed user={} request_id={}: {}",
                self.user_id,
                self.request_id,
                exc,
            )

    def stop_renewal(self) -> None:
        task = self._renew_task
        self._renew_task = None
        if task is not None and not task.done():
            task.cancel()

    def handoff_to_worker(self) -> None:
        self._handed_off = True
        self.stop_renewal()

    async def release(self) -> None:
        self.stop_renewal()
        if self._released:
            return
        if self.estimate_micro > 0:
            await self.redis.eval(
                _RELEASE_INFLIGHT_LUA,
                2,
                _inflight_zkey(self.user_id),
                _inflight_hkey(self.user_id),
                self.request_id,
            )
        self._released = True

    async def close_if_not_handed_off(self) -> None:
        if not self._handed_off:
            await self.release()


async def get_users_inflight_micro(redis: Any, user_ids: list[str]) -> dict[str, int]:
    if not user_ids:
        return {}
    now_ms = int(time.time() * 1000)
    pipe = redis.pipeline(transaction=False)
    for uid in user_ids:
        pipe.eval(_SUM_INFLIGHT_LUA, 2, _inflight_zkey(uid), _inflight_hkey(uid), now_ms)
    results = await pipe.execute()
    return {uid: max(0, int(val or 0)) for uid, val in zip(user_ids, results)}


async def ensure_today_used_micro(
    pool: AsyncConnectionPool,
    redis: Any,
    user_id: str,
) -> int:
    day_key = f"llm:quota:day:{user_id}:{today_ymd()}"
    cached = await redis.get(day_key)
    if cached is not None:
        return max(0, int(cached))

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT COALESCE(SUM(cost_micro), 0)::BIGINT AS s
                FROM llm_usage_log
                WHERE user_id = %s AND status = 'settled' AND created_at >= %s
                """,
                (user_id, today_local_start()),
            )
            row = await cur.fetchone()
    val = max(0, int(row["s"])) if row is not None else 0
    was_set = await redis.set(day_key, str(val), nx=True, ex=172800)
    if not was_set:
        latest = await redis.get(day_key)
        if latest is not None:
            return max(0, int(latest))
    return val


async def reserve_inflight(
    pool: AsyncConnectionPool,
    redis: Any,
    *,
    request_id: str,
    user: dict[str, Any],
    estimate_micro: int,
    is_fixed_call_price: bool,
) -> InflightReservation:
    user_id = str(user["user_id"])
    est = max(0, int(estimate_micro))

    if est > 0:
        balance_micro = int(user["balance_micro"])
        daily_limit = int(user["daily_limit_micro"])

        if balance_micro <= 0:
            raise HTTPException(status_code=402, detail="Insufficient points balance")
        if is_fixed_call_price and balance_micro < est:
            raise HTTPException(status_code=402, detail="Insufficient points balance")

        today_used = await ensure_today_used_micro(pool, redis, user_id)
        if daily_limit > 0 and (
            today_used >= daily_limit
            or (is_fixed_call_price and today_used + est > daily_limit)
        ):
            raise HTTPException(status_code=429, detail="Daily points limit exceeded")

        now_ms = int(time.time() * 1000)
        res = await redis.eval(
            _RESERVE_INFLIGHT_LUA,
            2,
            _inflight_zkey(user_id),
            _inflight_hkey(user_id),
            now_ms,
            now_ms + INFLIGHT_TTL_MS,
            INFLIGHT_TTL_MS,
            request_id,
            est,
            balance_micro,
            1 if is_fixed_call_price else 0,
        )
        allowed = int(res[0]) == 1
        prior_sum = int(res[1])
        prior_count = int(res[2])

        if not allowed:
            raise HTTPException(
                status_code=402,
                detail="Insufficient points balance (in-flight reserved)",
            )

        if daily_limit > 0 and prior_count > 0 and (today_used + prior_sum + est > daily_limit):
            await redis.eval(
                _RELEASE_INFLIGHT_LUA,
                2,
                _inflight_zkey(user_id),
                _inflight_hkey(user_id),
                request_id,
            )
            raise HTTPException(status_code=429, detail="Daily points limit exceeded")

    reservation = InflightReservation(
        redis=redis,
        user_id=user_id,
        request_id=request_id,
        estimate_micro=est,
    )
    if est > 0:
        reservation.start_renewal()
    return reservation


@dataclass(slots=True)
class SettlementJob:
    request_id: str
    user_id: str
    key_name: str
    requested_model: str
    actual_model: str
    used_fallback: bool
    endpoint_type: str
    status: str  # "settled" | "failed"
    actual_model_cfg: dict[str, Any] | None = None
    prompt_tokens: int = 0
    cached_tokens: int = 0
    cache_write_tokens: int = 0
    completion_tokens: int = 0
    usage_source: str = "upstream"
    units: int = 1
    http_status: int | None = None
    latency_ms: float = 0.0
    error_msg: str | None = None
    reservation: InflightReservation | None = None


async def apply_settlement_job(
    pool: AsyncConnectionPool,
    redis: Any,
    job: SettlementJob,
) -> int:
    try:
        if job.status == "failed":
            async with pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        INSERT INTO llm_usage_log (
                            request_id, user_id, key_name, requested_model, actual_model, used_fallback,
                            endpoint_type, prompt_tokens, cached_tokens, cache_write_tokens, completion_tokens,
                            usage_source, cost_micro, status, http_status, latency_ms, error_msg
                        ) VALUES (
                            %s, %s, %s, %s, %s, %s,
                            %s, 0, 0, 0, 0,
                            %s, 0, 'failed', %s, %s, %s
                        )
                        ON CONFLICT (request_id) DO NOTHING
                        """,
                        (
                            job.request_id,
                            job.user_id,
                            job.key_name,
                            job.requested_model,
                            job.actual_model,
                            bool(job.used_fallback),
                            job.endpoint_type,
                            job.usage_source,
                            int(job.http_status) if job.http_status is not None else None,
                            round(float(job.latency_ms), 2),
                            (job.error_msg or "")[:1000] if job.error_msg else None,
                        ),
                    )
                await conn.commit()
            return 0

        cfg = job.actual_model_cfg
        if cfg is None:
            raise ValueError("SettlementJob(status='settled') requires actual_model_cfg")

        p_tok = max(0, int(job.prompt_tokens))
        c_read = min(p_tok, max(0, int(job.cached_tokens)))
        c_write = min(max(0, p_tok - c_read), max(0, int(job.cache_write_tokens)))
        c_tok = max(0, int(job.completion_tokens))

        if cfg["billing_mode"] == "per_call":
            cost_micro = calc_call_cost_micro(job.units, int(cfg["call_price_micro"]))
        else:
            cost_micro = calc_token_cost_micro(
                p_tok,
                c_tok,
                int(cfg["input_points_per_1m"]),
                int(cfg["output_points_per_1m"]),
                cached_tokens=c_read,
                cache_points_per_1m=int(cfg.get("cache_points_per_1m") or 0),
                cache_write_tokens=c_write,
                cache_write_points_per_1m=int(cfg.get("cache_write_points_per_1m") or 0),
            )

        alert_threshold = 0
        async with pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    INSERT INTO llm_usage_log (
                        request_id, user_id, key_name, requested_model, actual_model, used_fallback,
                        endpoint_type, prompt_tokens, cached_tokens, cache_write_tokens, completion_tokens,
                        usage_source, cost_micro, status, http_status, latency_ms, error_msg
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s,
                        %s, %s, 'settled', %s, %s, %s
                    )
                    ON CONFLICT (request_id) DO NOTHING
                    RETURNING request_id
                    """,
                    (
                        job.request_id,
                        job.user_id,
                        job.key_name,
                        job.requested_model,
                        cfg["model_name"],
                        bool(job.used_fallback),
                        job.endpoint_type,
                        p_tok,
                        c_read,
                        c_write,
                        c_tok,
                        job.usage_source,
                        cost_micro,
                        int(job.http_status) if job.http_status is not None else 200,
                        round(float(job.latency_ms), 2),
                        (job.error_msg or "")[:1000] if job.error_msg else None,
                    ),
                )
                if await cur.fetchone() is None:
                    await conn.commit()
                    return 0

                await cur.execute(
                    """
                    UPDATE llm_user_account
                    SET balance_micro = balance_micro - %s,
                        updated_at = NOW()
                    WHERE user_id = %s
                    RETURNING balance_micro, alert_5m_tokens
                    """,
                    (cost_micro, job.user_id),
                )
                acc_row = await cur.fetchone()
                if acc_row is not None:
                    alert_threshold = int(acc_row["alert_5m_tokens"])
            await conn.commit()

        if cost_micro > 0:
            day_key = f"llm:quota:day:{job.user_id}:{today_ymd()}"
            if await redis.exists(day_key):
                await redis.incrby(day_key, cost_micro)
                await redis.expire(day_key, 172800)
            else:
                await ensure_today_used_micro(pool, redis, job.user_id)

        total_tokens = p_tok + c_tok
        if total_tokens > 0:
            win_key = f"llm:win5m:{job.user_id}"
            win_tokens = int(await redis.eval(_WIN5M_LUA, 1, win_key, total_tokens))
            if alert_threshold > 0 and win_tokens > alert_threshold:
                cd_key = f"llm:alert_cd:{job.user_id}"
                if await redis.set(cd_key, "1", nx=True, ex=300):
                    logger.warning(
                        "5m token anomaly alert: user={} window_tokens={} threshold={} model={}",
                        job.user_id,
                        win_tokens,
                        alert_threshold,
                        cfg["model_name"],
                    )
                    async with pool.connection() as conn:
                        async with conn.cursor() as cur:
                            await cur.execute(
                                """
                                INSERT INTO llm_anomaly_alert (
                                    user_id, window_tokens, threshold_tokens, latest_model
                                ) VALUES (%s, %s, %s, %s)
                                """,
                                (
                                    job.user_id,
                                    win_tokens,
                                    alert_threshold,
                                    cfg["model_name"],
                                ),
                            )
                        await conn.commit()

        return cost_micro
    finally:
        if job.reservation is not None:
            await job.reservation.release()


class SettlementQueue:
    def __init__(
        self,
        pool: AsyncConnectionPool,
        redis: Any,
        *,
        worker_count: int = 4,
        maxsize: int = 2048,
    ) -> None:
        self.pool = pool
        self.redis = redis
        self.worker_count = max(1, int(worker_count))
        self._queue: asyncio.Queue[SettlementJob] = asyncio.Queue(maxsize=max(1, int(maxsize)))
        self._workers: list[asyncio.Task[None]] = []

    def start(self) -> None:
        if self._workers:
            return
        for idx in range(self.worker_count):
            self._workers.append(asyncio.create_task(self._worker(idx)))

    async def _worker(self, idx: int) -> None:
        while True:
            job = await self._queue.get()
            try:
                await apply_settlement_job(self.pool, self.redis, job)
            except Exception:
                logger.exception(
                    "Settlement worker {} failed request_id={} user_id={} status={}",
                    idx,
                    job.request_id,
                    job.user_id,
                    job.status,
                )
            finally:
                self._queue.task_done()

    async def submit(self, job: SettlementJob) -> None:
        if job.reservation is not None:
            job.reservation.handoff_to_worker()
        try:
            self._queue.put_nowait(job)
        except asyncio.QueueFull:
            await self._queue.put(job)

    async def flush(self) -> None:
        await self._queue.join()

    async def shutdown(self) -> None:
        await self._queue.join()
        for task in self._workers:
            task.cancel()
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()


async def cleanup_old_channel_logs(pool: AsyncConnectionPool, retention_days: int = 30) -> int:
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                DELETE FROM llm_channel_log
                WHERE created_at < NOW() - (%s * INTERVAL '1 day')
                """,
                (max(1, int(retention_days)),),
            )
            deleted = cur.rowcount or 0
        await conn.commit()

    if deleted > 0:
        logger.info("Cleaned up {} old channel log records (>{}d)", deleted, retention_days)
    return deleted
