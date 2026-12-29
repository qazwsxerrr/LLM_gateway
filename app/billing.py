from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_HALF_UP
from typing import Any

import tiktoken
from fastapi import HTTPException
from loguru import logger
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

POINTS_QUANT = Decimal("0.00000001")
REDIS_SCALE = Decimal("100000000")
LUA_MAX_SAFE_INT = (1 << 53) - 1

_ENCODING = tiktoken.get_encoding("o200k_base")
_TOKEN_CHUNK_CHARS = 2048

INFLIGHT_TTL_MS = 15 * 60 * 1000
INFLIGHT_RENEW_INTERVAL_SEC = 300.0
_BALANCE_VERSION_RETRY_LIMIT = 3

# Atomic 5-minute sliding window using five 1-minute buckets
_WIN5M_SLIDING_LUA = """
local delta = tonumber(ARGV[1])
local ttl_sec = tonumber(ARGV[2])
if delta > 0 then
    redis.call('INCRBY', KEYS[1], delta)
    redis.call('EXPIRE', KEYS[1], ttl_sec)
end
local total = 0
for i = 1, #KEYS do
    total = total + (tonumber(redis.call('GET', KEYS[i])) or 0)
end
return total
"""

# Atomic daily quota increment (only when cache key exists; else Python backfills from PG)
_INCR_DAY_QUOTA_LUA = """
if redis.call('EXISTS', KEYS[1]) == 1 then
    local v = redis.call('INCRBY', KEYS[1], ARGV[1])
    redis.call('EXPIRE', KEYS[1], ARGV[2])
    return v
end
return -1
"""

# Atomic reserve / adjust inflight reservation with balance version guard
# Return codes: {1, other_sum, other_count} ok | {0, ...} low balance | {-2, ...} daily limit | {-3, 0, 0} stale ver
_UPSERT_INFLIGHT_LUA = """
local zkey = KEYS[1]
local hkey = KEYS[2]
local vkey = KEYS[3]
local now_ms = tonumber(ARGV[1])
local expire_at_ms = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])
local req_id = ARGV[4]
local new_amount = tonumber(ARGV[5])
local balance = tonumber(ARGV[6])
local daily_limit = tonumber(ARGV[7])
local today_used = tonumber(ARGV[8])
local require_full = tonumber(ARGV[9])
local expected_ver = ARGV[10]

local cur_ver = redis.call('GET', vkey)
if not cur_ver then
    cur_ver = '0'
end
if cur_ver ~= expected_ver then
    return {-3, 0, 0}
end

local expired = redis.call('ZRANGEBYSCORE', zkey, '-inf', now_ms)
if #expired > 0 then
    for i = 1, #expired, 100 do
        local last = math.min(i + 99, #expired)
        redis.call('ZREM', zkey, unpack(expired, i, last))
        redis.call('HDEL', hkey, unpack(expired, i, last))
    end
end

local other_count = 0
local other_sum = 0
local entries = redis.call('HGETALL', hkey)
for i = 1, #entries, 2 do
    if entries[i] ~= req_id then
        other_count = other_count + 1
        other_sum = other_sum + (tonumber(entries[i + 1]) or 0)
    end
end

if other_count == 0 and not redis.call('HGET', hkey, req_id) then
    if redis.call('ZCARD', zkey) == 0 then
        redis.call('DEL', hkey)
    end
end

if new_amount > 0 then
    if require_full == 1 then
        if (balance - other_sum) < new_amount then
            return {0, other_sum, other_count}
        end
        if daily_limit > 0 and (today_used + other_sum + new_amount) > daily_limit then
            return {-2, other_sum, other_count}
        end
    else
        if other_count > 0 and (balance - other_sum) < new_amount then
            return {0, other_sum, other_count}
        end
        if daily_limit > 0 and other_count > 0 and (today_used + other_sum + new_amount) > daily_limit then
            return {-2, other_sum, other_count}
        end
    end
    redis.call('ZADD', zkey, expire_at_ms, req_id)
    redis.call('HSET', hkey, req_id, new_amount)
    redis.call('PEXPIRE', zkey, ttl_ms)
    redis.call('PEXPIRE', hkey, ttl_ms)
else
    redis.call('ZREM', zkey, req_id)
    redis.call('HDEL', hkey, req_id)
end

return {1, other_sum, other_count}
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


def _bal_ver_key(user_id: str) -> str:
    return f"llm:bal_ver:{user_id}"


def _day_quota_key(user_id: str, ymd: str) -> str:
    return f"llm:quota:day:{user_id}:{ymd}"


def _win5m_keys(user_id: str, now: datetime | None = None) -> list[str]:
    base = now or datetime.now()
    return [
        f"llm:win5m:{user_id}:{(base - timedelta(minutes=i)).strftime('%Y%m%d%H%M')}"
        for i in range(5)
    ]


def today_local_start(now: datetime | None = None) -> datetime:
    dt = (now or datetime.now()).astimezone()
    return dt.replace(hour=0, minute=0, second=0, microsecond=0)


def today_ymd(now: datetime | None = None) -> str:
    return (now or datetime.now()).strftime("%Y%m%d")


def to_decimal_points(val: Any) -> Decimal:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"Invalid points value: {val!r}")
    if isinstance(val, Decimal):
        dec = val
    else:
        raw = str(val).strip()
        if not raw:
            raise ValueError("Points value cannot be empty")
        try:
            dec = Decimal(raw)
        except InvalidOperation as exc:
            raise ValueError(f"Invalid points value: {val!r}") from exc
    if not dec.is_finite():
        raise ValueError(f"Points value must be finite: {val!r}")
    return dec


def quantize_points(val: Decimal, rounding: str = ROUND_HALF_UP) -> Decimal:
    q = val.quantize(POINTS_QUANT, rounding=rounding)
    return Decimal("0.00000000") if q == 0 else q


def format_points_str(val: Any) -> str:
    dec = to_decimal_points(val)
    q = quantize_points(dec, rounding=ROUND_HALF_UP)
    if q == 0:
        return "0"
    text = f"{q:.8f}".rstrip("0").rstrip(".")
    return "0" if text in ("", "-0") else text


# Internal Redis integer adapter (never exposed in DB / API / UI)
def _points_to_redis_int(val: Decimal) -> int:
    scaled = (val * REDIS_SCALE).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    num = int(scaled)
    if abs(num) > LUA_MAX_SAFE_INT:
        raise ValueError(f"Points value exceeds Redis Lua safe integer range: {val}")
    return num


def _redis_int_to_points(raw: Any) -> Decimal:
    if raw is None or raw == "":
        return Decimal("0.00000000")
    return quantize_points(Decimal(int(raw)) / REDIS_SCALE, rounding=ROUND_HALF_UP)


async def release_inflight_by_id(redis: Any, user_id: str, request_id: str) -> None:
    await redis.eval(
        _RELEASE_INFLIGHT_LUA,
        2,
        _inflight_zkey(user_id),
        _inflight_hkey(user_id),
        request_id,
    )


async def bump_balance_version(redis: Any, user_id: str) -> None:
    await redis.incr(_bal_ver_key(user_id))


def count_text_tokens(text: str) -> int:
    if not text:
        return 0
    total = 0
    for i in range(0, len(text), _TOKEN_CHUNK_CHARS):
        total += len(_ENCODING.encode(text[i : i + _TOKEN_CHUNK_CHARS], disallowed_special=()))
    return total


def calc_token_cost_points(
    prompt_tokens: int,
    completion_tokens: int,
    input_points_per_1m: Any,
    output_points_per_1m: Any,
    cached_tokens: int = 0,
    cache_points_per_1m: Any = 0,
    cache_write_tokens: int = 0,
    cache_write_points_per_1m: Any = 0,
) -> Decimal:
    p_tok = max(0, int(prompt_tokens))
    c_read = min(p_tok, max(0, int(cached_tokens)))
    c_write = min(max(0, p_tok - c_read), max(0, int(cache_write_tokens)))
    p_miss = max(0, p_tok - c_read - c_write)
    c_tok = max(0, int(completion_tokens))

    in_rate = to_decimal_points(input_points_per_1m)
    out_rate = to_decimal_points(output_points_per_1m)
    cr_rate = to_decimal_points(cache_points_per_1m)
    cw_rate = to_decimal_points(cache_write_points_per_1m)
    eff_cw_rate = cw_rate if cw_rate > 0 else in_rate

    raw = (
        Decimal(p_miss) * in_rate
        + Decimal(c_read) * cr_rate
        + Decimal(c_write) * eff_cw_rate
        + Decimal(c_tok) * out_rate
    ) / Decimal("1000000")
    return quantize_points(raw, rounding=ROUND_HALF_UP)


def calc_call_cost_points(units: int, call_points: Any) -> Decimal:
    return quantize_points(
        Decimal(max(1, int(units))) * to_decimal_points(call_points),
        rounding=ROUND_HALF_UP,
    )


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


def estimate_candidate_inflight_points(
    model_cfg: dict[str, Any],
    payload: dict[str, Any],
    raw_body_len: int,
) -> tuple[Decimal, int]:
    units = extract_units(payload)
    if model_cfg["billing_mode"] == "per_call":
        return calc_call_cost_points(units, model_cfg["call_points"]), units

    in_rate = to_decimal_points(model_cfg["input_points_per_1m"])
    out_rate = to_decimal_points(model_cfg["output_points_per_1m"])
    cr_rate = to_decimal_points(model_cfg.get("cache_points_per_1m") or 0)
    cw_rate = to_decimal_points(model_cfg.get("cache_write_points_per_1m") or 0)
    worst_in_rate = max(in_rate, cr_rate, cw_rate)
    if worst_in_rate == 0 and out_rate == 0:
        return Decimal("0"), units

    est_input = max(1, int(raw_body_len) // 4)
    if model_cfg["endpoint_type"] in ("embeddings", "rerank"):
        est_output = 0
    else:
        est_output = (
            extract_max_output_tokens(payload, int(model_cfg.get("default_max_tokens") or 2048))
            * units
        )

    raw = (Decimal(est_input) * worst_in_rate + Decimal(est_output) * out_rate) / Decimal(
        "1000000"
    )
    return quantize_points(raw, rounding=ROUND_CEILING), units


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
    estimate_points: Decimal
    ttl_ms: int = INFLIGHT_TTL_MS
    renew_interval_sec: float = INFLIGHT_RENEW_INTERVAL_SEC
    _renew_task: asyncio.Task[None] | None = field(default=None, init=False, repr=False)
    _handed_off: bool = field(default=False, init=False, repr=False)
    _released: bool = field(default=False, init=False, repr=False)

    def start_renewal(self) -> None:
        if (
            self.estimate_points <= 0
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
        if self.estimate_points > 0:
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


async def get_users_inflight_points(redis: Any, user_ids: list[str]) -> dict[str, Decimal]:
    if not user_ids:
        return {}
    now_ms = int(time.time() * 1000)
    pipe = redis.pipeline(transaction=False)
    for uid in user_ids:
        pipe.eval(_SUM_INFLIGHT_LUA, 2, _inflight_zkey(uid), _inflight_hkey(uid), now_ms)
    results = await pipe.execute()
    return {
        uid: max(Decimal("0"), _redis_int_to_points(val))
        for uid, val in zip(user_ids, results)
    }


async def ensure_today_used_points(
    pool: AsyncConnectionPool,
    redis: Any,
    user_id: str,
) -> Decimal:
    day_key = _day_quota_key(user_id, today_ymd())
    cached = await redis.get(day_key)
    if cached is not None:
        return max(Decimal("0"), _redis_int_to_points(cached))

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT COALESCE(SUM(cost_points), 0) AS s
                FROM llm_usage_log
                WHERE user_id = %s AND status = 'settled' AND created_at >= %s
                """,
                (user_id, today_local_start()),
            )
            row = await cur.fetchone()
    val = max(Decimal("0"), to_decimal_points(row["s"])) if row is not None else Decimal("0")
    val_int = _points_to_redis_int(val)
    was_set = await redis.set(day_key, str(val_int), nx=True, ex=172800)
    if not was_set:
        latest = await redis.get(day_key)
        if latest is not None:
            return max(Decimal("0"), _redis_int_to_points(latest))
    return val


async def record_day_quota_points(
    pool: AsyncConnectionPool,
    redis: Any,
    user_id: str,
    cost_points: Decimal,
) -> None:
    if cost_points <= 0:
        return
    day_key = _day_quota_key(user_id, today_ymd())
    delta_int = _points_to_redis_int(cost_points)
    res = int(await redis.eval(_INCR_DAY_QUOTA_LUA, 1, day_key, delta_int, 172800))
    if res < 0:
        await ensure_today_used_points(pool, redis, user_id)


async def _fetch_fresh_account_limits(
    pool: AsyncConnectionPool,
    user_id: str,
) -> tuple[Decimal, Decimal]:
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT balance_points, daily_limit_points
                FROM llm_user_account
                WHERE user_id = %s
                """,
                (user_id,),
            )
            row = await cur.fetchone()
    if row is None:
        raise HTTPException(status_code=403, detail="User account not found")
    return (
        to_decimal_points(row["balance_points"]),
        to_decimal_points(row["daily_limit_points"]),
    )


async def _apply_inflight_budget(
    pool: AsyncConnectionPool,
    redis: Any,
    *,
    user_id: str,
    request_id: str,
    required_points: Decimal,
    is_fixed_call_price: bool,
) -> Decimal:
    est = max(Decimal("0"), quantize_points(required_points, rounding=ROUND_CEILING))
    if est <= 0:
        return Decimal("0")

    for _attempt in range(_BALANCE_VERSION_RETRY_LIMIT):
        expected_ver = await redis.get(_bal_ver_key(user_id)) or "0"
        balance_pts, daily_limit_pts = await _fetch_fresh_account_limits(pool, user_id)

        if balance_pts <= 0:
            raise HTTPException(status_code=402, detail="Insufficient points balance")
        if is_fixed_call_price and balance_pts < est:
            raise HTTPException(status_code=402, detail="Insufficient points balance")

        today_used_pts = await ensure_today_used_points(pool, redis, user_id)
        if daily_limit_pts > 0 and (
            today_used_pts >= daily_limit_pts
            or (is_fixed_call_price and today_used_pts + est > daily_limit_pts)
        ):
            raise HTTPException(status_code=429, detail="Daily points limit exceeded")

        est_int = _points_to_redis_int(est)
        bal_int = _points_to_redis_int(balance_pts)
        lim_int = _points_to_redis_int(daily_limit_pts) if daily_limit_pts > 0 else 0
        used_int = _points_to_redis_int(today_used_pts)
        now_ms = int(time.time() * 1000)

        res = await redis.eval(
            _UPSERT_INFLIGHT_LUA,
            3,
            _inflight_zkey(user_id),
            _inflight_hkey(user_id),
            _bal_ver_key(user_id),
            now_ms,
            now_ms + INFLIGHT_TTL_MS,
            INFLIGHT_TTL_MS,
            request_id,
            est_int,
            bal_int,
            lim_int,
            used_int,
            1 if is_fixed_call_price else 0,
            str(expected_ver),
        )
        code = int(res[0])
        if code == -3:
            continue
        if code == 0:
            raise HTTPException(
                status_code=402,
                detail="Insufficient points balance (in-flight reserved)",
            )
        if code == -2:
            raise HTTPException(status_code=429, detail="Daily points limit exceeded")
        return est

    raise HTTPException(status_code=503, detail="Concurrent balance update conflict, please retry")


async def reserve_inflight(
    pool: AsyncConnectionPool,
    redis: Any,
    *,
    request_id: str,
    user: dict[str, Any],
    estimate_points: Decimal,
    is_fixed_call_price: bool,
) -> InflightReservation:
    user_id = str(user["user_id"])
    reserved = await _apply_inflight_budget(
        pool,
        redis,
        user_id=user_id,
        request_id=request_id,
        required_points=estimate_points,
        is_fixed_call_price=is_fixed_call_price,
    )
    reservation = InflightReservation(
        redis=redis,
        user_id=user_id,
        request_id=request_id,
        estimate_points=reserved,
    )
    if reserved > 0:
        reservation.start_renewal()
    return reservation


async def ensure_candidate_budget(
    pool: AsyncConnectionPool,
    redis: Any,
    *,
    reservation: InflightReservation,
    user_id: str,
    required_points: Decimal,
    is_fixed_call_price: bool,
) -> None:
    reserved = await _apply_inflight_budget(
        pool,
        redis,
        user_id=user_id,
        request_id=reservation.request_id,
        required_points=required_points,
        is_fixed_call_price=is_fixed_call_price,
    )
    if reserved > reservation.estimate_points:
        reservation.estimate_points = reserved
        reservation.start_renewal()
    elif reserved > 0:
        reservation.estimate_points = reserved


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
    billing_mode: str = "per_token"
    input_points_per_1m: str = "0"
    output_points_per_1m: str = "0"
    cache_points_per_1m: str = "0"
    cache_write_points_per_1m: str = "0"
    call_points: str = "0"
    prompt_tokens: int = 0
    cached_tokens: int = 0
    cache_write_tokens: int = 0
    completion_tokens: int = 0
    usage_source: str = "upstream"
    units: int = 1
    http_status: int | None = None
    latency_ms: float = 0.0
    error_msg: str | None = None
    attempts: int = 0
    reservation: InflightReservation | None = None

    @classmethod
    def from_model_cfg(
        cls,
        *,
        request_id: str,
        user_id: str,
        key_name: str,
        requested_model: str,
        actual_model_cfg: dict[str, Any],
        used_fallback: bool,
        prompt_tokens: int,
        cached_tokens: int,
        cache_write_tokens: int,
        completion_tokens: int,
        usage_source: str,
        units: int,
        http_status: int | None,
        latency_ms: float,
        error_msg: str | None = None,
        reservation: InflightReservation | None = None,
    ) -> SettlementJob:
        return cls(
            request_id=request_id,
            user_id=user_id,
            key_name=key_name,
            requested_model=requested_model,
            actual_model=str(actual_model_cfg["model_name"]),
            used_fallback=used_fallback,
            endpoint_type=str(actual_model_cfg["endpoint_type"]),
            status="settled",
            billing_mode=str(actual_model_cfg["billing_mode"]),
            input_points_per_1m=format_points_str(actual_model_cfg.get("input_points_per_1m") or 0),
            output_points_per_1m=format_points_str(actual_model_cfg.get("output_points_per_1m") or 0),
            cache_points_per_1m=format_points_str(actual_model_cfg.get("cache_points_per_1m") or 0),
            cache_write_points_per_1m=format_points_str(
                actual_model_cfg.get("cache_write_points_per_1m") or 0
            ),
            call_points=format_points_str(actual_model_cfg.get("call_points") or 0),
            prompt_tokens=prompt_tokens,
            cached_tokens=cached_tokens,
            cache_write_tokens=cache_write_tokens,
            completion_tokens=completion_tokens,
            usage_source=usage_source,
            units=units,
            http_status=http_status,
            latency_ms=latency_ms,
            error_msg=error_msg,
            reservation=reservation,
        )

    def to_json(self) -> str:
        return json.dumps(
            {
                "request_id": self.request_id,
                "user_id": self.user_id,
                "key_name": self.key_name,
                "requested_model": self.requested_model,
                "actual_model": self.actual_model,
                "used_fallback": bool(self.used_fallback),
                "endpoint_type": self.endpoint_type,
                "status": self.status,
                "billing_mode": self.billing_mode,
                "input_points_per_1m": self.input_points_per_1m,
                "output_points_per_1m": self.output_points_per_1m,
                "cache_points_per_1m": self.cache_points_per_1m,
                "cache_write_points_per_1m": self.cache_write_points_per_1m,
                "call_points": self.call_points,
                "prompt_tokens": int(self.prompt_tokens),
                "cached_tokens": int(self.cached_tokens),
                "cache_write_tokens": int(self.cache_write_tokens),
                "completion_tokens": int(self.completion_tokens),
                "usage_source": self.usage_source,
                "units": int(self.units),
                "http_status": self.http_status,
                "latency_ms": float(self.latency_ms),
                "error_msg": self.error_msg,
                "attempts": int(self.attempts),
            },
            ensure_ascii=False,
        )

    @classmethod
    def from_json(cls, raw: str) -> SettlementJob:
        obj = json.loads(raw)
        return cls(
            request_id=str(obj["request_id"]),
            user_id=str(obj["user_id"]),
            key_name=str(obj.get("key_name") or ""),
            requested_model=str(obj["requested_model"]),
            actual_model=str(obj["actual_model"]),
            used_fallback=bool(obj.get("used_fallback", False)),
            endpoint_type=str(obj["endpoint_type"]),
            status=str(obj["status"]),
            billing_mode=str(obj.get("billing_mode") or "per_token"),
            input_points_per_1m=str(obj.get("input_points_per_1m") or "0"),
            output_points_per_1m=str(obj.get("output_points_per_1m") or "0"),
            cache_points_per_1m=str(obj.get("cache_points_per_1m") or "0"),
            cache_write_points_per_1m=str(obj.get("cache_write_points_per_1m") or "0"),
            call_points=str(obj.get("call_points") or "0"),
            prompt_tokens=int(obj.get("prompt_tokens") or 0),
            cached_tokens=int(obj.get("cached_tokens") or 0),
            cache_write_tokens=int(obj.get("cache_write_tokens") or 0),
            completion_tokens=int(obj.get("completion_tokens") or 0),
            usage_source=str(obj.get("usage_source") or "upstream"),
            units=int(obj.get("units") or 1),
            http_status=int(obj["http_status"]) if obj.get("http_status") is not None else None,
            latency_ms=float(obj.get("latency_ms") or 0.0),
            error_msg=obj.get("error_msg"),
            attempts=int(obj.get("attempts") or 0),
        )


async def apply_settlement_job(
    pool: AsyncConnectionPool,
    redis: Any,
    job: SettlementJob,
    *,
    release_on_error: bool = True,
) -> Decimal:
    committed = False
    try:
        if job.status == "failed":
            async with pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        INSERT INTO llm_usage_log (
                            request_id, user_id, key_name, requested_model, actual_model, used_fallback,
                            endpoint_type, prompt_tokens, cached_tokens, cache_write_tokens, completion_tokens,
                            usage_source, cost_points, status, http_status, latency_ms, error_msg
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
            committed = True
            return Decimal("0")

        p_tok = max(0, int(job.prompt_tokens))
        c_read = min(p_tok, max(0, int(job.cached_tokens)))
        c_write = min(max(0, p_tok - c_read), max(0, int(job.cache_write_tokens)))
        c_tok = max(0, int(job.completion_tokens))

        if job.billing_mode == "per_call":
            cost_points = calc_call_cost_points(job.units, job.call_points)
        else:
            cost_points = calc_token_cost_points(
                p_tok,
                c_tok,
                job.input_points_per_1m,
                job.output_points_per_1m,
                cached_tokens=c_read,
                cache_points_per_1m=job.cache_points_per_1m,
                cache_write_tokens=c_write,
                cache_write_points_per_1m=job.cache_write_points_per_1m,
            )

        alert_threshold = 0
        duplicate = False
        async with pool.connection() as conn:
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    """
                    INSERT INTO llm_usage_log (
                        request_id, user_id, key_name, requested_model, actual_model, used_fallback,
                        endpoint_type, prompt_tokens, cached_tokens, cache_write_tokens, completion_tokens,
                        usage_source, cost_points, status, http_status, latency_ms, error_msg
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
                        job.actual_model,
                        bool(job.used_fallback),
                        job.endpoint_type,
                        p_tok,
                        c_read,
                        c_write,
                        c_tok,
                        job.usage_source,
                        cost_points,
                        int(job.http_status) if job.http_status is not None else 200,
                        round(float(job.latency_ms), 2),
                        (job.error_msg or "")[:1000] if job.error_msg else None,
                    ),
                )
                if await cur.fetchone() is None:
                    duplicate = True
                else:
                    await cur.execute(
                        """
                        UPDATE llm_user_account
                        SET balance_points = balance_points - %s,
                            updated_at = NOW()
                        WHERE user_id = %s
                        RETURNING balance_points, alert_5m_tokens
                        """,
                        (cost_points, job.user_id),
                    )
                    acc_row = await cur.fetchone()
                    if acc_row is not None:
                        alert_threshold = int(acc_row["alert_5m_tokens"])
            await conn.commit()
        committed = True

        # Post-commit Redis synchronization must never discard committed DB billing
        try:
            await bump_balance_version(redis, job.user_id)
        except Exception as exc:
            logger.warning("bump_balance_version failed user={}: {}", job.user_id, exc)

        if duplicate:
            try:
                await redis.delete(_day_quota_key(job.user_id, today_ymd()))
            except Exception as exc:
                logger.warning("day quota invalidate failed on duplicate user={}: {}", job.user_id, exc)
            return Decimal("0")

        try:
            await record_day_quota_points(pool, redis, job.user_id, cost_points)
        except Exception as exc:
            logger.warning("record_day_quota_points failed user={}: {}", job.user_id, exc)

        total_tokens = p_tok + c_tok
        if total_tokens > 0:
            try:
                keys = _win5m_keys(job.user_id)
                win_tokens = int(await redis.eval(_WIN5M_SLIDING_LUA, len(keys), *keys, total_tokens, 360))
                if alert_threshold > 0 and win_tokens > alert_threshold:
                    cd_key = f"llm:alert_cd:{job.user_id}"
                    if await redis.set(cd_key, "1", nx=True, ex=300):
                        logger.warning(
                            "5m sliding token anomaly alert: user={} window_tokens={} threshold={} model={}",
                            job.user_id,
                            win_tokens,
                            alert_threshold,
                            job.actual_model,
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
                                        job.actual_model,
                                    ),
                                )
                            await conn.commit()
            except Exception as exc:
                logger.warning("5m sliding alert check failed user={}: {}", job.user_id, exc)

        return cost_points
    finally:
        if committed or release_on_error:
            if job.reservation is not None:
                await job.reservation.release()
            else:
                await release_inflight_by_id(redis, job.user_id, job.request_id)


class SettlementQueue:
    def __init__(
        self,
        pool: AsyncConnectionPool,
        redis: Any,
        *,
        worker_count: int = 4,
        max_retries: int = 3,
        key_prefix: str = "llm:settle",
    ) -> None:
        self.pool = pool
        self.redis = redis
        self.worker_count = max(1, int(worker_count))
        self.max_retries = max(0, int(max_retries))
        self.pending_key = f"{key_prefix}:pending"
        self.processing_key = f"{key_prefix}:processing"
        self.dlq_key = f"{key_prefix}:dlq"
        self._workers: list[asyncio.Task[None]] = []
        self._wake_event = asyncio.Event()
        self._reservations: dict[str, InflightReservation] = {}
        self._active_workers = 0

    def start(self) -> None:
        if self._workers:
            return
        for idx in range(self.worker_count):
            self._workers.append(asyncio.create_task(self._worker(idx)))
        self._wake_event.set()

    async def recover_inflight(self) -> int:
        recovered = 0
        while True:
            raw = await self.redis.rpoplpush(self.processing_key, self.pending_key)
            if raw is None:
                break
            recovered += 1
        if recovered > 0:
            logger.warning("Recovered {} unfinished settlement jobs back to pending queue", recovered)
            self._wake_event.set()
        return recovered

    async def _release_reservation_safe(
        self,
        user_id: str,
        request_id: str,
        fallback_res: InflightReservation | None,
    ) -> None:
        res = self._reservations.pop(request_id, fallback_res)
        try:
            if res is not None:
                await res.release()
            else:
                await release_inflight_by_id(self.redis, user_id, request_id)
        except Exception as exc:
            logger.warning("Failed to release reservation request_id={}: {}", request_id, exc)

    async def _worker(self, idx: int) -> None:
        while True:
            try:
                raw = await self.redis.rpoplpush(self.pending_key, self.processing_key)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Settlement worker {} Redis dequeue error: {}", idx, exc)
                await asyncio.sleep(0.25)
                continue

            if raw is None:
                self._wake_event.clear()
                try:
                    await asyncio.wait_for(self._wake_event.wait(), timeout=0.05)
                except TimeoutError:
                    pass
                continue

            self._active_workers += 1
            try:
                job = SettlementJob.from_json(raw)
                res = self._reservations.get(job.request_id)
                job.reservation = res

                last_exc: Exception | None = None
                for attempt in range(self.max_retries + 1):
                    job.attempts = attempt + 1
                    try:
                        await apply_settlement_job(
                            self.pool,
                            self.redis,
                            job,
                            release_on_error=False,
                        )
                        last_exc = None
                        break
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        last_exc = exc
                        logger.warning(
                            "Settlement worker {} attempt {}/{} failed request_id={} user_id={}: {}",
                            idx,
                            attempt + 1,
                            self.max_retries + 1,
                            job.request_id,
                            job.user_id,
                            exc,
                        )
                        if attempt < self.max_retries:
                            await asyncio.sleep(0.15 * (attempt + 1))

                if last_exc is None:
                    self._reservations.pop(job.request_id, None)
                    try:
                        await self.redis.lrem(self.processing_key, 1, raw)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.warning(
                            "Settlement worker {} ack error request_id={}: {}",
                            idx,
                            job.request_id,
                            exc,
                        )
                        await asyncio.sleep(0.25)
                else:
                    logger.error(
                        "Settlement exhausted retries, moving to DLQ request_id={} user_id={}: {}",
                        job.request_id,
                        job.user_id,
                        last_exc,
                    )
                    try:
                        await self.redis.lpush(self.dlq_key, job.to_json())
                        await self.redis.lrem(self.processing_key, 1, raw)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.warning(
                            "Settlement worker {} DLQ transfer error request_id={}: {}",
                            idx,
                            job.request_id,
                            exc,
                        )
                        await asyncio.sleep(0.25)
                    await self._release_reservation_safe(job.user_id, job.request_id, res)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Settlement worker {} crashed while decoding/handling raw job", idx)
                try:
                    await self.redis.lpush(self.dlq_key, raw)
                    await self.redis.lrem(self.processing_key, 1, raw)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("Settlement worker {} raw DLQ transfer error: {}", idx, exc)
                    await asyncio.sleep(0.25)
            finally:
                self._active_workers -= 1

    async def submit(self, job: SettlementJob) -> None:
        if job.reservation is not None:
            self._reservations[job.request_id] = job.reservation
        payload = job.to_json()
        try:
            await self.redis.lpush(self.pending_key, payload)
        except Exception:
            self._reservations.pop(job.request_id, None)
            raise
        if job.reservation is not None:
            job.reservation.handoff_to_worker()
        self._wake_event.set()

    async def flush(self, timeout_sec: float = 30.0) -> None:
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            pending = int(await self.redis.llen(self.pending_key))
            processing = int(await self.redis.llen(self.processing_key))
            if pending == 0 and processing == 0 and self._active_workers == 0:
                return
            self._wake_event.set()
            await asyncio.sleep(0.02)
        pending = int(await self.redis.llen(self.pending_key))
        processing = int(await self.redis.llen(self.processing_key))
        logger.warning(
            "SettlementQueue flush timeout pending={} processing={} active_workers={}",
            pending,
            processing,
            self._active_workers,
        )

    async def shutdown(self, timeout_sec: float = 30.0) -> None:
        await self.flush(timeout_sec=timeout_sec)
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
