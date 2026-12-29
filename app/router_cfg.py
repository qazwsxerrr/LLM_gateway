from __future__ import annotations

import re
import time
from datetime import datetime
from typing import Any

from cachetools import TTLCache
from fastapi import HTTPException
from loguru import logger
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from redis.exceptions import RedisError

from app.auth import check_model_tier

_ROUTING_CACHE: TTLCache = TTLCache(maxsize=4, ttl=10.0)
_MODELS_CACHE_KEY = "models_by_name"
_GROUPS_CACHE_KEY = "route_groups_by_name"
_SCHEDULE_RE = re.compile(r"^(\d{2}):(\d{2})-(\d{2}):(\d{2})$")

CB_FAIL_THRESHOLD = 3
CB_COOLDOWN_SEC = 60
CB_PROBE_LOCK_SEC = 15

_RPM_LUA = """
local c = redis.call('INCR', KEYS[1])
if c == 1 then
    redis.call('EXPIRE', KEYS[1], 120)
end
return c
"""


def invalidate_routing_cache() -> None:
    _ROUTING_CACHE.clear()


async def get_models_map(pool: AsyncConnectionPool) -> dict[str, dict[str, Any]]:
    cached = _ROUTING_CACHE.get(_MODELS_CACHE_KEY)
    if cached is not None:
        return cached

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT * FROM llm_model_config ORDER BY model_name")
            rows = await cur.fetchall()

    mapping = {row["model_name"]: dict(row) for row in rows}
    _ROUTING_CACHE[_MODELS_CACHE_KEY] = mapping
    return mapping


async def get_route_groups_map(pool: AsyncConnectionPool) -> dict[str, dict[str, Any]]:
    cached = _ROUTING_CACHE.get(_GROUPS_CACHE_KEY)
    if cached is not None:
        return cached

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT * FROM llm_route_group ORDER BY group_name")
            rows = await cur.fetchall()

    mapping = {row["group_name"]: dict(row) for row in rows}
    _ROUTING_CACHE[_GROUPS_CACHE_KEY] = mapping
    return mapping


def parse_schedule_window(window: str) -> tuple[int, int] | None:
    s = (window or "").strip()
    if not s:
        return None
    m = _SCHEDULE_RE.match(s)
    if not m:
        return None
    sh, sm, eh, em = (int(g) for g in m.groups())
    if sm >= 60 or em >= 60 or sh > 24 or eh > 24:
        return None
    if (sh == 24 and sm > 0) or (eh == 24 and em > 0):
        return None
    return sh * 60 + sm, eh * 60 + em


def is_in_schedule_window(window: str, now: datetime | None = None) -> bool:
    parsed = parse_schedule_window(window)
    if parsed is None:
        return False
    start_min, end_min = parsed
    dt = now or datetime.now()
    cur_min = dt.hour * 60 + dt.minute
    if start_min == end_min:
        return True
    if start_min < end_min:
        return start_min <= cur_min < end_min
    return cur_min >= start_min or cur_min < end_min


def list_route_group_candidate_names(
    grp: dict[str, Any],
    now: datetime | None = None,
) -> list[str]:
    ordered_names: list[str] = []
    sched_win = (grp.get("schedule_window") or "").strip()
    sched_primary = (grp.get("schedule_primary_model") or "").strip()
    if sched_win and sched_primary and is_in_schedule_window(sched_win, now):
        ordered_names.append(sched_primary)

    primary_name = (grp.get("primary_model") or "").strip()
    if primary_name and primary_name not in ordered_names:
        ordered_names.append(primary_name)

    for fb in grp.get("fallback_models") or []:
        fb_name = (fb or "").strip()
        if fb_name and fb_name not in ordered_names:
            ordered_names.append(fb_name)
    return ordered_names


def resolve_upstream_url(model_cfg: dict[str, Any], route_kind: str = "") -> str:
    url = (model_cfg.get("upstream_url") or "").strip().rstrip("/")
    etype = model_cfg.get("endpoint_type") or ""
    if etype == "chat":
        if not url.endswith("/chat/completions"):
            return f"{url}/chat/completions"
        return url
    if etype == "embeddings":
        if not url.endswith("/embeddings"):
            return f"{url}/embeddings"
        return url
    if etype == "rerank":
        if not url.endswith("/rerank"):
            return f"{url}/rerank"
        return url
    if route_kind == "images_generations" and url.endswith("/v1"):
        return f"{url}/images/generations"
    return url


async def acquire_rpm_slot(
    redis: Any,
    model_name: str,
    rpm_limit: int,
    now: datetime | None = None,
) -> bool:
    if rpm_limit <= 0:
        return True
    dt = now or datetime.now()
    bucket = dt.strftime("%Y%m%d%H%M")
    key = f"llm:rl:{model_name}:{bucket}"
    count = int(await redis.eval(_RPM_LUA, 1, key))
    return count <= rpm_limit


def _cb_fail_key(model_name: str) -> str:
    return f"llm:cb:fail:{model_name}"


def _cb_open_key(model_name: str) -> str:
    return f"llm:cb:open:{model_name}"


def _cb_probe_key(model_name: str) -> str:
    return f"llm:cb:probe:{model_name}"


async def is_circuit_open(
    redis: Any,
    model_name: str,
    *,
    now_ms: int | None = None,
) -> bool:
    open_until_raw = await redis.get(_cb_open_key(model_name))
    if not open_until_raw:
        return False
    cur_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
    try:
        open_until = int(open_until_raw)
    except ValueError:
        return False
    if cur_ms < open_until:
        return True
    # Cooldown expired: allow exactly one half-open probe
    acquired = await redis.set(_cb_probe_key(model_name), "1", nx=True, ex=CB_PROBE_LOCK_SEC)
    return not bool(acquired)


async def record_circuit_success(redis: Any, model_name: str) -> None:
    try:
        await redis.delete(
            _cb_fail_key(model_name),
            _cb_open_key(model_name),
            _cb_probe_key(model_name),
        )
    except RedisError as exc:
        logger.warning("Failed to clear circuit state model={}: {}", model_name, exc)


async def record_circuit_failure(
    redis: Any,
    model_name: str,
    *,
    now_ms: int | None = None,
) -> None:
    cur_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
    fail_key = _cb_fail_key(model_name)
    open_key = _cb_open_key(model_name)
    probe_key = _cb_probe_key(model_name)

    fail_count = int(await redis.incr(fail_key))
    await redis.expire(fail_key, 120)
    already_open = bool(await redis.exists(open_key))
    if fail_count >= CB_FAIL_THRESHOLD or already_open:
        await redis.set(
            open_key,
            str(cur_ms + CB_COOLDOWN_SEC * 1000),
            ex=CB_COOLDOWN_SEC + 30,
        )
        await redis.delete(probe_key)


async def resolve_candidates(
    pool: AsyncConnectionPool,
    user: dict[str, Any],
    requested_model: str,
    expected_endpoint_type: str | None = None,
    now: datetime | None = None,
) -> tuple[list[dict[str, Any]], bool]:
    route_groups = await get_route_groups_map(pool)
    models = await get_models_map(pool)

    if requested_model in route_groups:
        grp = route_groups[requested_model]
        if not grp["is_enabled"]:
            raise HTTPException(
                status_code=404,
                detail=f"Route group '{requested_model}' is disabled",
            )
        if expected_endpoint_type and grp["endpoint_type"] != expected_endpoint_type:
            raise HTTPException(
                status_code=400,
                detail=f"Route group '{requested_model}' is '{grp['endpoint_type']}', expected '{expected_endpoint_type}'",
            )

        ordered_names = list_route_group_candidate_names(grp, now=now)
        available_cfgs = [
            models[name]
            for name in ordered_names
            if name in models
            and models[name]["is_enabled"]
            and models[name]["endpoint_type"] == grp["endpoint_type"]
        ]
        if not available_cfgs:
            raise HTTPException(
                status_code=503,
                detail=f"Route group '{requested_model}' has no available enabled models",
            )

        permitted_cfgs = [
            cfg for cfg in available_cfgs if user["tier"] in (cfg.get("allowed_tiers") or [])
        ]
        if not permitted_cfgs:
            raise HTTPException(
                status_code=403,
                detail=f"Tier '{user['tier']}' is not permitted to access route group '{requested_model}'",
            )

        return permitted_cfgs, True

    if requested_model in models:
        base_cfg = models[requested_model]
        if not base_cfg["is_enabled"]:
            raise HTTPException(
                status_code=404,
                detail=f"Model '{requested_model}' is disabled",
            )
        if expected_endpoint_type and base_cfg["endpoint_type"] != expected_endpoint_type:
            raise HTTPException(
                status_code=400,
                detail=f"Model '{requested_model}' is '{base_cfg['endpoint_type']}', expected '{expected_endpoint_type}'",
            )
        check_model_tier(user, base_cfg)
        return [base_cfg], False

    raise HTTPException(
        status_code=404,
        detail=f"Model or route group '{requested_model}' not found",
    )
