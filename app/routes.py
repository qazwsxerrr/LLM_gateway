from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any, Literal
from urllib.parse import unquote, urlparse

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from psycopg.rows import dict_row
from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.auth import generate_api_key, require_admin, require_user
from app.billing import (
    _redis_int_to_points,
    bump_balance_version,
    format_points_str,
    get_users_inflight_points,
    quantize_points,
    to_decimal_points,
    today_local_start,
    today_ymd,
)
from app.proxy import proxy_request
from app.router_cfg import (
    get_models_map,
    get_route_groups_map,
    invalidate_routing_cache,
    list_route_group_candidate_names,
    parse_schedule_window,
)

router = APIRouter()

_CHANNEL_RANGE_MINUTES: dict[str, int] = {
    "90m": 90,
    "24h": 24 * 60,
    "7d": 7 * 24 * 60,
    "30d": 30 * 24 * 60,
}

_MAX_ABS_POINTS = Decimal("9999999999999999.99999999")


def _iso(dt: Any) -> str:
    if isinstance(dt, datetime):
        return dt.isoformat()
    return str(dt or "")


def _extract_host(url: str) -> str:
    raw = (url or "").strip()
    if not raw:
        return ""
    parsed = urlparse(raw)
    return parsed.netloc or parsed.path or raw


def _parse_points_input(val: Any, *, allow_negative: bool = False) -> Decimal:
    dec = to_decimal_points(val)
    if not allow_negative and dec < 0:
        raise ValueError("Points value must be >= 0")
    if abs(dec) > _MAX_ABS_POINTS:
        raise ValueError("Points value exceeds NUMERIC(24,8) range")
    exp = dec.as_tuple().exponent
    if isinstance(exp, int) and exp < -8 and dec != quantize_points(dec):
        raise ValueError("Points value supports at most 8 decimal places")
    return quantize_points(dec)


def _serialize_model(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "model_name": row["model_name"],
        "upstream_model": row["upstream_model"],
        "endpoint_type": row["endpoint_type"],
        "upstream_url": row["upstream_url"],
        "api_key_env": row["api_key_env"],
        "billing_mode": row["billing_mode"],
        "input_points_per_1m": format_points_str(row["input_points_per_1m"]),
        "output_points_per_1m": format_points_str(row["output_points_per_1m"]),
        "cache_points_per_1m": format_points_str(row.get("cache_points_per_1m") or 0),
        "cache_write_points_per_1m": format_points_str(row.get("cache_write_points_per_1m") or 0),
        "call_points": format_points_str(row.get("call_points") or 0),
        "default_max_tokens": int(row["default_max_tokens"]),
        "rpm_limit": int(row["rpm_limit"]),
        "timeout_sec": float(row["timeout_sec"]),
        "max_retries": int(row["max_retries"]),
        "allowed_tiers": list(row["allowed_tiers"] or []),
        "is_enabled": bool(row["is_enabled"]),
        "updated_at": _iso(row["updated_at"]),
    }


def _serialize_route_group(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "group_name": row["group_name"],
        "endpoint_type": row["endpoint_type"],
        "primary_model": row["primary_model"],
        "fallback_models": list(row["fallback_models"] or []),
        "schedule_window": row["schedule_window"],
        "schedule_primary_model": row["schedule_primary_model"],
        "is_enabled": bool(row["is_enabled"]),
        "updated_at": _iso(row["updated_at"]),
    }


def _serialize_api_key(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": int(row["id"]),
        "user_id": row["user_id"],
        "key_name": row["key_name"],
        "key_masked": row["key_masked"],
        "is_enabled": bool(row["is_enabled"]),
        "created_at": _iso(row["created_at"]),
    }


def _serialize_ledger(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": int(row["id"]),
        "user_id": row["user_id"],
        "idempotency_key": row["idempotency_key"],
        "delta_points": format_points_str(row["delta_points"]),
        "balance_after_points": format_points_str(row["balance_after_points"]),
        "reason": row["reason"],
        "operator": row["operator"],
        "created_at": _iso(row["created_at"]),
    }


async def _read_json_object(request: Request) -> dict[str, Any]:
    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {exc}") from exc
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="JSON body must be an object")
    return body


# =========================
# Data Plane (/v1/*)
# =========================


@router.get("/v1/models")
async def list_v1_models(request: Request, user: dict[str, Any] = Depends(require_user)) -> dict[str, Any]:
    pool = request.app.state.pool
    route_groups = await get_route_groups_map(pool)
    models = await get_models_map(pool)
    data: list[dict[str, Any]] = []
    now = datetime.now()

    for grp in route_groups.values():
        if not grp["is_enabled"]:
            continue
        candidate_names = list_route_group_candidate_names(grp, now=now)
        has_accessible = any(
            name in models
            and models[name]["is_enabled"]
            and models[name]["endpoint_type"] == grp["endpoint_type"]
            and user["tier"] in (models[name].get("allowed_tiers") or [])
            for name in candidate_names
        )
        if not has_accessible:
            continue

        created_ts = int(grp["updated_at"].timestamp()) if isinstance(grp.get("updated_at"), datetime) else 0
        data.append(
            {
                "id": grp["group_name"],
                "object": "model",
                "created": created_ts,
                "owned_by": "llm-gateway-group",
                "endpoint_type": grp["endpoint_type"],
            }
        )

    for m in models.values():
        if not m["is_enabled"]:
            continue
        if user["tier"] not in (m.get("allowed_tiers") or []):
            continue
        created_ts = int(m["updated_at"].timestamp()) if isinstance(m.get("updated_at"), datetime) else 0
        data.append(
            {
                "id": m["model_name"],
                "object": "model",
                "created": created_ts,
                "owned_by": "llm-gateway",
                "endpoint_type": m["endpoint_type"],
                "billing_mode": m["billing_mode"],
            }
        )
    return {"object": "list", "data": data}


@router.post("/v1/chat/completions")
async def v1_chat_completions(request: Request, user: dict[str, Any] = Depends(require_user)):
    body = await _read_json_object(request)
    model_name = str(body.get("model") or "").strip()
    if not model_name:
        raise HTTPException(status_code=400, detail="Missing 'model' in request body")
    if not isinstance(body.get("messages"), list) or not body["messages"]:
        raise HTTPException(status_code=400, detail="Missing or empty 'messages' list")
    return await proxy_request(
        request,
        user,
        body,
        requested_model=model_name,
        expected_endpoint_type="chat",
        route_kind="chat",
        allow_stream=True,
    )


@router.post("/v1/embeddings")
async def v1_embeddings(request: Request, user: dict[str, Any] = Depends(require_user)):
    body = await _read_json_object(request)
    model_name = str(body.get("model") or "").strip()
    if not model_name:
        raise HTTPException(status_code=400, detail="Missing 'model' in request body")
    if "input" not in body:
        raise HTTPException(status_code=400, detail="Missing 'input' in request body")
    return await proxy_request(
        request,
        user,
        body,
        requested_model=model_name,
        expected_endpoint_type="embeddings",
        route_kind="embeddings",
    )


@router.post("/v1/rerank")
async def v1_rerank(request: Request, user: dict[str, Any] = Depends(require_user)):
    body = await _read_json_object(request)
    model_name = str(body.get("model") or "").strip()
    if not model_name:
        raise HTTPException(status_code=400, detail="Missing 'model' in request body")
    if "query" not in body or not isinstance(body.get("documents"), list):
        raise HTTPException(status_code=400, detail="Rerank requires 'query' and 'documents' list")
    return await proxy_request(
        request,
        user,
        body,
        requested_model=model_name,
        expected_endpoint_type="rerank",
        route_kind="rerank",
    )


@router.post("/v1/images/generations")
async def v1_images_generations(request: Request, user: dict[str, Any] = Depends(require_user)):
    body = await _read_json_object(request)
    model_name = str(body.get("model") or "").strip()
    if not model_name:
        raise HTTPException(status_code=400, detail="Missing 'model' in request body")
    return await proxy_request(
        request,
        user,
        body,
        requested_model=model_name,
        expected_endpoint_type="ext_json",
        route_kind="images_generations",
    )


@router.post("/v1/ext/{model_name:path}")
async def v1_ext_json(
    model_name: str,
    request: Request,
    user: dict[str, Any] = Depends(require_user),
):
    body = await _read_json_object(request)
    target = model_name.strip().strip("/")
    if not target:
        raise HTTPException(status_code=400, detail="Missing model_name in path")
    return await proxy_request(
        request,
        user,
        body,
        requested_model=target,
        expected_endpoint_type=None,
        route_kind="ext_custom",
    )


# =========================
# Admin Plane (/admin/api/*)
# =========================


class ModelUpsertPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    model_name: str = Field(..., min_length=1)
    upstream_model: str = ""
    endpoint_type: Literal["chat", "embeddings", "rerank", "ext_json"] = "chat"
    upstream_url: str = Field(..., min_length=1)
    api_key_env: str = ""
    billing_mode: Literal["per_token", "per_call"] = "per_token"
    input_points_per_1m: Decimal = Decimal("0")
    output_points_per_1m: Decimal = Decimal("0")
    cache_points_per_1m: Decimal = Decimal("0")
    cache_write_points_per_1m: Decimal = Decimal("0")
    call_points: Decimal = Decimal("0")
    default_max_tokens: int = Field(default=2048, ge=1)
    rpm_limit: int = Field(default=120, ge=0)
    timeout_sec: float = Field(default=30.0, gt=0)
    max_retries: int = Field(default=0, ge=0, le=10)
    allowed_tiers: list[Literal["basic", "pro"]] = Field(
        default_factory=lambda: ["basic", "pro"],
        min_length=1,
    )
    is_enabled: bool = True

    @field_validator(
        "input_points_per_1m",
        "output_points_per_1m",
        "cache_points_per_1m",
        "cache_write_points_per_1m",
        "call_points",
        mode="before",
    )
    @classmethod
    def _validate_nonneg_points(cls, v: Any) -> Decimal:
        return _parse_points_input(v, allow_negative=False)


class EnabledPatchPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    is_enabled: bool


class RouteGroupUpsertPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    group_name: str = Field(..., min_length=1)
    endpoint_type: Literal["chat", "embeddings", "rerank", "ext_json"] = "chat"
    primary_model: str = Field(..., min_length=1)
    fallback_models: list[str] = Field(default_factory=list)
    schedule_window: str = ""
    schedule_primary_model: str = ""
    is_enabled: bool = True


class UserCreatePayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    user_id: str = Field(..., min_length=1)
    display_name: str = ""
    tier: Literal["basic", "pro"] = "basic"
    initial_balance_points: Decimal = Decimal("0")
    daily_limit_points: Decimal = Decimal("50000")
    alert_5m_tokens: int = Field(default=100_000, ge=0)
    is_enabled: bool = True

    @field_validator("initial_balance_points", "daily_limit_points", mode="before")
    @classmethod
    def _validate_nonneg_points(cls, v: Any) -> Decimal:
        return _parse_points_input(v, allow_negative=False)


class UserPatchPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    display_name: str | None = None
    tier: Literal["basic", "pro"] | None = None
    daily_limit_points: Decimal | None = None
    alert_5m_tokens: int | None = Field(default=None, ge=0)
    is_enabled: bool | None = None

    @field_validator("daily_limit_points", mode="before")
    @classmethod
    def _validate_optional_nonneg_points(cls, v: Any) -> Decimal | None:
        if v is None:
            return None
        return _parse_points_input(v, allow_negative=False)


class BalanceAdjustPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    delta_points: Decimal
    idempotency_key: str = Field(..., min_length=1, max_length=128)
    reason: str = Field(default="", max_length=256)

    @field_validator("delta_points", mode="before")
    @classmethod
    def _validate_delta_points(cls, v: Any) -> Decimal:
        return _parse_points_input(v, allow_negative=True)


class ApiKeyCreatePayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    user_id: str = Field(..., min_length=1)
    key_name: str = ""


class ApiKeyUpdatePayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    is_enabled: bool | None = None
    key_name: str | None = None


@router.get("/admin/api/overview", dependencies=[Depends(require_admin)])
async def admin_overview(request: Request) -> dict[str, Any]:
    pool = request.app.state.pool
    day_start = today_local_start()

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT
                    COUNT(*)::BIGINT AS today_requests,
                    COUNT(*) FILTER (WHERE used_fallback = TRUE)::BIGINT AS today_fallback_count,
                    COUNT(*) FILTER (WHERE status = 'failed')::BIGINT AS today_failed_count,
                    COALESCE(SUM(prompt_tokens + completion_tokens), 0)::BIGINT AS today_total_tokens,
                    COALESCE(SUM(cost_points) FILTER (WHERE status = 'settled'), 0) AS today_cost_points
                FROM llm_usage_log
                WHERE created_at >= %s
                """,
                (day_start,),
            )
            log_stats = await cur.fetchone()

            await cur.execute("SELECT COUNT(*)::INT AS c FROM llm_model_config WHERE is_enabled = TRUE")
            active_models = (await cur.fetchone())["c"]

            await cur.execute("SELECT COUNT(*)::INT AS c FROM llm_anomaly_alert WHERE is_resolved = FALSE")
            unresolved_alerts = (await cur.fetchone())["c"]

    return {
        "stats": {
            "today_requests": int(log_stats["today_requests"]),
            "today_fallback_count": int(log_stats["today_fallback_count"]),
            "today_failed_count": int(log_stats["today_failed_count"]),
            "today_total_tokens": int(log_stats["today_total_tokens"]),
            "today_cost_points": format_points_str(log_stats["today_cost_points"]),
            "active_models_count": int(active_models),
            "unresolved_alerts_count": int(unresolved_alerts),
        }
    }


@router.get("/admin/api/alerts", dependencies=[Depends(require_admin)])
async def admin_list_alerts(
    request: Request,
    only_unresolved: bool = False,
    limit: int = Query(50, ge=1, le=500),
) -> dict[str, Any]:
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            if only_unresolved:
                await cur.execute(
                    """
                    SELECT * FROM llm_anomaly_alert
                    WHERE is_resolved = FALSE
                    ORDER BY created_at DESC, id DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
            else:
                await cur.execute(
                    """
                    SELECT * FROM llm_anomaly_alert
                    ORDER BY created_at DESC, id DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
            rows = await cur.fetchall()

    return {
        "items": [
            {
                "id": int(r["id"]),
                "user_id": r["user_id"],
                "window_tokens": int(r["window_tokens"]),
                "threshold_tokens": int(r["threshold_tokens"]),
                "latest_model": r["latest_model"],
                "is_resolved": bool(r["is_resolved"]),
                "created_at": _iso(r["created_at"]),
            }
            for r in rows
        ]
    }


@router.post("/admin/api/alerts/{alert_id}/resolve", dependencies=[Depends(require_admin)])
async def admin_resolve_alert(alert_id: int, request: Request) -> dict[str, Any]:
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE llm_anomaly_alert SET is_resolved = TRUE WHERE id = %s",
                (alert_id,),
            )
            if cur.rowcount == 0:
                raise HTTPException(status_code=404, detail="Alert not found")
        await conn.commit()
    return {"ok": True}


@router.get("/admin/api/logs", dependencies=[Depends(require_admin)])
async def admin_list_logs(
    request: Request,
    user_id: str = "",
    model: str = "",
    limit: int = Query(50, ge=1, le=500),
) -> dict[str, Any]:
    pool = request.app.state.pool
    clauses: list[str] = []
    params: list[Any] = []

    uid = user_id.strip()
    if uid:
        clauses.append("user_id = %s")
        params.append(uid)

    mdl = model.strip()
    if mdl:
        clauses.append("(requested_model = %s OR actual_model = %s)")
        params.extend([mdl, mdl])

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(limit)

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT * FROM llm_usage_log
                {where_sql}
                ORDER BY created_at DESC
                LIMIT %s
                """,
                params,
            )
            rows = await cur.fetchall()

    return {
        "items": [
            {
                "request_id": r["request_id"],
                "user_id": r["user_id"],
                "key_name": r.get("key_name") or "",
                "requested_model": r["requested_model"],
                "actual_model": r["actual_model"],
                "used_fallback": bool(r["used_fallback"]),
                "endpoint_type": r["endpoint_type"],
                "prompt_tokens": int(r["prompt_tokens"]),
                "cached_tokens": int(r.get("cached_tokens") or 0),
                "cache_write_tokens": int(r.get("cache_write_tokens") or 0),
                "completion_tokens": int(r["completion_tokens"]),
                "usage_source": r["usage_source"],
                "cost_points": format_points_str(r["cost_points"]),
                "status": r["status"],
                "http_status": int(r["http_status"]) if r["http_status"] is not None else None,
                "latency_ms": float(r["latency_ms"]),
                "error_msg": r["error_msg"],
                "created_at": _iso(r["created_at"]),
            }
            for r in rows
        ]
    }


@router.get("/admin/api/channels", dependencies=[Depends(require_admin)])
async def admin_channels(
    request: Request,
    range_window: Literal["90m", "24h", "7d", "30d"] = Query(default="24h", alias="range"),
) -> dict[str, Any]:
    pool = request.app.state.pool
    minutes = _CHANNEL_RANGE_MINUTES[range_window]

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT model_name, upstream_model, endpoint_type, upstream_url, is_enabled
                FROM llm_model_config
                ORDER BY model_name
                """
            )
            models = await cur.fetchall()

            await cur.execute(
                """
                SELECT
                    model_name,
                    COUNT(*)::BIGINT AS total_calls,
                    COUNT(*) FILTER (WHERE is_success = TRUE)::BIGINT AS success_calls,
                    COUNT(ttft_ms) FILTER (WHERE ttft_ms IS NOT NULL)::BIGINT AS ttft_count,
                    COALESCE(SUM(ttft_ms) FILTER (WHERE ttft_ms IS NOT NULL), 0)::BIGINT AS ttft_sum,
                    ROUND(AVG(latency_ms))::INT AS avg_latency_ms
                FROM llm_channel_log
                WHERE created_at >= NOW() - (%s * INTERVAL '1 minute')
                GROUP BY model_name
                """,
                (minutes,),
            )
            stats_by_model = {r["model_name"]: r for r in await cur.fetchall()}

            await cur.execute(
                """
                SELECT id, request_id, model_name, is_success, http_status, ttft_ms, latency_ms, error_msg, created_at
                FROM (
                    SELECT
                        id, request_id, model_name, is_success, http_status, ttft_ms, latency_ms, error_msg, created_at,
                        ROW_NUMBER() OVER (PARTITION BY model_name ORDER BY created_at DESC, id DESC) AS rn
                    FROM llm_channel_log
                    WHERE created_at >= NOW() - (%s * INTERVAL '1 minute')
                ) t
                WHERE rn <= 18
                ORDER BY model_name, created_at ASC, id ASC
                """,
                (minutes,),
            )
            bar_rows = await cur.fetchall()

    bars_by_model: dict[str, list[dict[str, Any]]] = {}
    for r in bar_rows:
        bars_by_model.setdefault(r["model_name"], []).append(
            {
                "id": int(r["id"]),
                "request_id": r.get("request_id"),
                "is_success": bool(r["is_success"]),
                "http_status": int(r["http_status"]) if r["http_status"] is not None else None,
                "ttft_ms": int(r["ttft_ms"]) if r["ttft_ms"] is not None else None,
                "latency_ms": int(r["latency_ms"]),
                "error_msg": r["error_msg"],
                "created_at": _iso(r["created_at"]),
            }
        )

    overall_total = 0
    overall_success = 0
    overall_ttft_sum = 0
    overall_ttft_count = 0
    items: list[dict[str, Any]] = []

    for m in models:
        m_name = m["model_name"]
        st = stats_by_model.get(m_name)
        total_calls = int(st["total_calls"]) if st is not None else 0
        success_calls = int(st["success_calls"]) if st is not None else 0
        ttft_count = int(st["ttft_count"]) if st is not None else 0
        ttft_sum = int(st["ttft_sum"]) if st is not None else 0

        overall_total += total_calls
        overall_success += success_calls
        overall_ttft_count += ttft_count
        overall_ttft_sum += ttft_sum

        sla_percent = round(success_calls * 100.0 / total_calls, 2) if total_calls > 0 else None
        avg_ttft_ms = int(round(ttft_sum / ttft_count)) if ttft_count > 0 else None
        avg_latency_ms = (
            int(st["avg_latency_ms"])
            if st is not None and total_calls > 0 and st["avg_latency_ms"] is not None
            else None
        )

        items.append(
            {
                "model_name": m_name,
                "upstream_model": m["upstream_model"],
                "endpoint_type": m["endpoint_type"],
                "upstream_host": _extract_host(m["upstream_url"]),
                "is_enabled": bool(m["is_enabled"]),
                "total_calls": total_calls,
                "success_calls": success_calls,
                "sla_percent": sla_percent,
                "avg_ttft_ms": avg_ttft_ms,
                "avg_latency_ms": avg_latency_ms,
                "recent_bars": bars_by_model.get(m_name, []),
            }
        )

    overall_sla = round(overall_success * 100.0 / overall_total, 2) if overall_total > 0 else None
    overall_avg_ttft = int(round(overall_ttft_sum / overall_ttft_count)) if overall_ttft_count > 0 else None

    return {
        "range": range_window,
        "updated_at": datetime.now().astimezone().isoformat(),
        "overall_sla": overall_sla,
        "overall_avg_ttft": overall_avg_ttft,
        "total_calls": overall_total,
        "items": items,
    }


@router.get("/admin/api/env-keys", dependencies=[Depends(require_admin)])
async def admin_env_keys(request: Request) -> dict[str, Any]:
    return {"keys": request.app.state.settings.list_env_key_names()}


@router.get("/admin/api/models", dependencies=[Depends(require_admin)])
async def admin_list_models(request: Request) -> dict[str, Any]:
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT * FROM llm_model_config ORDER BY model_name")
            rows = await cur.fetchall()
    return {"items": [_serialize_model(r) for r in rows]}


@router.post("/admin/api/models", dependencies=[Depends(require_admin)])
async def admin_upsert_model(body: ModelUpsertPayload, request: Request) -> dict[str, Any]:
    model_name = body.model_name.strip()
    if not model_name:
        raise HTTPException(status_code=400, detail="model_name cannot be empty")
    upstream_model = body.upstream_model.strip() or model_name
    upstream_url = body.upstream_url.strip()
    tiers = sorted(set(body.allowed_tiers))

    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT 1 FROM llm_route_group WHERE group_name = %s",
                (model_name,),
            )
            if await cur.fetchone() is not None:
                raise HTTPException(
                    status_code=409,
                    detail=f"Model name '{model_name}' conflicts with existing route group",
                )

            await cur.execute(
                """
                SELECT group_name
                FROM llm_route_group
                WHERE (primary_model = %s OR schedule_primary_model = %s OR %s = ANY(fallback_models))
                  AND endpoint_type <> %s
                ORDER BY group_name
                """,
                (model_name, model_name, model_name, body.endpoint_type),
            )
            bad_groups = await cur.fetchall()
            if bad_groups:
                names = ", ".join(r["group_name"] for r in bad_groups)
                raise HTTPException(
                    status_code=409,
                    detail=f"Cannot change endpoint_type to '{body.endpoint_type}': referenced by route group(s) {names}",
                )

            await cur.execute(
                """
                INSERT INTO llm_model_config (
                    model_name, upstream_model, endpoint_type, upstream_url, api_key_env,
                    billing_mode, input_points_per_1m, output_points_per_1m,
                    cache_points_per_1m, cache_write_points_per_1m, call_points,
                    default_max_tokens, rpm_limit, timeout_sec, max_retries, allowed_tiers,
                    is_enabled, updated_at
                ) VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s, %s, %s,
                    %s, NOW()
                )
                ON CONFLICT (model_name) DO UPDATE SET
                    upstream_model = EXCLUDED.upstream_model,
                    endpoint_type = EXCLUDED.endpoint_type,
                    upstream_url = EXCLUDED.upstream_url,
                    api_key_env = EXCLUDED.api_key_env,
                    billing_mode = EXCLUDED.billing_mode,
                    input_points_per_1m = EXCLUDED.input_points_per_1m,
                    output_points_per_1m = EXCLUDED.output_points_per_1m,
                    cache_points_per_1m = EXCLUDED.cache_points_per_1m,
                    cache_write_points_per_1m = EXCLUDED.cache_write_points_per_1m,
                    call_points = EXCLUDED.call_points,
                    default_max_tokens = EXCLUDED.default_max_tokens,
                    rpm_limit = EXCLUDED.rpm_limit,
                    timeout_sec = EXCLUDED.timeout_sec,
                    max_retries = EXCLUDED.max_retries,
                    allowed_tiers = EXCLUDED.allowed_tiers,
                    is_enabled = EXCLUDED.is_enabled,
                    updated_at = NOW()
                RETURNING *
                """,
                (
                    model_name,
                    upstream_model,
                    body.endpoint_type,
                    upstream_url,
                    body.api_key_env.strip(),
                    body.billing_mode,
                    body.input_points_per_1m,
                    body.output_points_per_1m,
                    body.cache_points_per_1m,
                    body.cache_write_points_per_1m,
                    body.call_points,
                    int(body.default_max_tokens),
                    int(body.rpm_limit),
                    float(body.timeout_sec),
                    int(body.max_retries),
                    tiers,
                    bool(body.is_enabled),
                ),
            )
            saved = await cur.fetchone()
        await conn.commit()

    invalidate_routing_cache()
    return {"ok": True, "item": _serialize_model(saved)}


@router.patch("/admin/api/models/{model_name:path}", dependencies=[Depends(require_admin)])
async def admin_patch_model_enabled(
    model_name: str,
    body: EnabledPatchPayload,
    request: Request,
) -> dict[str, Any]:
    name = unquote(model_name).strip()
    if not name:
        raise HTTPException(status_code=400, detail="model_name cannot be empty")
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                UPDATE llm_model_config
                SET is_enabled = %s, updated_at = NOW()
                WHERE model_name = %s
                RETURNING *
                """,
                (bool(body.is_enabled), name),
            )
            saved = await cur.fetchone()
            if saved is None:
                raise HTTPException(status_code=404, detail=f"Model '{name}' not found")
        await conn.commit()
    invalidate_routing_cache()
    return {"ok": True, "item": _serialize_model(saved)}


@router.delete("/admin/api/models", dependencies=[Depends(require_admin)])
async def admin_delete_model(
    request: Request,
    model_name: str = Query(..., min_length=1),
) -> dict[str, Any]:
    name = model_name.strip()
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT group_name
                FROM llm_route_group
                WHERE primary_model = %s OR schedule_primary_model = %s OR %s = ANY(fallback_models)
                ORDER BY group_name
                """,
                (name, name, name),
            )
            refs = await cur.fetchall()
            if refs:
                names = ", ".join(r["group_name"] for r in refs)
                raise HTTPException(
                    status_code=409,
                    detail=f"Model '{name}' is referenced by route group(s): {names}",
                )

            await cur.execute("DELETE FROM llm_model_config WHERE model_name = %s", (name,))
        await conn.commit()
    invalidate_routing_cache()
    return {"ok": True}


@router.get("/admin/api/route-groups", dependencies=[Depends(require_admin)])
async def admin_list_route_groups(request: Request) -> dict[str, Any]:
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT * FROM llm_route_group ORDER BY group_name")
            rows = await cur.fetchall()
    return {"items": [_serialize_route_group(r) for r in rows]}


@router.post("/admin/api/route-groups", dependencies=[Depends(require_admin)])
async def admin_upsert_route_group(body: RouteGroupUpsertPayload, request: Request) -> dict[str, Any]:
    group_name = body.group_name.strip()
    primary_model = body.primary_model.strip()
    if not group_name or not primary_model:
        raise HTTPException(status_code=400, detail="group_name and primary_model cannot be empty")

    sched_win = body.schedule_window.strip()
    sched_primary = body.schedule_primary_model.strip()
    if bool(sched_win) != bool(sched_primary):
        raise HTTPException(
            status_code=400,
            detail="schedule_window and schedule_primary_model must both be set or both be empty",
        )
    if sched_win and parse_schedule_window(sched_win) is None:
        raise HTTPException(status_code=400, detail="schedule_window must be formatted as HH:MM-HH:MM")

    dedup_fallbacks: list[str] = []
    for fb in body.fallback_models:
        fb_name = (fb or "").strip()
        if fb_name and fb_name != primary_model and fb_name not in dedup_fallbacks:
            dedup_fallbacks.append(fb_name)

    ref_models: list[str] = [primary_model, *dedup_fallbacks]
    if sched_primary and sched_primary not in ref_models:
        ref_models.append(sched_primary)

    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT 1 FROM llm_model_config WHERE model_name = %s",
                (group_name,),
            )
            if await cur.fetchone() is not None:
                raise HTTPException(
                    status_code=409,
                    detail=f"Route group name '{group_name}' conflicts with existing physical model",
                )

            await cur.execute(
                "SELECT model_name, endpoint_type FROM llm_model_config WHERE model_name = ANY(%s)",
                (ref_models,),
            )
            found_types = {r["model_name"]: r["endpoint_type"] for r in await cur.fetchall()}
            for m_name in ref_models:
                if m_name not in found_types:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Referenced model '{m_name}' does not exist",
                    )
                if found_types[m_name] != body.endpoint_type:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Model '{m_name}' is '{found_types[m_name]}', expected '{body.endpoint_type}'",
                    )

            await cur.execute(
                """
                INSERT INTO llm_route_group (
                    group_name, endpoint_type, primary_model, fallback_models,
                    schedule_window, schedule_primary_model, is_enabled, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT (group_name) DO UPDATE SET
                    endpoint_type = EXCLUDED.endpoint_type,
                    primary_model = EXCLUDED.primary_model,
                    fallback_models = EXCLUDED.fallback_models,
                    schedule_window = EXCLUDED.schedule_window,
                    schedule_primary_model = EXCLUDED.schedule_primary_model,
                    is_enabled = EXCLUDED.is_enabled,
                    updated_at = NOW()
                RETURNING *
                """,
                (
                    group_name,
                    body.endpoint_type,
                    primary_model,
                    dedup_fallbacks,
                    sched_win,
                    sched_primary,
                    bool(body.is_enabled),
                ),
            )
            saved = await cur.fetchone()
        await conn.commit()

    invalidate_routing_cache()
    return {"ok": True, "item": _serialize_route_group(saved)}


@router.patch("/admin/api/route-groups/{group_name:path}", dependencies=[Depends(require_admin)])
async def admin_patch_route_group_enabled(
    group_name: str,
    body: EnabledPatchPayload,
    request: Request,
) -> dict[str, Any]:
    name = unquote(group_name).strip()
    if not name:
        raise HTTPException(status_code=400, detail="group_name cannot be empty")
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                UPDATE llm_route_group
                SET is_enabled = %s, updated_at = NOW()
                WHERE group_name = %s
                RETURNING *
                """,
                (bool(body.is_enabled), name),
            )
            saved = await cur.fetchone()
            if saved is None:
                raise HTTPException(status_code=404, detail=f"Route group '{name}' not found")
        await conn.commit()
    invalidate_routing_cache()
    return {"ok": True, "item": _serialize_route_group(saved)}


@router.delete("/admin/api/route-groups", dependencies=[Depends(require_admin)])
async def admin_delete_route_group(
    request: Request,
    group_name: str = Query(..., min_length=1),
) -> dict[str, Any]:
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "DELETE FROM llm_route_group WHERE group_name = %s",
                (group_name.strip(),),
            )
        await conn.commit()
    invalidate_routing_cache()
    return {"ok": True}


@router.get("/admin/api/users", dependencies=[Depends(require_admin)])
async def admin_list_users(request: Request) -> dict[str, Any]:
    pool = request.app.state.pool
    redis = request.app.state.redis
    day_start = today_local_start()
    ymd = today_ymd()

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT * FROM llm_user_account ORDER BY user_id")
            users = await cur.fetchall()
            await cur.execute(
                """
                SELECT user_id, COALESCE(SUM(cost_points), 0) AS used_points
                FROM llm_usage_log
                WHERE status = 'settled' AND created_at >= %s
                GROUP BY user_id
                """,
                (day_start,),
            )
            pg_used = {r["user_id"]: to_decimal_points(r["used_points"]) for r in await cur.fetchall()}
            await cur.execute(
                """
                SELECT
                    user_id,
                    COUNT(*)::INT AS keys_count,
                    COUNT(*) FILTER (WHERE is_enabled = TRUE)::INT AS active_keys_count
                FROM llm_api_key
                GROUP BY user_id
                """
            )
            key_counts = {
                r["user_id"]: (int(r["keys_count"]), int(r["active_keys_count"]))
                for r in await cur.fetchall()
            }

    redis_vals: list[Any] = []
    inflight_map: dict[str, Decimal] = {}
    if users:
        user_ids = [u["user_id"] for u in users]
        keys = [f"llm:quota:day:{uid}:{ymd}" for uid in user_ids]
        redis_vals = await redis.mget(keys)
        inflight_map = await get_users_inflight_points(redis, user_ids)

    items = []
    for idx, u in enumerate(users):
        uid = u["user_id"]
        r_val = (
            _redis_int_to_points(redis_vals[idx])
            if idx < len(redis_vals) and redis_vals[idx] is not None
            else Decimal("0")
        )
        today_used_pts = max(r_val, pg_used.get(uid, Decimal("0")))
        frz_pts = inflight_map.get(uid, Decimal("0"))
        k_total, k_active = key_counts.get(uid, (0, 0))
        items.append(
            {
                "user_id": uid,
                "display_name": u["display_name"],
                "tier": u["tier"],
                "balance_points": format_points_str(u["balance_points"]),
                "frozen_points": format_points_str(frz_pts),
                "daily_limit_points": format_points_str(u["daily_limit_points"]),
                "today_used_points": format_points_str(today_used_pts),
                "alert_5m_tokens": int(u["alert_5m_tokens"]),
                "is_enabled": bool(u["is_enabled"]),
                "keys_count": k_total,
                "active_keys_count": k_active,
                "updated_at": _iso(u["updated_at"]),
            }
        )
    return {"items": items}


@router.post("/admin/api/users", status_code=201, dependencies=[Depends(require_admin)])
async def admin_create_user(
    body: UserCreatePayload,
    request: Request,
    admin: dict[str, Any] = Depends(require_admin),
) -> dict[str, Any]:
    uid = body.user_id.strip()
    if not uid:
        raise HTTPException(status_code=400, detail="user_id cannot be empty")
    display_name = body.display_name.strip() or uid
    init_bal = body.initial_balance_points
    operator = str(admin.get("sub") or "")

    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT 1 FROM llm_user_account WHERE user_id = %s",
                (uid,),
            )
            if await cur.fetchone() is not None:
                raise HTTPException(status_code=409, detail=f"User '{uid}' already exists")

            await cur.execute(
                """
                INSERT INTO llm_user_account (
                    user_id, display_name, tier, balance_points, daily_limit_points,
                    alert_5m_tokens, is_enabled, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
                RETURNING *
                """,
                (
                    uid,
                    display_name,
                    body.tier,
                    init_bal,
                    body.daily_limit_points,
                    int(body.alert_5m_tokens),
                    bool(body.is_enabled),
                ),
            )
            saved = await cur.fetchone()

            if init_bal > 0:
                await cur.execute(
                    """
                    INSERT INTO llm_credit_ledger (
                        user_id, idempotency_key, delta_points, balance_after_points, reason, operator
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (uid, f"init:{uid}", init_bal, init_bal, "initial_balance", operator),
                )
        await conn.commit()

    await bump_balance_version(request.app.state.redis, uid)
    return {
        "ok": True,
        "item": {
            "user_id": saved["user_id"],
            "display_name": saved["display_name"],
            "tier": saved["tier"],
            "balance_points": format_points_str(saved["balance_points"]),
            "frozen_points": "0",
            "daily_limit_points": format_points_str(saved["daily_limit_points"]),
            "today_used_points": "0",
            "alert_5m_tokens": int(saved["alert_5m_tokens"]),
            "is_enabled": bool(saved["is_enabled"]),
            "keys_count": 0,
            "active_keys_count": 0,
            "updated_at": _iso(saved["updated_at"]),
        },
    }


@router.patch("/admin/api/users/{user_id}", dependencies=[Depends(require_admin)])
async def admin_patch_user(
    user_id: str,
    body: UserPatchPayload,
    request: Request,
) -> dict[str, Any]:
    uid = user_id.strip()
    if not uid:
        raise HTTPException(status_code=400, detail="user_id cannot be empty")

    updates: list[str] = []
    params: list[Any] = []
    if body.display_name is not None:
        updates.append("display_name = %s")
        params.append(body.display_name.strip() or uid)
    if body.tier is not None:
        updates.append("tier = %s")
        params.append(body.tier)
    if body.daily_limit_points is not None:
        updates.append("daily_limit_points = %s")
        params.append(body.daily_limit_points)
    if body.alert_5m_tokens is not None:
        updates.append("alert_5m_tokens = %s")
        params.append(int(body.alert_5m_tokens))
    if body.is_enabled is not None:
        updates.append("is_enabled = %s")
        params.append(bool(body.is_enabled))

    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            if not updates:
                await cur.execute("SELECT * FROM llm_user_account WHERE user_id = %s", (uid,))
            else:
                updates.append("updated_at = NOW()")
                params.append(uid)
                await cur.execute(
                    f"""
                    UPDATE llm_user_account
                    SET {', '.join(updates)}
                    WHERE user_id = %s
                    RETURNING *
                    """,
                    params,
                )
            saved = await cur.fetchone()
            if saved is None:
                raise HTTPException(status_code=404, detail=f"User '{uid}' not found")
        await conn.commit()

    inflight_map = await get_users_inflight_points(request.app.state.redis, [uid])
    frz_pts = inflight_map.get(uid, Decimal("0"))
    return {
        "ok": True,
        "item": {
            "user_id": saved["user_id"],
            "display_name": saved["display_name"],
            "tier": saved["tier"],
            "balance_points": format_points_str(saved["balance_points"]),
            "frozen_points": format_points_str(frz_pts),
            "daily_limit_points": format_points_str(saved["daily_limit_points"]),
            "alert_5m_tokens": int(saved["alert_5m_tokens"]),
            "is_enabled": bool(saved["is_enabled"]),
            "updated_at": _iso(saved["updated_at"]),
        },
    }


@router.post("/admin/api/users/{user_id}/adjust-balance", dependencies=[Depends(require_admin)])
async def admin_adjust_balance(
    user_id: str,
    body: BalanceAdjustPayload,
    request: Request,
    admin: dict[str, Any] = Depends(require_admin),
) -> dict[str, Any]:
    uid = user_id.strip()
    idem_key = body.idempotency_key.strip()
    if not uid or not idem_key:
        raise HTTPException(status_code=400, detail="user_id and idempotency_key cannot be empty")
    if body.delta_points == 0:
        raise HTTPException(status_code=400, detail="delta_points cannot be 0")

    operator = str(admin.get("sub") or "")
    reason = body.reason.strip()
    pool = request.app.state.pool
    deduplicated = False

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT * FROM llm_user_account WHERE user_id = %s FOR UPDATE",
                (uid,),
            )
            existing_user = await cur.fetchone()
            if existing_user is None:
                raise HTTPException(status_code=404, detail=f"User '{uid}' not found")

            await cur.execute(
                "SELECT * FROM llm_credit_ledger WHERE idempotency_key = %s",
                (idem_key,),
            )
            existing_ledger = await cur.fetchone()
            if existing_ledger is not None:
                if existing_ledger["user_id"] != uid:
                    raise HTTPException(
                        status_code=409,
                        detail="idempotency_key already used for a different user",
                    )
                deduplicated = True
                saved_user = existing_user
                ledger_row = existing_ledger
            else:
                new_balance = quantize_points(
                    to_decimal_points(existing_user["balance_points"]) + body.delta_points
                )
                await cur.execute(
                    """
                    UPDATE llm_user_account
                    SET balance_points = %s, updated_at = NOW()
                    WHERE user_id = %s
                    RETURNING *
                    """,
                    (new_balance, uid),
                )
                saved_user = await cur.fetchone()
                await cur.execute(
                    """
                    INSERT INTO llm_credit_ledger (
                        user_id, idempotency_key, delta_points, balance_after_points, reason, operator
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (uid, idem_key, body.delta_points, new_balance, reason, operator),
                )
                ledger_row = await cur.fetchone()
        await conn.commit()

    if not deduplicated:
        await bump_balance_version(request.app.state.redis, uid)

    inflight_map = await get_users_inflight_points(request.app.state.redis, [uid])
    frz_pts = inflight_map.get(uid, Decimal("0"))
    return {
        "ok": True,
        "deduplicated": deduplicated,
        "item": {
            "user_id": saved_user["user_id"],
            "display_name": saved_user["display_name"],
            "tier": saved_user["tier"],
            "balance_points": format_points_str(saved_user["balance_points"]),
            "frozen_points": format_points_str(frz_pts),
            "daily_limit_points": format_points_str(saved_user["daily_limit_points"]),
            "alert_5m_tokens": int(saved_user["alert_5m_tokens"]),
            "is_enabled": bool(saved_user["is_enabled"]),
            "updated_at": _iso(saved_user["updated_at"]),
        },
        "ledger": _serialize_ledger(ledger_row),
    }


@router.get("/admin/api/users/{user_id}/ledger", dependencies=[Depends(require_admin)])
async def admin_user_ledger(
    user_id: str,
    request: Request,
    limit: int = Query(50, ge=1, le=500),
) -> dict[str, Any]:
    uid = user_id.strip()
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT * FROM llm_credit_ledger
                WHERE user_id = %s
                ORDER BY created_at DESC, id DESC
                LIMIT %s
                """,
                (uid, limit),
            )
            rows = await cur.fetchall()
    return {"items": [_serialize_ledger(r) for r in rows]}


@router.get("/admin/api/api-keys", dependencies=[Depends(require_admin)])
async def admin_list_api_keys(request: Request, user_id: str = "") -> dict[str, Any]:
    pool = request.app.state.pool
    uid = user_id.strip()
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            if uid:
                await cur.execute(
                    """
                    SELECT id, user_id, key_name, key_masked, is_enabled, created_at
                    FROM llm_api_key
                    WHERE user_id = %s
                    ORDER BY created_at DESC, id DESC
                    """,
                    (uid,),
                )
            else:
                await cur.execute(
                    """
                    SELECT id, user_id, key_name, key_masked, is_enabled, created_at
                    FROM llm_api_key
                    ORDER BY created_at DESC, id DESC
                    """
                )
            rows = await cur.fetchall()
    return {"items": [_serialize_api_key(r) for r in rows]}


@router.post("/admin/api/api-keys", dependencies=[Depends(require_admin)])
async def admin_create_api_key(body: ApiKeyCreatePayload, request: Request) -> dict[str, Any]:
    uid = body.user_id.strip()
    if not uid:
        raise HTTPException(status_code=400, detail="user_id cannot be empty")
    key_name = body.key_name.strip()

    raw_key, key_hash, key_masked = generate_api_key()
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT 1 FROM llm_user_account WHERE user_id = %s",
                (uid,),
            )
            if await cur.fetchone() is None:
                raise HTTPException(status_code=404, detail=f"User '{uid}' not found")

            await cur.execute(
                """
                INSERT INTO llm_api_key (user_id, key_name, key_hash, key_masked)
                VALUES (%s, %s, %s, %s)
                RETURNING id, user_id, key_name, key_masked, is_enabled, created_at
                """,
                (uid, key_name, key_hash, key_masked),
            )
            saved = await cur.fetchone()
        await conn.commit()

    return {"ok": True, "api_key": raw_key, "item": _serialize_api_key(saved)}


@router.patch("/admin/api/api-keys/{key_id}", dependencies=[Depends(require_admin)])
async def admin_update_api_key(
    key_id: int,
    body: ApiKeyUpdatePayload,
    request: Request,
) -> dict[str, Any]:
    is_enabled_val = bool(body.is_enabled) if body.is_enabled is not None else None
    key_name_val = body.key_name.strip() if body.key_name is not None else None

    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                UPDATE llm_api_key
                SET is_enabled = COALESCE(%s, is_enabled),
                    key_name = COALESCE(%s, key_name)
                WHERE id = %s
                RETURNING id, user_id, key_name, key_masked, is_enabled, created_at
                """,
                (is_enabled_val, key_name_val, key_id),
            )
            saved = await cur.fetchone()
            if saved is None:
                raise HTTPException(status_code=404, detail="API key not found")
        await conn.commit()

    return {"ok": True, "item": _serialize_api_key(saved)}


@router.delete("/admin/api/api-keys/{key_id}", dependencies=[Depends(require_admin)])
async def admin_delete_api_key(key_id: int, request: Request) -> dict[str, Any]:
    pool = request.app.state.pool
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("DELETE FROM llm_api_key WHERE id = %s", (key_id,))
            if cur.rowcount == 0:
                raise HTTPException(status_code=404, detail="API key not found")
        await conn.commit()

    return {"ok": True}
