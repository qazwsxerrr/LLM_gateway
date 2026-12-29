from __future__ import annotations

import asyncio
import codecs
import json
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any, Literal

import httpx
from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from loguru import logger
from psycopg_pool import AsyncConnectionPool

from app.billing import (
    SettlementJob,
    SettlementQueue,
    calc_call_cost_points,
    count_text_tokens,
    estimate_candidate_inflight_points,
    estimate_fallback_prompt_tokens,
    reserve_inflight,
    ensure_candidate_budget,
)
from app.router_cfg import (
    acquire_rpm_slot,
    is_circuit_open,
    record_circuit_failure,
    record_circuit_success,
    resolve_candidates,
    resolve_upstream_url,
)
from app.settings import Settings

_DRAIN_TIMEOUT_SEC = 15.0
_DRAIN_MAX_BYTES = 262144
_MAX_LEADING_SSE_BYTES = 65536
_BACKGROUND_STREAM_TASKS: set[asyncio.Task[Any]] = set()


def _on_background_stream_done(task: asyncio.Task[Any]) -> None:
    _BACKGROUND_STREAM_TASKS.discard(task)
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logger.opt(exception=exc).error("Background stream reader failed")


async def drain_background_streams(timeout_sec: float = 20.0) -> None:
    tasks = list(_BACKGROUND_STREAM_TASKS)
    if not tasks:
        return
    done, pending = await asyncio.wait(tasks, timeout=timeout_sec)
    if pending:
        logger.warning(
            "Cancelling {} unfinished background stream readers after {}s shutdown wait",
            len(pending),
            timeout_sec,
        )
        for t in pending:
            t.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


_USAGE_INDICATOR_KEYS = (
    "prompt_tokens",
    "input_tokens",
    "completion_tokens",
    "output_tokens",
    "total_tokens",
    "cache_read_input_tokens",
    "cache_read_tokens",
    "cached_tokens",
    "prompt_cache_hit_tokens",
    "cache_write_tokens",
    "cache_creation_input_tokens",
    "cache_write_input_tokens",
    "cache_creation_tokens",
    "reasoning_tokens",
)

# (prompt_tokens, completion_tokens, cache_read, cache_write, missing_prompt, missing_completion)
UsageTuple = tuple[int, int, int, int, bool, bool]


def _make_gateway_headers(
    request_id: str,
    actual_model: str,
    used_fallback: bool,
    streaming: bool = False,
) -> dict[str, str]:
    headers = {
        "X-Request-Id": request_id,
        "X-Actual-Model": actual_model,
        "X-Used-Fallback": "true" if used_fallback else "false",
    }
    if streaming:
        headers["X-Accel-Buffering"] = "no"
        headers["Cache-Control"] = "no-cache"
    return headers


def _classify_http_status(
    status_code: int,
) -> Literal["fallback_now", "retryable", "client_error", "ok"]:
    if status_code in (401, 402, 403, 404):
        return "fallback_now"
    if status_code in (408, 429) or status_code >= 500:
        return "retryable"
    if 400 <= status_code < 500:
        return "client_error"
    return "ok"


def _extract_payload_error(data: Any) -> str | None:
    if not isinstance(data, dict):
        return None
    err = data.get("error")
    if not err:
        return None
    if any(data.get(k) for k in ("choices", "data", "results")):
        return None
    if isinstance(err, dict):
        msg = err.get("message") or err.get("detail") or err.get("code") or json.dumps(
            err, ensure_ascii=False
        )
        return str(msg)[:500]
    return str(err)[:500]


def _to_nonneg_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        return max(0, int(val))
    except (TypeError, ValueError):
        return None


def extract_usage_from_obj(obj: Any) -> UsageTuple | None:
    if not isinstance(obj, dict):
        return None
    u = obj.get("usage")
    if not isinstance(u, dict):
        resp_obj = obj.get("response")
        if isinstance(resp_obj, dict):
            u = resp_obj.get("usage")
    if not isinstance(u, dict):
        return None

    has_fields = any(u.get(k) is not None for k in _USAGE_INDICATOR_KEYS) or any(
        isinstance(u.get(k), dict)
        for k in (
            "prompt_tokens_details",
            "input_tokens_details",
            "completion_tokens_details",
            "output_tokens_details",
        )
    )
    if not has_fields:
        return None

    raw_prompt = _to_nonneg_int(u.get("prompt_tokens"))
    raw_input = _to_nonneg_int(u.get("input_tokens"))
    raw_completion = _to_nonneg_int(u.get("completion_tokens"))
    raw_output = _to_nonneg_int(u.get("output_tokens"))
    raw_total = _to_nonneg_int(u.get("total_tokens"))

    p_details = u.get("prompt_tokens_details")
    if not isinstance(p_details, dict):
        p_details = (
            u.get("input_tokens_details")
            if isinstance(u.get("input_tokens_details"), dict)
            else None
        )

    cache_read: int | None = None
    if p_details is not None:
        cache_read = _to_nonneg_int(p_details.get("cached_tokens"))
    if cache_read is None:
        for key in (
            "cache_read_input_tokens",
            "cache_read_tokens",
            "cached_tokens",
            "prompt_cache_hit_tokens",
        ):
            cache_read = _to_nonneg_int(u.get(key))
            if cache_read is not None:
                break
    c_read = cache_read or 0

    cache_write: int | None = None
    if p_details is not None:
        cache_write = _to_nonneg_int(p_details.get("cache_write_tokens"))
        if cache_write is None:
            cache_write = _to_nonneg_int(p_details.get("cache_creation_tokens"))
    if cache_write is None:
        for key in (
            "cache_write_tokens",
            "cache_creation_input_tokens",
            "cache_write_input_tokens",
            "cache_creation_tokens",
        ):
            cache_write = _to_nonneg_int(u.get(key))
            if cache_write is not None:
                break
    c_write = cache_write or 0

    prompt_known = raw_prompt is not None or raw_input is not None
    comp_known = raw_completion is not None or raw_output is not None

    c_tok = 0
    missing_completion = False
    if raw_completion is not None:
        c_tok = raw_completion
    elif raw_output is not None:
        c_tok = raw_output
    else:
        missing_completion = True

    p_tok = 0
    missing_prompt = False
    if raw_prompt is not None:
        p_tok = raw_prompt
    elif raw_input is not None:
        p_tok = raw_input
        is_anthropic_flat = (
            not isinstance(u.get("input_tokens_details"), dict)
            and not isinstance(u.get("prompt_tokens_details"), dict)
            and (
                u.get("cache_read_input_tokens") is not None
                or u.get("cache_creation_input_tokens") is not None
            )
        )
        if is_anthropic_flat:
            p_tok = raw_input + c_read + c_write
    else:
        missing_prompt = True

    # Derive missing side from total_tokens only when mathematically unambiguous
    if missing_prompt and comp_known and raw_total is not None and raw_total >= c_tok:
        p_tok = raw_total - c_tok
        missing_prompt = False
    elif missing_prompt and not comp_known and raw_total is not None:
        p_tok = raw_total
        missing_prompt = False
        missing_completion = False
    elif missing_completion and prompt_known and raw_total is not None and raw_total >= p_tok:
        c_tok = raw_total - p_tok
        missing_completion = False

    c_details = u.get("completion_tokens_details")
    if not isinstance(c_details, dict):
        c_details = (
            u.get("output_tokens_details")
            if isinstance(u.get("output_tokens_details"), dict)
            else None
        )
    reasoning = _to_nonneg_int(u.get("reasoning_tokens"))
    if reasoning is None and c_details is not None:
        reasoning = _to_nonneg_int(c_details.get("reasoning_tokens"))
    if reasoning and raw_total is not None and raw_total >= p_tok + c_tok + reasoning:
        c_tok += reasoning

    if (
        p_tok == 0
        and c_tok == 0
        and c_read == 0
        and c_write == 0
        and missing_prompt
        and missing_completion
    ):
        return None
    if p_tok == 0 and c_tok == 0 and c_read == 0 and c_write == 0 and raw_total == 0:
        return None
    return p_tok, c_tok, c_read, c_write, missing_prompt, missing_completion


def merge_usage_non_zero(
    prev: UsageTuple | None,
    incoming: UsageTuple | None,
) -> UsageTuple | None:
    if incoming is None:
        return prev
    if prev is None:
        return incoming

    p_tok = prev[0] if (incoming[4] or (incoming[0] == 0 and prev[0] > 0)) else incoming[0]
    c_tok = prev[1] if (incoming[5] or (incoming[1] == 0 and prev[1] > 0)) else incoming[1]
    c_read = incoming[2] if incoming[2] > 0 else prev[2]
    c_write = incoming[3] if incoming[3] > 0 else prev[3]
    missing_prompt = prev[4] and incoming[4]
    missing_completion = prev[5] and incoming[5]
    return p_tok, c_tok, c_read, c_write, missing_prompt, missing_completion


def _estimate_completion_tokens_from_data(data: Any) -> int:
    if not isinstance(data, dict):
        return 0
    parts: list[str] = []
    for choice in data.get("choices") or []:
        if not isinstance(choice, dict):
            continue
        msg = choice.get("message")
        if isinstance(msg, dict):
            for key in ("content", "reasoning_content"):
                val = msg.get(key)
                if isinstance(val, str) and val:
                    parts.append(val)
            for tc in msg.get("tool_calls") or []:
                fn = (tc.get("function") if isinstance(tc, dict) else None) or {}
                if isinstance(fn.get("arguments"), str) and fn["arguments"]:
                    parts.append(fn["arguments"])
            fc = msg.get("function_call")
            if isinstance(fc, dict) and isinstance(fc.get("arguments"), str) and fc["arguments"]:
                parts.append(fc["arguments"])
        elif isinstance(choice.get("text"), str):
            parts.append(choice["text"])
    return count_text_tokens("".join(parts)) if parts else 0


def _extract_non_stream_usage(
    model_cfg: dict[str, Any],
    data: Any,
    payload: dict[str, Any],
    raw_body_len: int,
) -> tuple[int, int, int, int, str]:
    extracted = extract_usage_from_obj(data)
    if extracted is not None:
        p_tok, c_tok, c_read, c_write, missing_p, missing_c = extracted
        used_fallback = False
        if missing_p and model_cfg["billing_mode"] != "per_call":
            p_tok = estimate_fallback_prompt_tokens(model_cfg["endpoint_type"], payload, raw_body_len)
            used_fallback = True
        if missing_c and model_cfg["endpoint_type"] == "chat" and model_cfg["billing_mode"] != "per_call":
            c_tok = _estimate_completion_tokens_from_data(data)
            used_fallback = True
        return p_tok, c_tok, c_read, c_write, ("tiktoken_fallback" if used_fallback else "upstream")

    if model_cfg["billing_mode"] == "per_call":
        return 0, 0, 0, 0, "upstream"

    p_tok = estimate_fallback_prompt_tokens(model_cfg["endpoint_type"], payload, raw_body_len)
    c_tok = _estimate_completion_tokens_from_data(data) if model_cfg["endpoint_type"] == "chat" else 0
    return p_tok, c_tok, 0, 0, "tiktoken_fallback"


def _has_nonempty_tool_call(tc: Any) -> bool:
    if not isinstance(tc, dict):
        return False
    tc_id = tc.get("id")
    if isinstance(tc_id, str) and tc_id.strip():
        return True
    fn = tc.get("function")
    if isinstance(fn, dict):
        name = fn.get("name")
        args = fn.get("arguments")
        if (isinstance(name, str) and name.strip()) or (isinstance(args, str) and args):
            return True
    return False


def _has_nonempty_function_call(fc: Any) -> bool:
    if not isinstance(fc, dict):
        return False
    name = fc.get("name")
    args = fc.get("arguments")
    return (isinstance(name, str) and bool(name.strip())) or (isinstance(args, str) and bool(args))


def _validate_non_stream_chat_payload(data: Any) -> str | None:
    if not isinstance(data, dict):
        return "Chat HTTP 200 response must be a JSON object"
    output = data.get("output")
    if isinstance(output, list) and len(output) > 0:
        return None
    choices = data.get("choices")
    if isinstance(choices, list):
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            if isinstance(choice.get("text"), str) and choice["text"]:
                return None
            msg = choice.get("message")
            if isinstance(msg, dict):
                if any(
                    isinstance(msg.get(k), str) and bool(msg[k])
                    for k in ("content", "reasoning_content", "refusal")
                ):
                    return None
                if isinstance(msg.get("content"), list) and len(msg["content"]) > 0:
                    return None
                if any(_has_nonempty_tool_call(tc) for tc in (msg.get("tool_calls") or [])):
                    return None
                if _has_nonempty_function_call(msg.get("function_call")):
                    return None
    return "Chat HTTP 200 response missing valid choices/content"


@dataclass
class _SseParseState:
    saw_data_line: bool = False
    saw_valid_event: bool = False
    saw_done: bool = False
    saw_usage: bool = False
    saw_finish_reason: bool = False
    first_error_msg: str | None = None
    invalid_json_err: str | None = None
    upstream_usage: UsageTuple | None = None
    collected_parts: list[str] = field(default_factory=list)


def _parse_sse_line(raw_line: str, state: _SseParseState) -> None:
    line = raw_line.strip()
    if not line or line.startswith(":"):
        return
    if not line.startswith("data:"):
        return
    payload_str = line[5:].strip()
    if not payload_str:
        return
    state.saw_data_line = True
    if payload_str == "[DONE]":
        state.saw_done = True
        return
    try:
        obj = json.loads(payload_str)
    except json.JSONDecodeError:
        if state.invalid_json_err is None:
            state.invalid_json_err = f"Invalid SSE JSON: {payload_str[:200]}"
        return
    if not isinstance(obj, dict):
        if state.invalid_json_err is None:
            state.invalid_json_err = "SSE JSON payload must be an object"
        return

    err_msg = _extract_payload_error(obj)
    if err_msg is not None:
        if state.first_error_msg is None:
            state.first_error_msg = err_msg
        return

    if obj.get("type") == "error":
        if state.first_error_msg is None:
            state.first_error_msg = str(obj.get("message") or obj)[:500]
        return

    extracted = extract_usage_from_obj(obj)
    if extracted is not None:
        state.saw_usage = True
        state.upstream_usage = merge_usage_non_zero(state.upstream_usage, extracted)

    if obj.get("type") in ("response.completed", "message_stop"):
        state.saw_finish_reason = True
    elif obj.get("type") == "content_block_delta":
        delta_obj = obj.get("delta")
        if isinstance(delta_obj, dict):
            for key in ("text", "partial_json", "thinking"):
                val = delta_obj.get(key)
                if isinstance(val, str) and val:
                    state.collected_parts.append(val)
                    state.saw_valid_event = True

    if isinstance(obj.get("delta"), str) and obj["delta"]:
        state.collected_parts.append(obj["delta"])
        state.saw_valid_event = True

    for choice in obj.get("choices") or []:
        if not isinstance(choice, dict):
            continue
        if choice.get("finish_reason"):
            state.saw_finish_reason = True
        if isinstance(choice.get("text"), str) and choice["text"]:
            state.collected_parts.append(choice["text"])
            state.saw_valid_event = True
        delta = choice.get("delta")
        if isinstance(delta, dict):
            for key in ("content", "reasoning_content", "refusal"):
                val = delta.get(key)
                if isinstance(val, str) and val:
                    state.collected_parts.append(val)
                    state.saw_valid_event = True
            for tc in delta.get("tool_calls") or []:
                if _has_nonempty_tool_call(tc):
                    state.saw_valid_event = True
                fn = (tc.get("function") if isinstance(tc, dict) else None) or {}
                if isinstance(fn.get("arguments"), str) and fn["arguments"]:
                    state.collected_parts.append(fn["arguments"])
            fc = delta.get("function_call")
            if _has_nonempty_function_call(fc):
                state.saw_valid_event = True
                if isinstance(fc.get("arguments"), str) and fc["arguments"]:
                    state.collected_parts.append(fc["arguments"])


def _prepare_upstream_payload(
    payload: dict[str, Any],
    model_cfg: dict[str, Any],
    *,
    route_kind: str,
    streaming: bool,
) -> dict[str, Any]:
    out = dict(payload)
    if route_kind != "ext_custom" or "model" in out:
        out["model"] = model_cfg["upstream_model"]
    if streaming:
        so = dict(out.get("stream_options") or {})
        so["include_usage"] = True
        out["stream_options"] = so
    return out


async def record_channel_call(
    pool: AsyncConnectionPool,
    *,
    request_id: str | None = None,
    model_name: str,
    is_success: bool,
    http_status: int | None,
    ttft_ms: int | None,
    latency_ms: int,
    error_msg: str | None = None,
) -> None:
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO llm_channel_log (
                    request_id, model_name, is_success, http_status, ttft_ms, latency_ms, error_msg
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    request_id,
                    model_name,
                    bool(is_success),
                    int(http_status) if http_status is not None else None,
                    int(ttft_ms) if ttft_ms is not None else None,
                    max(0, int(latency_ms)),
                    (error_msg or "")[:500] if error_msg else None,
                ),
            )
        await conn.commit()


async def _safe_record_channel_call(pool: AsyncConnectionPool, **kwargs: Any) -> None:
    try:
        await record_channel_call(pool, **kwargs)
    except Exception:
        logger.exception(
            "Channel telemetry write failed (isolated from billing) model={} request_id={}",
            kwargs.get("model_name"),
            kwargs.get("request_id"),
        )


async def proxy_request(
    request: Request,
    user: dict[str, Any],
    payload: dict[str, Any],
    *,
    requested_model: str,
    expected_endpoint_type: str | None,
    route_kind: str,
    allow_stream: bool = False,
) -> Response:
    settings: Settings = request.app.state.settings
    pool: AsyncConnectionPool = request.app.state.pool
    redis = request.app.state.redis
    http_client: httpx.AsyncClient = request.app.state.http_client
    settlement_queue: SettlementQueue = request.app.state.settlement_queue

    raw_body_len = len(await request.body())

    candidates, _is_group = await resolve_candidates(
        pool,
        user,
        requested_model,
        expected_endpoint_type=expected_endpoint_type,
    )

    original_primary_name = candidates[0]["model_name"]
    if len(candidates) > 1:
        healthy: list[dict[str, Any]] = []
        for c in candidates:
            if not await is_circuit_open(redis, c["model_name"]):
                healthy.append(c)
        if healthy:
            candidates = healthy

    streaming = bool(allow_stream and payload.get("stream") is True)
    estimates = [estimate_candidate_inflight_points(c, payload, raw_body_len) for c in candidates]
    primary_cfg = candidates[0]
    primary_est = estimates[0][0]
    units = estimates[0][1]
    is_primary_fixed = primary_cfg["billing_mode"] == "per_call"

    request_id = f"req_{uuid.uuid4().hex}"
    key_name = str(user.get("api_key_name") or "")
    t0 = time.perf_counter()

    reservation = await reserve_inflight(
        pool,
        redis,
        request_id=request_id,
        user=user,
        estimate_points=primary_est,
        is_fixed_call_price=is_primary_fixed,
    )

    try:
        last_status = 502
        last_error = "Upstream request failed"
        last_model = primary_cfg["model_name"]
        last_used_fb = False

        for idx, cfg in enumerate(candidates):
            used_fb = idx > 0 or cfg["model_name"] != original_primary_name
            last_model = cfg["model_name"]
            last_used_fb = used_fb

            # Re-verify exact budget before dispatching to a per_call candidate (prevents mixed-group overdraft)
            if cfg["billing_mode"] == "per_call":
                exact_call_cost = calc_call_cost_points(units, cfg["call_points"])
                try:
                    await ensure_candidate_budget(
                        pool,
                        redis,
                        reservation=reservation,
                        user_id=user["user_id"],
                        required_points=exact_call_cost,
                        is_fixed_call_price=True,
                    )
                except HTTPException as exc:
                    await settlement_queue.submit(
                        SettlementJob(
                            request_id=request_id,
                            user_id=user["user_id"],
                            key_name=key_name,
                            requested_model=requested_model,
                            actual_model=cfg["model_name"],
                            used_fallback=used_fb,
                            endpoint_type=cfg["endpoint_type"],
                            status="failed",
                            http_status=exc.status_code,
                            latency_ms=(time.perf_counter() - t0) * 1000.0,
                            error_msg=str(exc.detail),
                            reservation=reservation,
                        )
                    )
                    raise
            elif idx > 0:
                cand_est, _ = estimates[idx]
                if cand_est > reservation.estimate_points:
                    try:
                        await ensure_candidate_budget(
                            pool,
                            redis,
                            reservation=reservation,
                            user_id=user["user_id"],
                            required_points=cand_est,
                            is_fixed_call_price=False,
                        )
                    except HTTPException:
                        continue

            api_key = settings.resolve_api_key(cfg["api_key_env"])
            headers: dict[str, str] = {"Content-Type": "application/json"}
            if api_key:
                headers["Authorization"] = f"Bearer {api_key}"

            url = resolve_upstream_url(cfg, route_kind=route_kind)
            up_payload = _prepare_upstream_payload(
                payload, cfg, route_kind=route_kind, streaming=streaming
            )
            max_retries = max(0, int(cfg.get("max_retries") or 0))
            timeout_sec = float(cfg.get("timeout_sec") or 30.0)

            for attempt in range(max_retries + 1):
                if not await acquire_rpm_slot(redis, cfg["model_name"], int(cfg["rpm_limit"])):
                    last_status = 429
                    last_error = f"Model '{cfg['model_name']}' exceeded RPM limit ({cfg['rpm_limit']}/min)"
                    logger.warning(
                        "RPM limit exceeded for model={} request_id={} candidate_idx={} attempt={}",
                        cfg["model_name"],
                        request_id,
                        idx,
                        attempt,
                    )
                    break

                attempt_t0 = time.perf_counter()

                if streaming:
                    resp: httpx.Response | None = None
                    try:
                        req = http_client.build_request(
                            "POST",
                            url,
                            json=up_payload,
                            headers=headers,
                            timeout=timeout_sec,
                        )
                        resp = await http_client.send(req, stream=True)
                    except httpx.RequestError as exc:
                        attempt_ms = max(0, int(round((time.perf_counter() - attempt_t0) * 1000.0)))
                        last_status = 504 if isinstance(exc, httpx.TimeoutException) else 502
                        last_error = f"{type(exc).__name__}: {exc}"
                        logger.warning(
                            "Upstream stream error model={} attempt={} err={}",
                            cfg["model_name"],
                            attempt,
                            last_error,
                        )
                        await record_circuit_failure(redis, cfg["model_name"])
                        await _safe_record_channel_call(
                            pool,
                            request_id=request_id,
                            model_name=cfg["model_name"],
                            is_success=False,
                            http_status=None,
                            ttft_ms=None,
                            latency_ms=attempt_ms,
                            error_msg=last_error,
                        )
                        if attempt < max_retries:
                            await asyncio.sleep(0.15 * (attempt + 1))
                        continue

                    status_code = resp.status_code
                    cls = _classify_http_status(status_code)

                    if cls in ("fallback_now", "retryable"):
                        try:
                            raw_err = (await resp.aread()).decode("utf-8", errors="replace")[:500]
                        except httpx.RequestError as exc:
                            raw_err = f"{type(exc).__name__}: {exc}"
                        finally:
                            await resp.aclose()
                        attempt_ms = max(0, int(round((time.perf_counter() - attempt_t0) * 1000.0)))
                        err_msg = raw_err or f"Upstream HTTP {status_code}"
                        last_status = 502 if cls == "fallback_now" else status_code
                        last_error = (
                            f"Upstream HTTP {status_code}: {err_msg}"
                            if cls == "fallback_now"
                            else err_msg
                        )
                        logger.warning(
                            "Upstream {} model={} status={} attempt={} err={}",
                            cls,
                            cfg["model_name"],
                            status_code,
                            attempt,
                            err_msg,
                        )
                        if status_code != 429:
                            await record_circuit_failure(redis, cfg["model_name"])
                        await _safe_record_channel_call(
                            pool,
                            request_id=request_id,
                            model_name=cfg["model_name"],
                            is_success=False,
                            http_status=status_code,
                            ttft_ms=None,
                            latency_ms=attempt_ms,
                            error_msg=err_msg,
                        )
                        if cls == "fallback_now":
                            break
                        if attempt < max_retries:
                            await asyncio.sleep(0.15 * (attempt + 1))
                        continue

                    if cls == "client_error":
                        media_type = resp.headers.get("content-type", "application/json")
                        try:
                            raw_body = await resp.aread()
                        finally:
                            await resp.aclose()
                        await settlement_queue.submit(
                            SettlementJob(
                                request_id=request_id,
                                user_id=user["user_id"],
                                key_name=key_name,
                                requested_model=requested_model,
                                actual_model=cfg["model_name"],
                                used_fallback=used_fb,
                                endpoint_type=cfg["endpoint_type"],
                                status="failed",
                                http_status=status_code,
                                latency_ms=(time.perf_counter() - t0) * 1000.0,
                                error_msg=raw_body.decode("utf-8", errors="replace")[:500],
                                reservation=reservation,
                            )
                        )
                        return Response(
                            content=raw_body,
                            status_code=status_code,
                            media_type=media_type,
                            headers=_make_gateway_headers(request_id, cfg["model_name"], used_fb),
                        )

                    # Read leading bytes until we observe a valid SSE data event (skipping comments/heartbeats)
                    raw_iter = resp.aiter_bytes()
                    state = _SseParseState()
                    decoder = codecs.getincrementaldecoder("utf-8")("ignore")
                    line_buf = ""
                    buffered_chunks: list[bytes] = []
                    leading_bytes = 0
                    first_read_err: str | None = None
                    first_read_exc_status = 502

                    stop_leading = False
                    try:
                        async for chunk in raw_iter:
                            if not chunk:
                                continue
                            buffered_chunks.append(chunk)
                            leading_bytes += len(chunk)
                            line_buf += decoder.decode(chunk)
                            while "\n" in line_buf:
                                line, line_buf = line_buf.split("\n", 1)
                                _parse_sse_line(line, state)
                                if (
                                    state.saw_valid_event
                                    or state.first_error_msg is not None
                                    or state.invalid_json_err is not None
                                    or state.saw_done
                                ):
                                    stop_leading = True
                                    break
                            if stop_leading:
                                break
                            if leading_bytes > _MAX_LEADING_SSE_BYTES:
                                first_read_err = "Exceeded leading SSE comment limit"
                                break
                    except httpx.RequestError as exc:
                        first_read_exc_status = (
                            504 if isinstance(exc, httpx.TimeoutException) else 502
                        )
                        first_read_err = f"{type(exc).__name__}: {exc}"

                    if first_read_err is None and not (
                        state.saw_valid_event
                        or state.first_error_msg is not None
                        or state.invalid_json_err is not None
                        or state.saw_done
                    ):
                        # EOF before newline: flush remaining buffered text
                        tail = decoder.decode(b"", final=True)
                        if tail:
                            line_buf += tail
                        if line_buf.strip():
                            _parse_sse_line(line_buf, state)
                            line_buf = ""

                    invalid_stream_reason: str | None = first_read_err
                    if invalid_stream_reason is None:
                        if state.first_error_msg is not None and not state.saw_valid_event:
                            invalid_stream_reason = f"SSE error event: {state.first_error_msg}"
                        elif state.invalid_json_err is not None and not state.saw_valid_event:
                            invalid_stream_reason = state.invalid_json_err
                        elif not state.saw_valid_event and state.saw_done:
                            invalid_stream_reason = "SSE stream returned [DONE] without content"
                        elif not state.saw_valid_event:
                            invalid_stream_reason = (
                                "SSE stream ended without valid output"
                                if buffered_chunks
                                else "Empty HTTP 200 stream"
                            )

                    if invalid_stream_reason is not None:
                        await resp.aclose()
                        attempt_ms = max(0, int(round((time.perf_counter() - attempt_t0) * 1000.0)))
                        last_status = first_read_exc_status
                        last_error = invalid_stream_reason
                        logger.warning(
                            "Upstream invalid stream model={} status={} attempt={} err={}",
                            cfg["model_name"],
                            status_code,
                            attempt,
                            invalid_stream_reason,
                        )
                        await record_circuit_failure(redis, cfg["model_name"])
                        await _safe_record_channel_call(
                            pool,
                            request_id=request_id,
                            model_name=cfg["model_name"],
                            is_success=False,
                            http_status=None if first_read_err else status_code,
                            ttft_ms=None,
                            latency_ms=attempt_ms,
                            error_msg=invalid_stream_reason,
                        )
                        if attempt < max_retries:
                            await asyncio.sleep(0.15 * (attempt + 1))
                        continue

                    ttft_ms = max(1, int(round((time.perf_counter() - attempt_t0) * 1000.0)))
                    active_resp = resp
                    active_cfg = cfg
                    active_used_fb = used_fb
                    active_ttft_ms = ttft_ms
                    active_attempt_t0 = attempt_t0

                    chunk_queue: asyncio.Queue[bytes | None] = asyncio.Queue(maxsize=32)
                    disconnect_event = asyncio.Event()
                    client_disconnected = False

                    async def _enqueue_item(item: bytes | None) -> bool:
                        if disconnect_event.is_set():
                            return False
                        try:
                            chunk_queue.put_nowait(item)
                            return True
                        except asyncio.QueueFull:
                            pass
                        put_task = asyncio.create_task(chunk_queue.put(item))
                        wait_disc = asyncio.create_task(disconnect_event.wait())
                        try:
                            done, pending = await asyncio.wait(
                                {put_task, wait_disc},
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                            for t in pending:
                                t.cancel()
                            if pending:
                                await asyncio.gather(*pending, return_exceptions=True)
                            return (
                                put_task in done
                                and not put_task.cancelled()
                                and not disconnect_event.is_set()
                            )
                        except BaseException:
                            for t in (put_task, wait_disc):
                                if not t.done():
                                    t.cancel()
                            await asyncio.gather(put_task, wait_disc, return_exceptions=True)
                            raise

                    async def _upstream_reader() -> None:
                        nonlocal line_buf
                        stream_error: str | None = None
                        disc_task = asyncio.create_task(disconnect_event.wait())
                        pending_next: asyncio.Task[bytes | None] | None = None

                        def _feed_chunk(raw: bytes) -> None:
                            nonlocal line_buf
                            line_buf += decoder.decode(raw)
                            while "\n" in line_buf:
                                line, line_buf = line_buf.split("\n", 1)
                                _parse_sse_line(line, state)

                        try:
                            while "\n" in line_buf:
                                line, line_buf = line_buf.split("\n", 1)
                                _parse_sse_line(line, state)
                            while not disconnect_event.is_set() and not state.saw_done:
                                next_task: asyncio.Task[bytes | None] = asyncio.create_task(
                                    anext(raw_iter, None)
                                )
                                done, _ = await asyncio.wait(
                                    {next_task, disc_task},
                                    return_when=asyncio.FIRST_COMPLETED,
                                )
                                if next_task in done:
                                    try:
                                        chunk = next_task.result()
                                    except httpx.RequestError as exc:
                                        stream_error = f"{type(exc).__name__}: {exc}"
                                        logger.warning(
                                            "Upstream stream read error model={} request_id={} err={}",
                                            active_cfg["model_name"],
                                            request_id,
                                            stream_error,
                                        )
                                        break
                                    if chunk is None:
                                        break
                                    if not chunk:
                                        continue
                                    _feed_chunk(chunk)
                                    if not await _enqueue_item(chunk):
                                        break
                                else:
                                    pending_next = next_task
                                    break

                            if (
                                disconnect_event.is_set()
                                and state.upstream_usage is None
                                and stream_error is None
                                and not state.saw_done
                            ):
                                drained_bytes = 0
                                try:
                                    async with asyncio.timeout(_DRAIN_TIMEOUT_SEC):
                                        if pending_next is not None:
                                            first_drained = await pending_next
                                            pending_next = None
                                            if first_drained is None:
                                                should_continue = False
                                            else:
                                                if first_drained:
                                                    drained_bytes += len(first_drained)
                                                    _feed_chunk(first_drained)
                                                should_continue = True
                                        else:
                                            should_continue = True

                                        if (
                                            should_continue
                                            and state.upstream_usage is None
                                            and not state.saw_done
                                            and drained_bytes < _DRAIN_MAX_BYTES
                                        ):
                                            async for chunk in raw_iter:
                                                if not chunk:
                                                    continue
                                                drained_bytes += len(chunk)
                                                _feed_chunk(chunk)
                                                if state.upstream_usage is not None or state.saw_done:
                                                    break
                                                if drained_bytes >= _DRAIN_MAX_BYTES:
                                                    break
                                except (
                                    TimeoutError,
                                    httpx.RequestError,
                                    asyncio.CancelledError,
                                    StopAsyncIteration,
                                ):
                                    pass
                                except Exception as exc:
                                    logger.debug(
                                        "Bounded drain stopped request_id={}: {}",
                                        request_id,
                                        exc,
                                    )
                        finally:
                            if pending_next is not None:
                                if not pending_next.done():
                                    pending_next.cancel()
                                await asyncio.gather(pending_next, return_exceptions=True)
                            if not disc_task.done():
                                disc_task.cancel()
                            await asyncio.gather(disc_task, return_exceptions=True)

                            try:
                                try:
                                    await active_resp.aclose()
                                except Exception:
                                    pass

                                tail = decoder.decode(b"", final=True)
                                if tail:
                                    line_buf += tail
                                while "\n" in line_buf:
                                    line, line_buf = line_buf.split("\n", 1)
                                    _parse_sse_line(line, state)
                                if line_buf.strip():
                                    _parse_sse_line(line_buf, state)
                                    line_buf = ""

                                if state.upstream_usage is not None:
                                    p_tok, c_tok, c_read, c_write, miss_p, miss_c = (
                                        state.upstream_usage
                                    )
                                    used_fb_tok = False
                                    if miss_p and active_cfg["billing_mode"] != "per_call":
                                        p_tok = estimate_fallback_prompt_tokens(
                                            active_cfg["endpoint_type"], payload, raw_body_len
                                        )
                                        used_fb_tok = True
                                    if (
                                        miss_c
                                        and active_cfg["endpoint_type"] == "chat"
                                        and active_cfg["billing_mode"] != "per_call"
                                    ):
                                        c_tok = (
                                            count_text_tokens("".join(state.collected_parts))
                                            if state.collected_parts
                                            else 0
                                        )
                                        used_fb_tok = True
                                    u_src = "tiktoken_fallback" if used_fb_tok else "upstream"
                                elif active_cfg["billing_mode"] == "per_call":
                                    p_tok, c_tok, c_read, c_write, u_src = 0, 0, 0, 0, "upstream"
                                else:
                                    p_tok = estimate_fallback_prompt_tokens(
                                        active_cfg["endpoint_type"], payload, raw_body_len
                                    )
                                    c_tok = (
                                        count_text_tokens("".join(state.collected_parts))
                                        if state.collected_parts
                                        else 0
                                    )
                                    c_read, c_write = 0, 0
                                    u_src = "tiktoken_fallback"

                                is_truncated = (not client_disconnected) and (
                                    stream_error is not None
                                    or state.first_error_msg is not None
                                    or (
                                        state.saw_data_line
                                        and not (
                                            state.saw_done
                                            or state.saw_usage
                                            or state.saw_finish_reason
                                        )
                                    )
                                )
                                channel_err = (
                                    stream_error
                                    if stream_error is not None
                                    else (
                                        f"SSE error event: {state.first_error_msg}"
                                        if state.first_error_msg is not None
                                        else (
                                            "Stream truncated before completion"
                                            if is_truncated
                                            else None
                                        )
                                    )
                                )

                                total_ms = (time.perf_counter() - t0) * 1000.0
                                hop_ms = max(
                                    active_ttft_ms,
                                    int(round((time.perf_counter() - active_attempt_t0) * 1000.0)),
                                )

                                # Settlement ALWAYS runs before channel telemetry
                                await settlement_queue.submit(
                                    SettlementJob.from_model_cfg(
                                        request_id=request_id,
                                        user_id=user["user_id"],
                                        key_name=key_name,
                                        requested_model=requested_model,
                                        actual_model_cfg=active_cfg,
                                        used_fallback=active_used_fb,
                                        prompt_tokens=p_tok,
                                        cached_tokens=c_read,
                                        cache_write_tokens=c_write,
                                        completion_tokens=c_tok,
                                        usage_source=u_src,
                                        units=units,
                                        http_status=active_resp.status_code,
                                        latency_ms=total_ms,
                                        error_msg=channel_err,
                                        reservation=reservation,
                                    )
                                )

                                if is_truncated:
                                    await record_circuit_failure(redis, active_cfg["model_name"])
                                else:
                                    await record_circuit_success(redis, active_cfg["model_name"])

                                await _safe_record_channel_call(
                                    pool,
                                    request_id=request_id,
                                    model_name=active_cfg["model_name"],
                                    is_success=not is_truncated,
                                    http_status=active_resp.status_code,
                                    ttft_ms=active_ttft_ms,
                                    latency_ms=hop_ms,
                                    error_msg=channel_err,
                                )
                            finally:
                                await reservation.close_if_not_handed_off()
                                await _enqueue_item(None)

                    reader_task = asyncio.create_task(_upstream_reader())
                    _BACKGROUND_STREAM_TASKS.add(reader_task)
                    reader_task.add_done_callback(_on_background_stream_done)

                    initial_chunks = list(buffered_chunks)

                    async def sse_stream() -> AsyncIterator[bytes]:
                        nonlocal client_disconnected
                        reached_eof = False
                        try:
                            for initial in initial_chunks:
                                yield initial
                            while True:
                                item = await chunk_queue.get()
                                if item is None:
                                    reached_eof = True
                                    break
                                yield item
                        finally:
                            if not reached_eof:
                                client_disconnected = True
                                disconnect_event.set()

                    return StreamingResponse(
                        sse_stream(),
                        status_code=active_resp.status_code,
                        media_type="text/event-stream",
                        headers=_make_gateway_headers(
                            request_id,
                            active_cfg["model_name"],
                            active_used_fb,
                            streaming=True,
                        ),
                    )

                # Non-streaming path
                try:
                    resp = await http_client.post(
                        url,
                        json=up_payload,
                        headers=headers,
                        timeout=timeout_sec,
                    )
                except httpx.RequestError as exc:
                    attempt_ms = max(0, int(round((time.perf_counter() - attempt_t0) * 1000.0)))
                    last_status = 504 if isinstance(exc, httpx.TimeoutException) else 502
                    last_error = f"{type(exc).__name__}: {exc}"
                    logger.warning(
                        "Upstream request error model={} attempt={} err={}",
                        cfg["model_name"],
                        attempt,
                        last_error,
                    )
                    await record_circuit_failure(redis, cfg["model_name"])
                    await _safe_record_channel_call(
                        pool,
                        request_id=request_id,
                        model_name=cfg["model_name"],
                        is_success=False,
                        http_status=None,
                        ttft_ms=None,
                        latency_ms=attempt_ms,
                        error_msg=last_error,
                    )
                    if attempt < max_retries:
                        await asyncio.sleep(0.15 * (attempt + 1))
                    continue

                attempt_ms = max(0, int(round((time.perf_counter() - attempt_t0) * 1000.0)))
                status_code = resp.status_code
                cls = _classify_http_status(status_code)

                if cls in ("fallback_now", "retryable"):
                    err_msg = resp.text[:500] or f"Upstream HTTP {status_code}"
                    last_status = 502 if cls == "fallback_now" else status_code
                    last_error = (
                        f"Upstream HTTP {status_code}: {err_msg}"
                        if cls == "fallback_now"
                        else err_msg
                    )
                    logger.warning(
                        "Upstream {} model={} status={} attempt={} err={}",
                        cls,
                        cfg["model_name"],
                        status_code,
                        attempt,
                        err_msg,
                    )
                    if status_code != 429:
                        await record_circuit_failure(redis, cfg["model_name"])
                    await _safe_record_channel_call(
                        pool,
                        request_id=request_id,
                        model_name=cfg["model_name"],
                        is_success=False,
                        http_status=status_code,
                        ttft_ms=None,
                        latency_ms=attempt_ms,
                        error_msg=err_msg,
                    )
                    if cls == "fallback_now":
                        break
                    if attempt < max_retries:
                        await asyncio.sleep(0.15 * (attempt + 1))
                    continue

                if cls == "client_error":
                    await settlement_queue.submit(
                        SettlementJob(
                            request_id=request_id,
                            user_id=user["user_id"],
                            key_name=key_name,
                            requested_model=requested_model,
                            actual_model=cfg["model_name"],
                            used_fallback=used_fb,
                            endpoint_type=cfg["endpoint_type"],
                            status="failed",
                            http_status=status_code,
                            latency_ms=(time.perf_counter() - t0) * 1000.0,
                            error_msg=resp.text[:500],
                            reservation=reservation,
                        )
                    )
                    return Response(
                        content=resp.content,
                        status_code=status_code,
                        media_type=resp.headers.get("content-type", "application/json"),
                        headers=_make_gateway_headers(request_id, cfg["model_name"], used_fb),
                    )

                # Guard against fake-200 empty or error payloads
                if not resp.content.strip():
                    fake_err = "Empty HTTP 200 response"
                    data = None
                else:
                    try:
                        data = resp.json()
                        fake_err = _extract_payload_error(data)
                    except ValueError:
                        data = None
                        fake_err = (
                            "Invalid JSON in HTTP 200 response"
                            if route_kind in ("chat", "embeddings", "rerank", "images_generations")
                            else None
                        )

                if fake_err is None and route_kind == "chat":
                    fake_err = _validate_non_stream_chat_payload(data)

                if fake_err is not None:
                    last_status = 502
                    last_error = fake_err
                    logger.warning(
                        "Upstream fake-200 rejected model={} status={} attempt={} err={}",
                        cfg["model_name"],
                        status_code,
                        attempt,
                        fake_err,
                    )
                    await record_circuit_failure(redis, cfg["model_name"])
                    await _safe_record_channel_call(
                        pool,
                        request_id=request_id,
                        model_name=cfg["model_name"],
                        is_success=False,
                        http_status=status_code,
                        ttft_ms=None,
                        latency_ms=attempt_ms,
                        error_msg=fake_err,
                    )
                    if attempt < max_retries:
                        await asyncio.sleep(0.15 * (attempt + 1))
                    continue

                p_tok, c_tok, c_read, c_write, u_src = _extract_non_stream_usage(
                    cfg, data, payload, raw_body_len
                )
                await settlement_queue.submit(
                    SettlementJob.from_model_cfg(
                        request_id=request_id,
                        user_id=user["user_id"],
                        key_name=key_name,
                        requested_model=requested_model,
                        actual_model_cfg=cfg,
                        used_fallback=used_fb,
                        prompt_tokens=p_tok,
                        cached_tokens=c_read,
                        cache_write_tokens=c_write,
                        completion_tokens=c_tok,
                        usage_source=u_src,
                        units=units,
                        http_status=status_code,
                        latency_ms=(time.perf_counter() - t0) * 1000.0,
                        reservation=reservation,
                    )
                )
                await record_circuit_success(redis, cfg["model_name"])
                await _safe_record_channel_call(
                    pool,
                    request_id=request_id,
                    model_name=cfg["model_name"],
                    is_success=True,
                    http_status=status_code,
                    ttft_ms=None,
                    latency_ms=attempt_ms,
                )

                gw_headers = _make_gateway_headers(request_id, cfg["model_name"], used_fb)
                if data is not None:
                    return JSONResponse(content=data, status_code=status_code, headers=gw_headers)
                return Response(
                    content=resp.content,
                    status_code=status_code,
                    media_type=resp.headers.get("content-type", "application/octet-stream"),
                    headers=gw_headers,
                )

        await settlement_queue.submit(
            SettlementJob(
                request_id=request_id,
                user_id=user["user_id"],
                key_name=key_name,
                requested_model=requested_model,
                actual_model=last_model,
                used_fallback=last_used_fb,
                endpoint_type=primary_cfg["endpoint_type"],
                status="failed",
                http_status=last_status,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
                error_msg=last_error,
                reservation=reservation,
            )
        )
        raise HTTPException(
            status_code=last_status if last_status >= 400 else 502,
            detail=f"Upstream error ({last_model}): {last_error}",
        )
    except BaseException:
        await reservation.close_if_not_handed_off()
        raise
