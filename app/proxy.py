from __future__ import annotations

import asyncio
import codecs
import json
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

import httpx
from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from loguru import logger
from psycopg_pool import AsyncConnectionPool

from app.billing import (
    SettlementJob,
    SettlementQueue,
    count_text_tokens,
    estimate_candidate_inflight_micro,
    estimate_fallback_prompt_tokens,
    reserve_inflight,
)
from app.router_cfg import acquire_rpm_slot, resolve_candidates, resolve_upstream_url
from app.settings import Settings

_DRAIN_TIMEOUT_SEC = 15.0
_DRAIN_MAX_BYTES = 262144
_BACKGROUND_STREAM_TASKS: set[asyncio.Task[Any]] = set()


def _on_background_stream_done(task: asyncio.Task[Any]) -> None:
    _BACKGROUND_STREAM_TASKS.discard(task)
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logger.opt(exception=exc).error("Background stream reader failed")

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


def _to_nonneg_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        return max(0, int(val))
    except (TypeError, ValueError):
        return None


def extract_usage_from_obj(obj: Any) -> tuple[int, int, int, int] | None:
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
        p_details = u.get("input_tokens_details") if isinstance(u.get("input_tokens_details"), dict) else None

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
    elif raw_total is not None and raw_completion is None and raw_output is None:
        p_tok = raw_total
    else:
        p_tok = 0

    if raw_completion is not None:
        c_tok = raw_completion
    elif raw_output is not None:
        c_tok = raw_output
    else:
        c_tok = 0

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

    if p_tok == 0 and c_tok == 0 and c_read == 0 and c_write == 0:
        return None
    return p_tok, c_tok, c_read, c_write


def merge_usage_non_zero(
    prev: tuple[int, int, int, int] | None,
    incoming: tuple[int, int, int, int] | None,
) -> tuple[int, int, int, int] | None:
    if incoming is None:
        return prev
    if prev is None:
        return incoming
    return (
        incoming[0] if incoming[0] > 0 else prev[0],
        incoming[1] if incoming[1] > 0 else prev[1],
        incoming[2] if incoming[2] > 0 else prev[2],
        incoming[3] if incoming[3] > 0 else prev[3],
    )


def _extract_non_stream_usage(
    model_cfg: dict[str, Any],
    data: Any,
    payload: dict[str, Any],
    raw_body_len: int,
) -> tuple[int, int, int, int, str]:
    extracted = extract_usage_from_obj(data)
    if extracted is not None:
        return extracted[0], extracted[1], extracted[2], extracted[3], "upstream"

    if model_cfg["billing_mode"] == "per_call":
        return 0, 0, 0, 0, "upstream"

    p_tok = estimate_fallback_prompt_tokens(model_cfg["endpoint_type"], payload, raw_body_len)
    c_tok = 0
    if model_cfg["endpoint_type"] == "chat" and isinstance(data, dict):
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
        if parts:
            c_tok = count_text_tokens("".join(parts))

    return p_tok, c_tok, 0, 0, "tiktoken_fallback"


@dataclass
class _SseParseState:
    saw_data_line: bool = False
    saw_done: bool = False
    saw_usage: bool = False
    saw_finish_reason: bool = False
    upstream_usage: tuple[int, int, int, int] | None = None
    collected_parts: list[str] = field(default_factory=list)


def _parse_sse_line(raw_line: str, state: _SseParseState) -> None:
    line = raw_line.strip()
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
        return
    if not isinstance(obj, dict):
        return

    extracted = extract_usage_from_obj(obj)
    if extracted is not None:
        state.saw_usage = True
        state.upstream_usage = merge_usage_non_zero(state.upstream_usage, extracted)

    if obj.get("type") in ("response.completed", "message_stop"):
        state.saw_finish_reason = True

    if isinstance(obj.get("delta"), str) and obj["delta"]:
        state.collected_parts.append(obj["delta"])

    for choice in obj.get("choices") or []:
        if not isinstance(choice, dict):
            continue
        if choice.get("finish_reason"):
            state.saw_finish_reason = True
        delta = choice.get("delta")
        if isinstance(delta, dict):
            for key in ("content", "reasoning_content"):
                val = delta.get(key)
                if isinstance(val, str) and val:
                    state.collected_parts.append(val)
            for tc in delta.get("tool_calls") or []:
                fn = (tc.get("function") if isinstance(tc, dict) else None) or {}
                if isinstance(fn.get("arguments"), str) and fn["arguments"]:
                    state.collected_parts.append(fn["arguments"])
            fc = delta.get("function_call")
            if isinstance(fc, dict) and isinstance(fc.get("arguments"), str) and fc["arguments"]:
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
                    model_name, is_success, http_status, ttft_ms, latency_ms, error_msg
                ) VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    model_name,
                    bool(is_success),
                    int(http_status) if http_status is not None else None,
                    int(ttft_ms) if ttft_ms is not None else None,
                    max(0, int(latency_ms)),
                    (error_msg or "")[:500] if error_msg else None,
                ),
            )
        await conn.commit()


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

    streaming = bool(allow_stream and payload.get("stream") is True)
    estimates = [estimate_candidate_inflight_micro(c, payload, raw_body_len) for c in candidates]
    estimate_micro = max(e[0] for e in estimates)
    units = estimates[0][1]
    is_fixed_call_price = all(c["billing_mode"] == "per_call" for c in candidates)

    primary_cfg = candidates[0]
    request_id = f"req_{uuid.uuid4().hex}"
    key_name = str(user.get("api_key_name") or "")
    t0 = time.perf_counter()

    reservation = await reserve_inflight(
        pool,
        redis,
        request_id=request_id,
        user=user,
        estimate_micro=estimate_micro,
        is_fixed_call_price=is_fixed_call_price,
    )

    try:
        last_status = 502
        last_error = "Upstream request failed"
        last_model = primary_cfg["model_name"]
        last_used_fb = False

        for idx, cfg in enumerate(candidates):
            used_fb = idx > 0
            last_model = cfg["model_name"]
            last_used_fb = used_fb

            if not await acquire_rpm_slot(redis, cfg["model_name"], int(cfg["rpm_limit"])):
                last_status = 429
                last_error = f"Model '{cfg['model_name']}' exceeded RPM limit ({cfg['rpm_limit']}/min)"
                logger.warning(
                    "RPM limit exceeded for model={} request_id={} candidate_idx={}",
                    cfg["model_name"],
                    request_id,
                    idx,
                )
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
                        await record_channel_call(
                            pool,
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

                    if status_code in (401, 402, 403, 404):
                        try:
                            raw_err = (await resp.aread()).decode("utf-8", errors="replace")[:500]
                        except httpx.RequestError as exc:
                            raw_err = f"{type(exc).__name__}: {exc}"
                        finally:
                            await resp.aclose()
                        attempt_ms = max(0, int(round((time.perf_counter() - attempt_t0) * 1000.0)))
                        err_msg = raw_err or f"Upstream HTTP {status_code}"
                        last_status = 502
                        last_error = f"Upstream HTTP {status_code}: {err_msg}"
                        logger.warning(
                            "Upstream auth/route/quota error model={} status={} err={}",
                            cfg["model_name"],
                            status_code,
                            err_msg,
                        )
                        await record_channel_call(
                            pool,
                            model_name=cfg["model_name"],
                            is_success=False,
                            http_status=status_code,
                            ttft_ms=None,
                            latency_ms=attempt_ms,
                            error_msg=err_msg,
                        )
                        break

                    if status_code in (408, 429) or status_code >= 500:
                        try:
                            raw_err = (await resp.aread()).decode("utf-8", errors="replace")[:500]
                        except httpx.RequestError as exc:
                            raw_err = f"{type(exc).__name__}: {exc}"
                        finally:
                            await resp.aclose()
                        attempt_ms = max(0, int(round((time.perf_counter() - attempt_t0) * 1000.0)))
                        err_msg = raw_err or f"Upstream HTTP {status_code}"
                        last_status = status_code
                        last_error = err_msg
                        logger.warning(
                            "Upstream retryable error model={} status={} attempt={} err={}",
                            cfg["model_name"],
                            status_code,
                            attempt,
                            err_msg,
                        )
                        await record_channel_call(
                            pool,
                            model_name=cfg["model_name"],
                            is_success=False,
                            http_status=status_code,
                            ttft_ms=None,
                            latency_ms=attempt_ms,
                            error_msg=err_msg,
                        )
                        if attempt < max_retries:
                            await asyncio.sleep(0.15 * (attempt + 1))
                        continue

                    if 400 <= status_code < 500:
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

                    raw_iter = resp.aiter_bytes()
                    first_chunk = b""
                    try:
                        async for chunk in raw_iter:
                            if chunk:
                                first_chunk = chunk
                                break
                    except httpx.RequestError as exc:
                        await resp.aclose()
                        attempt_ms = max(0, int(round((time.perf_counter() - attempt_t0) * 1000.0)))
                        last_status = 504 if isinstance(exc, httpx.TimeoutException) else 502
                        last_error = f"{type(exc).__name__}: {exc}"
                        logger.warning(
                            "Upstream stream first-chunk error model={} attempt={} err={}",
                            cfg["model_name"],
                            attempt,
                            last_error,
                        )
                        await record_channel_call(
                            pool,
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

                    if not first_chunk:
                        await resp.aclose()
                        attempt_ms = max(0, int(round((time.perf_counter() - attempt_t0) * 1000.0)))
                        last_status = 502
                        last_error = "Empty HTTP 200 stream"
                        logger.warning(
                            "Upstream returned empty stream model={} status={} attempt={}",
                            cfg["model_name"],
                            status_code,
                            attempt,
                        )
                        await record_channel_call(
                            pool,
                            model_name=cfg["model_name"],
                            is_success=False,
                            http_status=status_code,
                            ttft_ms=None,
                            latency_ms=attempt_ms,
                            error_msg=last_error,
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
                    chunk_queue.put_nowait(first_chunk)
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
                        state = _SseParseState()
                        decoder = codecs.getincrementaldecoder("utf-8")("ignore")
                        line_buf = ""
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
                            _feed_chunk(first_chunk)

                            while not disconnect_event.is_set():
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
                                reservation.stop_renewal()
                                try:
                                    await active_resp.aclose()
                                except Exception:
                                    pass

                                tail = decoder.decode(b"", final=True)
                                if tail:
                                    line_buf += tail
                                if line_buf.strip():
                                    _parse_sse_line(line_buf, state)
                                    line_buf = ""

                                if state.upstream_usage is not None:
                                    p_tok, c_tok, c_read, c_write = state.upstream_usage
                                    u_src = "upstream"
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
                                        "Stream truncated before completion"
                                        if is_truncated
                                        else None
                                    )
                                )

                                total_ms = (time.perf_counter() - t0) * 1000.0
                                hop_ms = max(
                                    active_ttft_ms,
                                    int(round((time.perf_counter() - active_attempt_t0) * 1000.0)),
                                )
                                await record_channel_call(
                                    pool,
                                    model_name=active_cfg["model_name"],
                                    is_success=not is_truncated,
                                    http_status=active_resp.status_code,
                                    ttft_ms=active_ttft_ms,
                                    latency_ms=hop_ms,
                                    error_msg=channel_err,
                                )
                                await settlement_queue.submit(
                                    SettlementJob(
                                        request_id=request_id,
                                        user_id=user["user_id"],
                                        key_name=key_name,
                                        requested_model=requested_model,
                                        actual_model=active_cfg["model_name"],
                                        used_fallback=active_used_fb,
                                        endpoint_type=active_cfg["endpoint_type"],
                                        status="settled",
                                        actual_model_cfg=active_cfg,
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
                            finally:
                                await reservation.close_if_not_handed_off()
                                await _enqueue_item(None)

                    reader_task = asyncio.create_task(_upstream_reader())
                    _BACKGROUND_STREAM_TASKS.add(reader_task)
                    reader_task.add_done_callback(_on_background_stream_done)

                    async def sse_stream() -> AsyncIterator[bytes]:
                        nonlocal client_disconnected
                        reached_eof = False
                        try:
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
                    await record_channel_call(
                        pool,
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

                if status_code in (401, 402, 403, 404):
                    err_msg = resp.text[:500] or f"Upstream HTTP {status_code}"
                    last_status = 502
                    last_error = f"Upstream HTTP {status_code}: {err_msg}"
                    logger.warning(
                        "Upstream auth/route/quota error model={} status={} err={}",
                        cfg["model_name"],
                        status_code,
                        err_msg,
                    )
                    await record_channel_call(
                        pool,
                        model_name=cfg["model_name"],
                        is_success=False,
                        http_status=status_code,
                        ttft_ms=None,
                        latency_ms=attempt_ms,
                        error_msg=err_msg,
                    )
                    break

                if status_code in (408, 429) or status_code >= 500:
                    err_msg = resp.text[:500] or f"Upstream HTTP {status_code}"
                    last_status = status_code
                    last_error = err_msg
                    logger.warning(
                        "Upstream retryable error model={} status={} attempt={} err={}",
                        cfg["model_name"],
                        status_code,
                        attempt,
                        err_msg,
                    )
                    await record_channel_call(
                        pool,
                        model_name=cfg["model_name"],
                        is_success=False,
                        http_status=status_code,
                        ttft_ms=None,
                        latency_ms=attempt_ms,
                        error_msg=err_msg,
                    )
                    if attempt < max_retries:
                        await asyncio.sleep(0.15 * (attempt + 1))
                    continue

                if 400 <= status_code < 500:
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

                try:
                    data = resp.json()
                except ValueError:
                    data = None

                p_tok, c_tok, c_read, c_write, u_src = _extract_non_stream_usage(
                    cfg, data, payload, raw_body_len
                )
                await record_channel_call(
                    pool,
                    model_name=cfg["model_name"],
                    is_success=True,
                    http_status=status_code,
                    ttft_ms=None,
                    latency_ms=attempt_ms,
                )
                await settlement_queue.submit(
                    SettlementJob(
                        request_id=request_id,
                        user_id=user["user_id"],
                        key_name=key_name,
                        requested_model=requested_model,
                        actual_model=cfg["model_name"],
                        used_fallback=used_fb,
                        endpoint_type=cfg["endpoint_type"],
                        status="settled",
                        actual_model_cfg=cfg,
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
