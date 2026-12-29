from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from app.billing import (
    calc_call_cost_points,
    calc_token_cost_points,
    estimate_candidate_inflight_points,
    format_points_str,
)
from app.proxy import (
    _SseParseState,
    _classify_http_status,
    _extract_payload_error,
    _parse_sse_line,
    _validate_non_stream_chat_payload,
    extract_usage_from_obj,
)
from app.router_cfg import is_in_schedule_window


def test_billing_math_and_estimate() -> None:
    cost = calc_token_cost_points(
        prompt_tokens=1000, completion_tokens=200,
        input_points_per_1m="1000", output_points_per_1m="3000",
        cached_tokens=400, cache_points_per_1m="200",
        cache_write_tokens=100, cache_write_points_per_1m="1500",
    )
    assert cost == Decimal("1.33000000") and format_points_str(cost) == "1.33"
    assert calc_token_cost_points(prompt_tokens=1, completion_tokens=0, input_points_per_1m="0.005", output_points_per_1m="0") == Decimal("0.00000001")
    assert calc_token_cost_points(prompt_tokens=1, completion_tokens=0, input_points_per_1m="0.004", output_points_per_1m="0") == Decimal("0.00000000")
    assert calc_call_cost_points(2, "2.5") == Decimal("5.00000000")

    cfg = {
        "billing_mode": "per_token", "endpoint_type": "chat", "default_max_tokens": 100,
        "input_points_per_1m": Decimal("0"), "output_points_per_1m": Decimal("1000"),
        "cache_points_per_1m": Decimal("0"), "cache_write_points_per_1m": Decimal("0"),
    }
    assert estimate_candidate_inflight_points(cfg, {"max_tokens": 100, "n": 1}, 400)[0] == Decimal("0.10000000")
    assert estimate_candidate_inflight_points(cfg, {"max_tokens": 100, "n": 4}, 400)[0] == Decimal("0.40000000")


def test_usage_validation_and_routing() -> None:
    assert extract_usage_from_obj({"usage": {"total_tokens": 120, "completion_tokens": 20}}) == (100, 20, 0, 0, False, False)
    assert extract_usage_from_obj({"usage": {"input_tokens": 500, "output_tokens": 200, "cache_read_input_tokens": 400, "cache_creation_input_tokens": 100}}) == (1000, 200, 400, 100, False, False)
    assert extract_usage_from_obj({"usage": {"prompt_tokens": 10, "completion_tokens": 20, "reasoning_tokens": 30, "total_tokens": 60}}) == (10, 50, 0, 0, False, False)

    assert _validate_non_stream_chat_payload({}) is not None
    assert _validate_non_stream_chat_payload({"choices": []}) is not None
    assert _validate_non_stream_chat_payload({"choices": [{"message": {"role": "assistant", "tool_calls": [{}]}}]}) is not None
    assert _validate_non_stream_chat_payload({"choices": [{"message": {"role": "assistant", "content": None, "tool_calls": [{"id": "c1"}]}}]}) is None

    s_err, s_fin, s_tc, s_ref = _SseParseState(), _SseParseState(), _SseParseState(), _SseParseState()
    _parse_sse_line('data: {"type":"error","message":"boom"}', s_err)
    _parse_sse_line('data: {"choices":[{"finish_reason":"stop"}]}', s_fin)
    _parse_sse_line('data: {"choices":[{"delta":{"tool_calls":[{}]}}]}', s_tc)
    _parse_sse_line('data: {"choices":[{"delta":{"refusal":"Sorry"}}]}', s_ref)
    assert not s_err.saw_valid_event and s_err.first_error_msg == "boom"
    assert s_fin.saw_finish_reason and not s_fin.saw_valid_event
    assert not s_tc.saw_valid_event and s_ref.saw_valid_event

    assert [_classify_http_status(c) for c in (401, 503, 400, 200)] == ["fallback_now", "retryable", "client_error", "ok"]
    assert _extract_payload_error({"error": {"message": "err"}}) == "err"
    assert is_in_schedule_window("22:00-06:00", datetime(2026, 12, 30, 0, 30))
    assert not is_in_schedule_window("22:00-06:00", datetime(2026, 12, 29, 21, 59))
