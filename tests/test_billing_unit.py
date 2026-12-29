from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest

from app.billing import (
    calc_call_cost_points,
    calc_token_cost_points,
    estimate_candidate_inflight_points,
    format_points_str,
)
from app.proxy import _classify_http_status, _extract_payload_error, extract_usage_from_obj
from app.router_cfg import is_in_schedule_window, parse_schedule_window


def test_four_bucket_token_cost_exact() -> None:
    cost = calc_token_cost_points(
        prompt_tokens=1000,
        completion_tokens=200,
        input_points_per_1m="1000",
        output_points_per_1m="3000",
        cached_tokens=400,
        cache_points_per_1m="200",
        cache_write_tokens=100,
        cache_write_points_per_1m="1500",
    )
    assert cost == Decimal("1.33000000")
    assert format_points_str(cost) == "1.33"


def test_low_rate_no_per_call_ceil_inflation() -> None:
    single = calc_token_cost_points(
        prompt_tokens=100,
        completion_tokens=0,
        input_points_per_1m="0",
        output_points_per_1m="0",
        cached_tokens=100,
        cache_points_per_1m="0.4",
    )
    assert single == Decimal("0.00004000")
    assert single * 10_000 == Decimal("0.40000000")
    assert format_points_str(single) == "0.00004"


def test_round_half_up_at_8_decimals() -> None:
    half_up = calc_token_cost_points(
        prompt_tokens=1,
        completion_tokens=0,
        input_points_per_1m="0.005",
        output_points_per_1m="0",
    )
    assert half_up == Decimal("0.00000001")

    below_half = calc_token_cost_points(
        prompt_tokens=1,
        completion_tokens=0,
        input_points_per_1m="0.004",
        output_points_per_1m="0",
    )
    assert below_half == Decimal("0.00000000")


def test_call_cost_and_format() -> None:
    assert calc_call_cost_points(2, "2.5") == Decimal("5.00000000")
    assert format_points_str("0.00000000") == "0"
    assert format_points_str("-0.15900000") == "-0.159"
    assert format_points_str("1234.56700000") == "1234.567"


def test_estimate_covers_cache_only_and_n_units() -> None:
    cache_only_cfg = {
        "billing_mode": "per_token",
        "endpoint_type": "chat",
        "input_points_per_1m": Decimal("0"),
        "output_points_per_1m": Decimal("0"),
        "cache_points_per_1m": Decimal("200"),
        "cache_write_points_per_1m": Decimal("0"),
        "default_max_tokens": 100,
    }
    est, units = estimate_candidate_inflight_points(cache_only_cfg, {"messages": []}, 400)
    assert units == 1
    assert est > 0

    chat_cfg = {
        "billing_mode": "per_token",
        "endpoint_type": "chat",
        "input_points_per_1m": Decimal("0"),
        "output_points_per_1m": Decimal("1000"),
        "cache_points_per_1m": Decimal("0"),
        "cache_write_points_per_1m": Decimal("0"),
        "default_max_tokens": 100,
    }
    est_n1, _ = estimate_candidate_inflight_points(chat_cfg, {"max_tokens": 100, "n": 1}, 400)
    est_n4, _ = estimate_candidate_inflight_points(chat_cfg, {"max_tokens": 100, "n": 4}, 400)
    assert est_n1 == Decimal("0.10000000")
    assert est_n4 == Decimal("0.40000000")


def test_extract_usage_partial_and_anthropic_and_reasoning() -> None:
    # A06: total_tokens + completion_tokens -> derive prompt_tokens
    u = extract_usage_from_obj({"usage": {"total_tokens": 120, "completion_tokens": 20}})
    assert u == (100, 20, 0, 0, False, False)

    # Anthropic flat format adds cache read/write back into total prompt_tokens
    anth = extract_usage_from_obj(
        {
            "usage": {
                "input_tokens": 500,
                "output_tokens": 200,
                "cache_read_input_tokens": 400,
                "cache_creation_input_tokens": 100,
            }
        }
    )
    assert anth == (1000, 200, 400, 100, False, False)

    # Reasoning tokens added only when total_tokens confirms exclusion
    reas = extract_usage_from_obj(
        {
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 20,
                "reasoning_tokens": 30,
                "total_tokens": 60,
            }
        }
    )
    assert reas == (10, 50, 0, 0, False, False)


def test_status_classifier_and_payload_error() -> None:
    assert _classify_http_status(401) == "fallback_now"
    assert _classify_http_status(402) == "fallback_now"
    assert _classify_http_status(404) == "fallback_now"
    assert _classify_http_status(408) == "retryable"
    assert _classify_http_status(429) == "retryable"
    assert _classify_http_status(503) == "retryable"
    assert _classify_http_status(400) == "client_error"
    assert _classify_http_status(200) == "ok"

    assert _extract_payload_error({"error": {"message": "upstream overloaded"}}) == "upstream overloaded"
    assert _extract_payload_error({"choices": [{"message": {"content": "ok"}}]}) is None


def test_schedule_window_cross_midnight() -> None:
    assert parse_schedule_window("22:00-06:00") == (22 * 60, 6 * 60)
    assert not is_in_schedule_window("22:00-06:00", datetime(2026, 12, 29, 21, 59))
    assert is_in_schedule_window("22:00-06:00", datetime(2026, 12, 29, 22, 0))
    assert is_in_schedule_window("22:00-06:00", datetime(2026, 12, 30, 0, 30))
    assert is_in_schedule_window("22:00-06:00", datetime(2026, 12, 30, 5, 59))
    assert not is_in_schedule_window("22:00-06:00", datetime(2026, 12, 30, 6, 0))
