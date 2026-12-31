from __future__ import annotations

from decimal import Decimal
from typing import Any

from psycopg import sql
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.settings import Settings, get_settings

DDL_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS llm_model_config (
        model_name TEXT PRIMARY KEY,
        upstream_model TEXT NOT NULL,
        endpoint_type TEXT NOT NULL CHECK (endpoint_type IN ('chat', 'embeddings', 'rerank', 'ext_json')),
        upstream_url TEXT NOT NULL,
        api_key_env TEXT NOT NULL,
        billing_mode TEXT NOT NULL CHECK (billing_mode IN ('per_token', 'per_call')),
        input_points_per_1m NUMERIC(24, 8) NOT NULL DEFAULT 0,
        output_points_per_1m NUMERIC(24, 8) NOT NULL DEFAULT 0,
        cache_points_per_1m NUMERIC(24, 8) NOT NULL DEFAULT 0,
        cache_write_points_per_1m NUMERIC(24, 8) NOT NULL DEFAULT 0,
        call_points NUMERIC(24, 8) NOT NULL DEFAULT 0,
        default_max_tokens INT NOT NULL DEFAULT 2048,
        rpm_limit INT NOT NULL DEFAULT 120,
        timeout_sec DOUBLE PRECISION NOT NULL DEFAULT 30.0,
        max_retries SMALLINT NOT NULL DEFAULT 0,
        allowed_tiers TEXT[] NOT NULL DEFAULT ARRAY['basic', 'pro']::TEXT[],
        is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS llm_route_group (
        group_name TEXT PRIMARY KEY,
        endpoint_type TEXT NOT NULL CHECK (endpoint_type IN ('chat', 'embeddings', 'rerank', 'ext_json')),
        primary_model TEXT NOT NULL,
        fallback_models TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
        schedule_window TEXT NOT NULL DEFAULT '',
        schedule_primary_model TEXT NOT NULL DEFAULT '',
        is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS llm_user_account (
        user_id TEXT PRIMARY KEY,
        display_name TEXT NOT NULL DEFAULT '',
        tier TEXT NOT NULL DEFAULT 'basic' CHECK (tier IN ('basic', 'pro')),
        balance_points NUMERIC(24, 8) NOT NULL DEFAULT 0,
        daily_limit_points NUMERIC(24, 8) NOT NULL DEFAULT 50000,
        alert_5m_points NUMERIC(24, 8) NOT NULL DEFAULT 5000,
        is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS llm_credit_ledger (
        id BIGSERIAL PRIMARY KEY,
        user_id TEXT NOT NULL REFERENCES llm_user_account(user_id) ON DELETE CASCADE,
        idempotency_key TEXT NOT NULL UNIQUE,
        delta_points NUMERIC(24, 8) NOT NULL,
        balance_after_points NUMERIC(24, 8) NOT NULL,
        reason TEXT NOT NULL DEFAULT '',
        operator TEXT NOT NULL DEFAULT '',
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_llm_credit_ledger_user ON llm_credit_ledger (user_id, created_at DESC)",
    """
    CREATE TABLE IF NOT EXISTS llm_api_key (
        id BIGSERIAL PRIMARY KEY,
        user_id TEXT NOT NULL REFERENCES llm_user_account(user_id) ON DELETE CASCADE,
        key_name TEXT NOT NULL DEFAULT '',
        key_hash TEXT NOT NULL UNIQUE,
        key_masked TEXT NOT NULL,
        is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_llm_api_key_user ON llm_api_key (user_id, created_at DESC)",
    """
    CREATE TABLE IF NOT EXISTS llm_usage_log (
        request_id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        key_name TEXT NOT NULL DEFAULT '',
        requested_model TEXT NOT NULL,
        actual_model TEXT NOT NULL,
        used_fallback BOOLEAN NOT NULL DEFAULT FALSE,
        endpoint_type TEXT NOT NULL,
        prompt_tokens INT NOT NULL DEFAULT 0,
        cached_tokens INT NOT NULL DEFAULT 0,
        cache_write_tokens INT NOT NULL DEFAULT 0,
        completion_tokens INT NOT NULL DEFAULT 0,
        usage_source TEXT NOT NULL DEFAULT 'upstream',
        cost_points NUMERIC(24, 8) NOT NULL DEFAULT 0,
        status TEXT NOT NULL CHECK (status IN ('settled', 'failed')),
        http_status SMALLINT,
        latency_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
        error_msg TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_llm_usage_log_created_at ON llm_usage_log (created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_llm_usage_log_user_created ON llm_usage_log (user_id, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_llm_usage_log_status_created ON llm_usage_log (status, created_at)",
    """
    CREATE TABLE IF NOT EXISTS llm_channel_log (
        id BIGSERIAL PRIMARY KEY,
        request_id TEXT,
        model_name TEXT NOT NULL,
        is_success BOOLEAN NOT NULL,
        http_status SMALLINT,
        ttft_ms INT,
        latency_ms INT NOT NULL DEFAULT 0,
        error_msg TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_llm_channel_log_model_created ON llm_channel_log (model_name, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_llm_channel_log_created ON llm_channel_log (created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_llm_channel_log_request_id ON llm_channel_log (request_id)",
    """
    CREATE TABLE IF NOT EXISTS llm_anomaly_alert (
        id BIGSERIAL PRIMARY KEY,
        user_id TEXT NOT NULL,
        window_points NUMERIC(24, 8) NOT NULL,
        threshold_points NUMERIC(24, 8) NOT NULL,
        latest_model TEXT NOT NULL,
        is_resolved BOOLEAN NOT NULL DEFAULT FALSE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_llm_anomaly_alert_created ON llm_anomaly_alert (is_resolved, created_at DESC)",
]


async def _table_has_rows(cur: Any, table_name: str) -> bool:
    await cur.execute(sql.SQL("SELECT 1 FROM {} LIMIT 1").format(sql.Identifier(table_name)))
    return (await cur.fetchone()) is not None


async def ensure_tables(
    pool: AsyncConnectionPool,
    settings: Settings | None = None,
) -> None:
    cfg = settings or get_settings()
    sf_base = cfg.SILICONFLOW_BASE_URL or "https://api.siliconflow.cn/v1"
    th_base = cfg.TENCENT_TOKENHUB_BASE_URL or "https://tokenhub.tencentmaas.com/v1"
    rerank_key_env = (
        "RERANK_API_KEY"
        if cfg._raw_env_lookup("RERANK_API_KEY")
        else ("SILICONFLOW_API_KEY" if cfg._raw_env_lookup("SILICONFLOW_API_KEY") else "EMBEDDING_API_KEY")
    )

    chat_primary = cfg.LLM_MODEL or "Qwen3.8-27B"
    chat_fallback = cfg.FALLBACK_LLM_MODEL or "deepseek-ai/DeepSeek-V3"
    emb_model = cfg.EMBEDDING_MODEL or "BAAI/bge-m3"
    rerank_model = cfg.RERANK_MODEL or "BAAI/bge-reranker-v2-m3"

    seed_models = [
        (
            chat_primary,
            chat_primary,
            "chat",
            cfg.OPENAI_BASE_URL or "https://api.openai.com/v1",
            "OPENAI_API_KEY",
            "per_token",
            Decimal("1000"),
            Decimal("3000"),
            Decimal("200"),
            Decimal("0"),
            Decimal("0"),
            2048,
            120,
            30.0,
            0,
            ["basic", "pro"],
            True,
        ),
        (
            chat_fallback,
            chat_fallback,
            "chat",
            cfg.FALLBACK_OPENAI_BASE_URL or sf_base,
            "FALLBACK_OPENAI_API_KEY" if cfg._raw_env_lookup("FALLBACK_OPENAI_API_KEY") else "SILICONFLOW_API_KEY",
            "per_token",
            Decimal("3000"),
            Decimal("5000"),
            Decimal("600"),
            Decimal("0"),
            Decimal("0"),
            2048,
            120,
            60.0,
            1,
            ["basic", "pro"],
            True,
        ),
        (
            emb_model,
            emb_model,
            "embeddings",
            cfg.EMBEDDING_BASE_URL or sf_base,
            "EMBEDDING_API_KEY" if cfg._raw_env_lookup("EMBEDDING_API_KEY") else "SILICONFLOW_API_KEY",
            "per_token",
            Decimal("0"),
            Decimal("0"),
            Decimal("0"),
            Decimal("0"),
            Decimal("0"),
            2048,
            120,
            60.0,
            2,
            ["basic", "pro"],
            True,
        ),
        (
            rerank_model,
            rerank_model,
            "rerank",
            cfg.RERANK_BASE_URL or cfg.EMBEDDING_BASE_URL or sf_base,
            rerank_key_env,
            "per_token",
            Decimal("0"),
            Decimal("0"),
            Decimal("0"),
            Decimal("0"),
            Decimal("0"),
            2048,
            120,
            float(cfg.RERANK_TIMEOUT_SEC or 30.0),
            3,
            ["basic", "pro"],
            True,
        ),
        (
            "deepseek-v4.1-flash-1214",
            "deepseek-v4.1-flash-1214",
            "chat",
            th_base,
            "TENCENT_TOKENHUB_API_KEY",
            "per_token",
            Decimal("2000"),
            Decimal("8000"),
            Decimal("40"),
            Decimal("0"),
            Decimal("0"),
            2048,
            120,
            60.0,
            1,
            ["basic", "pro"],
            True,
        ),
        (
            "glm-5.3-flash",
            "glm-5.3-flash",
            "chat",
            th_base,
            "TENCENT_TOKENHUB_API_KEY",
            "per_token",
            Decimal("800"),
            Decimal("2800"),
            Decimal("230"),
            Decimal("0"),
            Decimal("0"),
            2048,
            120,
            60.0,
            1,
            ["basic", "pro"],
            True,
        ),
        (
            "kimi-k2.8-preview",
            "kimi-k2.8-preview",
            "chat",
            th_base,
            "TENCENT_TOKENHUB_API_KEY",
            "per_token",
            Decimal("6500"),
            Decimal("27000"),
            Decimal("1700"),
            Decimal("0"),
            Decimal("0"),
            2048,
            120,
            60.0,
            1,
            ["basic", "pro"],
            True,
        ),
        (
            "minimax-m3.1-flash",
            "minimax-m3.1-flash",
            "chat",
            th_base,
            "TENCENT_TOKENHUB_API_KEY",
            "per_token",
            Decimal("1000"),
            Decimal("4000"),
            Decimal("100"),
            Decimal("0"),
            Decimal("0"),
            2048,
            120,
            60.0,
            1,
            ["basic", "pro"],
            True,
        ),
    ]

    chat_fallbacks = [chat_fallback] if chat_fallback and chat_fallback != chat_primary else []
    seed_route_groups = [
        ("chat-default", "chat", chat_primary, chat_fallbacks, "", "", True),
        ("embedding-default", "embeddings", emb_model, [], "", "", True),
        ("rerank-default", "rerank", rerank_model, [], "", "", True),
    ]

    seed_users = [
        ("u_common", "普通用户", "basic", Decimal("10000"), Decimal("50000"), Decimal("5000")),
        ("u_analyst", "数据分析师", "pro", Decimal("50000"), Decimal("50000"), Decimal("5000")),
        ("u_admin", "系统管理员", "pro", Decimal("100000"), Decimal("100000"), Decimal("10000")),
    ]

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            for ddl in DDL_STATEMENTS:
                await cur.execute(ddl)

            # One-time seeding: only populate when each table is completely empty
            if not await _table_has_rows(cur, "llm_model_config"):
                for m in seed_models:
                    await cur.execute(
                        """
                        INSERT INTO llm_model_config (
                            model_name, upstream_model, endpoint_type, upstream_url, api_key_env,
                            billing_mode, input_points_per_1m, output_points_per_1m,
                            cache_points_per_1m, cache_write_points_per_1m, call_points,
                            default_max_tokens, rpm_limit, timeout_sec, max_retries, allowed_tiers, is_enabled
                        ) VALUES (
                            %s, %s, %s, %s, %s,
                            %s, %s, %s,
                            %s, %s, %s,
                            %s, %s, %s, %s, %s, %s
                        )
                        """,
                        m,
                    )

            if not await _table_has_rows(cur, "llm_route_group"):
                for g in seed_route_groups:
                    await cur.execute(
                        """
                        INSERT INTO llm_route_group (
                            group_name, endpoint_type, primary_model, fallback_models,
                            schedule_window, schedule_primary_model, is_enabled
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                        """,
                        g,
                    )

            if not await _table_has_rows(cur, "llm_user_account"):
                for u in seed_users:
                    await cur.execute(
                        """
                        INSERT INTO llm_user_account (
                            user_id, display_name, tier, balance_points, daily_limit_points, alert_5m_points
                        ) VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        u,
                    )
        await conn.commit()
