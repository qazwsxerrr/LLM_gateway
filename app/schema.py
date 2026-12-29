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
        alert_5m_tokens BIGINT NOT NULL DEFAULT 100000,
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
    """
    CREATE TABLE IF NOT EXISTS llm_anomaly_alert (
        id BIGSERIAL PRIMARY KEY,
        user_id TEXT NOT NULL,
        window_tokens BIGINT NOT NULL,
        threshold_tokens BIGINT NOT NULL,
        latest_model TEXT NOT NULL,
        is_resolved BOOLEAN NOT NULL DEFAULT FALSE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_llm_anomaly_alert_created ON llm_anomaly_alert (is_resolved, created_at DESC)",
]


async def _get_column_type(cur: Any, table_name: str, column_name: str) -> str | None:
    await cur.execute(
        """
        SELECT data_type
        FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND table_name = %s
          AND column_name = %s
        """,
        (table_name, column_name),
    )
    row = await cur.fetchone()
    return str(row["data_type"]).lower() if row is not None else None


async def _table_has_rows(cur: Any, table_name: str) -> bool:
    await cur.execute(sql.SQL("SELECT 1 FROM {} LIMIT 1").format(sql.Identifier(table_name)))
    return (await cur.fetchone()) is not None


async def ensure_tables(
    pool: AsyncConnectionPool,
    settings: Settings | None = None,
    redis: Any = None,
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
        ("u_common", "普通用户", "basic", Decimal("10000"), Decimal("50000"), 100_000),
        ("u_analyst", "数据分析师", "pro", Decimal("50000"), Decimal("50000"), 100_000),
        ("u_admin", "系统管理员", "pro", Decimal("100000"), Decimal("100000"), 200_000),
    ]

    migrated_micro = False
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            for ddl in DDL_STATEMENTS:
                await cur.execute(ddl)

            # Drop legacy routing columns from llm_model_config only if present
            for legacy_col in ("fallback_model", "schedule_window", "schedule_target_model"):
                if await _get_column_type(cur, "llm_model_config", legacy_col) is not None:
                    await cur.execute(
                        sql.SQL("ALTER TABLE llm_model_config DROP COLUMN IF EXISTS {}").format(
                            sql.Identifier(legacy_col)
                        )
                    )

            # Ensure NUMERIC(24, 8) rate columns on llm_model_config
            for rate_col in (
                "input_points_per_1m",
                "output_points_per_1m",
                "cache_points_per_1m",
                "cache_write_points_per_1m",
            ):
                dtype = await _get_column_type(cur, "llm_model_config", rate_col)
                if dtype is None:
                    await cur.execute(
                        sql.SQL(
                            "ALTER TABLE llm_model_config ADD COLUMN {} NUMERIC(24, 8) NOT NULL DEFAULT 0"
                        ).format(sql.Identifier(rate_col))
                    )
                elif dtype != "numeric":
                    await cur.execute(
                        sql.SQL(
                            "ALTER TABLE llm_model_config ALTER COLUMN {} TYPE NUMERIC(24, 8) USING {}::NUMERIC(24, 8)"
                        ).format(sql.Identifier(rate_col), sql.Identifier(rate_col))
                    )

            if await _get_column_type(cur, "llm_model_config", "call_points") is None:
                await cur.execute(
                    "ALTER TABLE llm_model_config ADD COLUMN call_points NUMERIC(24, 8) NOT NULL DEFAULT 0"
                )
            if await _get_column_type(cur, "llm_model_config", "call_price_micro") is not None:
                await cur.execute(
                    "UPDATE llm_model_config SET call_points = ROUND(call_price_micro::NUMERIC / 1000, 8)"
                )
                await cur.execute("ALTER TABLE llm_model_config DROP COLUMN call_price_micro")
                migrated_micro = True

            # Migrate llm_user_account to single-points
            if await _get_column_type(cur, "llm_user_account", "balance_points") is None:
                await cur.execute(
                    "ALTER TABLE llm_user_account ADD COLUMN balance_points NUMERIC(24, 8) NOT NULL DEFAULT 0"
                )
            if await _get_column_type(cur, "llm_user_account", "balance_micro") is not None:
                await cur.execute(
                    """
                    SELECT conname
                    FROM pg_constraint
                    WHERE conrelid = 'llm_user_account'::regclass
                      AND contype = 'c'
                      AND pg_get_constraintdef(oid) ILIKE '%balance_micro%'
                    """
                )
                for row in await cur.fetchall():
                    await cur.execute(
                        sql.SQL("ALTER TABLE llm_user_account DROP CONSTRAINT IF EXISTS {}").format(
                            sql.Identifier(row["conname"])
                        )
                    )
                await cur.execute(
                    "UPDATE llm_user_account SET balance_points = ROUND(balance_micro::NUMERIC / 1000, 8)"
                )
                await cur.execute("ALTER TABLE llm_user_account DROP COLUMN balance_micro")
                migrated_micro = True

            if await _get_column_type(cur, "llm_user_account", "daily_limit_points") is None:
                await cur.execute(
                    "ALTER TABLE llm_user_account ADD COLUMN daily_limit_points NUMERIC(24, 8) NOT NULL DEFAULT 50000"
                )
            if await _get_column_type(cur, "llm_user_account", "daily_limit_micro") is not None:
                await cur.execute(
                    "UPDATE llm_user_account SET daily_limit_points = ROUND(daily_limit_micro::NUMERIC / 1000, 8)"
                )
                await cur.execute("ALTER TABLE llm_user_account DROP COLUMN daily_limit_micro")
                migrated_micro = True

            if await _get_column_type(cur, "llm_user_account", "frozen_micro") is not None:
                await cur.execute("ALTER TABLE llm_user_account DROP COLUMN frozen_micro")
                migrated_micro = True

            # Migrate llm_usage_log to single-points
            for col_name, col_ddl in (
                ("cached_tokens", "INT NOT NULL DEFAULT 0"),
                ("cache_write_tokens", "INT NOT NULL DEFAULT 0"),
                ("key_name", "TEXT NOT NULL DEFAULT ''"),
                ("cost_points", "NUMERIC(24, 8) NOT NULL DEFAULT 0"),
            ):
                if await _get_column_type(cur, "llm_usage_log", col_name) is None:
                    await cur.execute(
                        sql.SQL(f"ALTER TABLE llm_usage_log ADD COLUMN {{}} {col_ddl}").format(
                            sql.Identifier(col_name)
                        )
                    )

            if await _get_column_type(cur, "llm_usage_log", "cost_micro") is not None:
                await cur.execute(
                    "UPDATE llm_usage_log SET cost_points = ROUND(cost_micro::NUMERIC / 1000, 8)"
                )
                await cur.execute("ALTER TABLE llm_usage_log DROP COLUMN cost_micro")
                migrated_micro = True

            if await _get_column_type(cur, "llm_usage_log", "held_micro") is not None:
                await cur.execute("ALTER TABLE llm_usage_log DROP COLUMN held_micro")
                migrated_micro = True

            # Only rebuild llm_usage_log status CHECK constraint if definition differs
            await cur.execute(
                """
                SELECT conname, pg_get_constraintdef(oid) AS condef
                FROM pg_constraint
                WHERE conrelid = 'llm_usage_log'::regclass
                  AND contype = 'c'
                  AND pg_get_constraintdef(oid) ~* '\\mstatus\\M'
                """
            )
            status_cons = await cur.fetchall()
            has_expected_status_check = (
                len(status_cons) == 1
                and status_cons[0]["conname"] == "llm_usage_log_status_check"
                and "settled" in status_cons[0]["condef"]
                and "failed" in status_cons[0]["condef"]
                and "holding" not in status_cons[0]["condef"]
                and "refunded" not in status_cons[0]["condef"]
            )
            if not has_expected_status_check:
                await cur.execute(
                    "UPDATE llm_usage_log SET status = 'failed' WHERE status NOT IN ('settled', 'failed')"
                )
                for row in status_cons:
                    await cur.execute(
                        sql.SQL("ALTER TABLE llm_usage_log DROP CONSTRAINT IF EXISTS {}").format(
                            sql.Identifier(row["conname"])
                        )
                    )
                await cur.execute(
                    """
                    ALTER TABLE llm_usage_log
                    ADD CONSTRAINT llm_usage_log_status_check CHECK (status IN ('settled', 'failed'))
                    """
                )

            # Add request_id correlation column to llm_channel_log
            if await _get_column_type(cur, "llm_channel_log", "request_id") is None:
                await cur.execute("ALTER TABLE llm_channel_log ADD COLUMN request_id TEXT")
            await cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_llm_channel_log_request_id ON llm_channel_log (request_id)"
            )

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
                            user_id, display_name, tier, balance_points, daily_limit_points, alert_5m_tokens
                        ) VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        u,
                    )
        await conn.commit()

    if migrated_micro and redis is not None:
        stale_keys: list[str] = []
        for pattern in ("llm:quota:day:*", "llm:inflight:*"):
            async for key in redis.scan_iter(match=pattern):
                stale_keys.append(key)
        if stale_keys:
            await redis.delete(*stale_keys)
