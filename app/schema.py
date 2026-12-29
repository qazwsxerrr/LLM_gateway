from __future__ import annotations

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
        input_points_per_1m BIGINT NOT NULL DEFAULT 0,
        output_points_per_1m BIGINT NOT NULL DEFAULT 0,
        cache_points_per_1m BIGINT NOT NULL DEFAULT 0,
        cache_write_points_per_1m BIGINT NOT NULL DEFAULT 0,
        call_price_micro BIGINT NOT NULL DEFAULT 0,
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
        balance_micro BIGINT NOT NULL DEFAULT 0,
        daily_limit_micro BIGINT NOT NULL DEFAULT 50000000,
        alert_5m_tokens BIGINT NOT NULL DEFAULT 100000,
        is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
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
        cost_micro BIGINT NOT NULL DEFAULT 0,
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


async def ensure_tables(pool: AsyncConnectionPool, settings: Settings | None = None) -> None:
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
            1000,
            3000,
            200,
            0,
            0,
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
            3000,
            5000,
            600,
            0,
            0,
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
            0,
            0,
            0,
            0,
            0,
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
            0,
            0,
            0,
            0,
            0,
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
            2000,
            8000,
            40,
            0,
            0,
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
            800,
            2800,
            230,
            0,
            0,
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
            6500,
            27000,
            1700,
            0,
            0,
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
            1000,
            4000,
            100,
            0,
            0,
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
        ("u_common", "普通用户", "basic", 10_000_000, 50_000_000, 100_000),
        ("u_analyst", "数据分析师", "pro", 50_000_000, 50_000_000, 100_000),
        ("u_admin", "系统管理员", "pro", 100_000_000, 100_000_000, 200_000),
    ]

    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT 1 FROM information_schema.columns
                WHERE table_name = 'llm_model_config' AND column_name = 'cache_points_per_1m'
                """
            )
            had_cache_col = (await cur.fetchone()) is not None

            for ddl in DDL_STATEMENTS:
                await cur.execute(ddl)

            await cur.execute(
                """
                ALTER TABLE llm_model_config
                    DROP COLUMN IF EXISTS fallback_model,
                    DROP COLUMN IF EXISTS schedule_window,
                    DROP COLUMN IF EXISTS schedule_target_model
                """
            )
            await cur.execute(
                "ALTER TABLE llm_model_config ADD COLUMN IF NOT EXISTS cache_points_per_1m BIGINT NOT NULL DEFAULT 0"
            )
            await cur.execute(
                "ALTER TABLE llm_model_config ADD COLUMN IF NOT EXISTS cache_write_points_per_1m BIGINT NOT NULL DEFAULT 0"
            )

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
                "ALTER TABLE llm_user_account DROP COLUMN IF EXISTS frozen_micro"
            )

            await cur.execute(
                "ALTER TABLE llm_usage_log ADD COLUMN IF NOT EXISTS cached_tokens INT NOT NULL DEFAULT 0"
            )
            await cur.execute(
                "ALTER TABLE llm_usage_log ADD COLUMN IF NOT EXISTS cache_write_tokens INT NOT NULL DEFAULT 0"
            )
            await cur.execute(
                "ALTER TABLE llm_usage_log ADD COLUMN IF NOT EXISTS key_name TEXT NOT NULL DEFAULT ''"
            )
            await cur.execute(
                "ALTER TABLE llm_usage_log DROP COLUMN IF EXISTS held_micro"
            )
            await cur.execute(
                "UPDATE llm_usage_log SET status = 'failed' WHERE status NOT IN ('settled', 'failed')"
            )
            await cur.execute(
                """
                SELECT conname
                FROM pg_constraint
                WHERE conrelid = 'llm_usage_log'::regclass
                  AND contype = 'c'
                  AND pg_get_constraintdef(oid) ~* '\\mstatus\\M'
                """
            )
            for row in await cur.fetchall():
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

            if not had_cache_col:
                await cur.execute(
                    "UPDATE llm_model_config SET cache_points_per_1m = 200 WHERE model_name = %s AND input_points_per_1m = 1000 AND cache_points_per_1m = 0",
                    (chat_primary,),
                )
                await cur.execute(
                    "UPDATE llm_model_config SET cache_points_per_1m = 600 WHERE model_name = %s AND input_points_per_1m = 3000 AND cache_points_per_1m = 0",
                    (chat_fallback,),
                )

            for m in seed_models:
                await cur.execute(
                    """
                    INSERT INTO llm_model_config (
                        model_name, upstream_model, endpoint_type, upstream_url, api_key_env,
                        billing_mode, input_points_per_1m, output_points_per_1m,
                        cache_points_per_1m, cache_write_points_per_1m, call_price_micro,
                        default_max_tokens, rpm_limit, timeout_sec, max_retries, allowed_tiers, is_enabled
                    ) VALUES (
                        %s, %s, %s, %s, %s,
                        %s, %s, %s,
                        %s, %s, %s,
                        %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (model_name) DO NOTHING
                    """,
                    m,
                )

            for g in seed_route_groups:
                await cur.execute(
                    """
                    INSERT INTO llm_route_group (
                        group_name, endpoint_type, primary_model, fallback_models,
                        schedule_window, schedule_primary_model, is_enabled
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (group_name) DO NOTHING
                    """,
                    g,
                )

            for u in seed_users:
                await cur.execute(
                    """
                    INSERT INTO llm_user_account (
                        user_id, display_name, tier, balance_micro, daily_limit_micro, alert_5m_tokens
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (user_id) DO NOTHING
                    """,
                    u,
                )
        await conn.commit()
