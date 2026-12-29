from __future__ import annotations

import hashlib
import secrets
from typing import Any

from fastapi import HTTPException, Request
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from app.settings import Settings

LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost", "testclient"}


def _extract_bearer(request: Request) -> str:
    auth = request.headers.get("Authorization", "").strip()
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return ""


def hash_api_key(raw_key: str) -> str:
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def mask_api_key(raw_key: str) -> str:
    if len(raw_key) > 14:
        return f"{raw_key[:10]}...{raw_key[-4:]}"
    return f"{raw_key[:6]}...{raw_key[-3:]}"


def generate_api_key() -> tuple[str, str, str]:
    raw_key = f"sk-gw-{secrets.token_urlsafe(32)}"
    return raw_key, hash_api_key(raw_key), mask_api_key(raw_key)


async def require_user(request: Request) -> dict[str, Any]:
    pool: AsyncConnectionPool = request.app.state.pool

    raw_key = _extract_bearer(request)
    if not raw_key:
        raise HTTPException(status_code=401, detail="Missing Bearer API key")

    key_hash = hash_api_key(raw_key)
    async with pool.connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT u.*, k.id AS api_key_id, k.key_name AS api_key_name, k.is_enabled AS key_enabled
                FROM llm_api_key k
                JOIN llm_user_account u ON u.user_id = k.user_id
                WHERE k.key_hash = %s
                """,
                (key_hash,),
            )
            row = await cur.fetchone()

    if row is None:
        raise HTTPException(status_code=401, detail="Invalid API key")
    if not row["key_enabled"]:
        raise HTTPException(status_code=403, detail="API key is disabled")
    if not row["is_enabled"]:
        raise HTTPException(status_code=403, detail="User account is disabled")

    return dict(row)


def check_model_tier(user: dict[str, Any], model_cfg: dict[str, Any]) -> None:
    allowed = model_cfg.get("allowed_tiers") or []
    if user["tier"] not in allowed:
        raise HTTPException(
            status_code=403,
            detail=f"Tier '{user['tier']}' is not permitted to access model '{model_cfg['model_name']}'",
        )


async def require_admin(request: Request) -> dict[str, Any]:
    settings: Settings = request.app.state.settings
    admin_token = settings.ADMIN_API_TOKEN.strip()
    token = _extract_bearer(request) or request.headers.get("X-Admin-Token", "").strip()

    if admin_token:
        if token and secrets.compare_digest(token, admin_token):
            return {"sub": "admin_token", "roles": ["admin"]}
        raise HTTPException(status_code=401, detail="Admin authentication required")

    client_host = (request.client.host if request.client else "").strip().lower()
    forwarded = bool(
        request.headers.get("x-forwarded-for", "").strip()
        or request.headers.get("x-real-ip", "").strip()
    )
    if client_host in LOOPBACK_HOSTS and not forwarded:
        return {"sub": "loopback_admin", "roles": ["admin"]}

    raise HTTPException(status_code=401, detail="Admin authentication required")
