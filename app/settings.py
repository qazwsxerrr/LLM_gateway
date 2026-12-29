from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

from dotenv import dotenv_values
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = PROJECT_ROOT / ".env"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=str(ENV_FILE),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    DATABASE_URL: str
    REDIS_URL: str = "redis://127.0.0.1:6379/0"

    GATEWAY_HOST: str = "127.0.0.1"
    GATEWAY_PORT: int = 8010
    ADMIN_API_TOKEN: str = ""
    UPSTREAM_TRUST_ENV: bool = False
    CORS_ALLOW_ORIGINS: str = (
        "http://127.0.0.1:8010,http://localhost:8010,"
        "http://127.0.0.1:5174,http://localhost:5174"
    )

    def cors_origins_list(self) -> list[str]:
        return [item.strip() for item in self.CORS_ALLOW_ORIGINS.split(",") if item.strip()]

    SILICONFLOW_BASE_URL: str = "https://api.siliconflow.cn/v1"
    SILICONFLOW_API_KEY: str = ""

    OPENAI_BASE_URL: str = "https://api.openai.com/v1"
    OPENAI_API_KEY: str = ""
    LLM_MODEL: str = "Qwen3.8-27B"

    FALLBACK_OPENAI_BASE_URL: str = "https://api.siliconflow.cn/v1"
    FALLBACK_OPENAI_API_KEY: str = ""
    FALLBACK_LLM_MODEL: str = "deepseek-ai/DeepSeek-V3"

    EMBEDDING_BASE_URL: str = "https://api.siliconflow.cn/v1"
    EMBEDDING_API_KEY: str = ""
    EMBEDDING_MODEL: str = "BAAI/bge-m3"
    EMBEDDING_DIM: int = 1024

    RERANK_BASE_URL: str = "https://api.siliconflow.cn/v1"
    RERANK_API_KEY: str = ""
    RERANK_MODEL: str = "BAAI/bge-reranker-v2-m3"
    RERANK_TIMEOUT_SEC: float = 30.0

    TENCENT_TOKENHUB_BASE_URL: str = "https://tokenhub.tencentmaas.com/v1"
    TENCENT_TOKENHUB_API_KEY: str = ""

    def _raw_env_lookup(self, key: str) -> str:
        if not key:
            return ""
        val = os.environ.get(key)
        if val and val.strip():
            return val.strip()
        if ENV_FILE.is_file():
            file_vals = dotenv_values(ENV_FILE)
            fval = file_vals.get(key)
            if fval and str(fval).strip():
                return str(fval).strip()
        attr = getattr(self, key, "")
        return str(attr).strip() if attr else ""

    def resolve_api_key(self, api_key_env: str) -> str:
        key_name = (api_key_env or "").strip()
        if not key_name:
            return ""
        val = self._raw_env_lookup(key_name)
        if val:
            return val
        if key_name == "RERANK_API_KEY":
            return self._raw_env_lookup("SILICONFLOW_API_KEY") or self._raw_env_lookup("EMBEDDING_API_KEY")
        if key_name in ("FALLBACK_OPENAI_API_KEY", "EMBEDDING_API_KEY"):
            return self._raw_env_lookup("SILICONFLOW_API_KEY")
        return ""

    def list_env_key_names(self) -> list[str]:
        found: set[str] = set()
        if ENV_FILE.is_file():
            for k, v in dotenv_values(ENV_FILE).items():
                if not k or k == "ADMIN_API_TOKEN":
                    continue
                if v and str(v).strip() and k.endswith(("_API_KEY", "_KEY", "_SECRET", "_TOKEN")):
                    found.add(k)
        for k, v in os.environ.items():
            if k != "ADMIN_API_TOKEN" and v and v.strip() and k.endswith("_API_KEY"):
                found.add(k)
        return sorted(found)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
