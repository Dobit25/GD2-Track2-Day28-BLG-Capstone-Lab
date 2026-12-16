"""Idempotently initialize .env with random secrets and verify .llm.env exists."""

from __future__ import annotations

import base64
import os
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_PATH = ROOT / ".env"
LLM_ENV_PATH = ROOT / ".llm.env"


def _fernet_key() -> str:
    return base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")


def _default_values() -> dict[str, str]:
    return {
        "PG_ADMIN_PASSWORD": secrets.token_hex(16),
        "CDC_PASSWORD": secrets.token_hex(16),
        "INGEST_DB_PASSWORD": secrets.token_hex(16),
        "APP_DB_PASSWORD": secrets.token_hex(16),
        "AIRFLOW_DB_PASSWORD": secrets.token_hex(16),
        "LITELLM_DB_PASSWORD": secrets.token_hex(16),
        "LANGFUSE_DB_PASSWORD": secrets.token_hex(16),
        "AGENT_DB_PASSWORD": secrets.token_hex(16),
        "MINIO_ROOT_USER": "minioadmin",
        "MINIO_ROOT_PASSWORD": secrets.token_hex(16),
        "QDRANT_API_KEY": secrets.token_hex(16),
        "LITELLM_MASTER_KEY": f"sk-master-{secrets.token_hex(16)}",
        "JWT_SECRET": secrets.token_hex(24),
        "PIPELINE_TOKEN": secrets.token_hex(20),
        "SANDBOX_TOKEN": secrets.token_hex(20),
        "A2A_TOKEN": secrets.token_hex(20),
        "ANALYST_PASSWORD": secrets.token_hex(16),
        "VIEWER_PASSWORD": secrets.token_hex(16),
        "REDIS_PASSWORD": secrets.token_hex(16),
        "AIRFLOW_FERNET_KEY": _fernet_key(),
        "AIRFLOW_ADMIN_PASSWORD": secrets.token_hex(16),
        "AIRFLOW_SECRET_KEY": secrets.token_hex(24),
        "LANGFUSE_NEXTAUTH_SECRET": secrets.token_hex(24),
        "LANGFUSE_SALT": secrets.token_hex(16),
        "LANGFUSE_ENCRYPTION_KEY": secrets.token_hex(32),
        "LANGFUSE_INIT_ORG_ID": "vin-day28-org",
        "LANGFUSE_INIT_PROJECT_ID": "vin-day28-project",
        "LANGFUSE_INIT_PROJECT_PUBLIC_KEY": f"pk-lf-{secrets.token_hex(16)}",
        "LANGFUSE_INIT_PROJECT_SECRET_KEY": f"sk-lf-{secrets.token_hex(16)}",
        "LANGFUSE_INIT_USER_EMAIL": "admin@vinday28.local",
        "LANGFUSE_INIT_USER_PASSWORD": secrets.token_hex(16),
        "CLICKHOUSE_USER": "langfuse",
        "CLICKHOUSE_PASSWORD": secrets.token_hex(16),
        "GRAFANA_ADMIN_USER": "admin",
        "GRAFANA_ADMIN_PASSWORD": secrets.token_hex(16),
        "LITELLM_AGENT_KEY": f"sk-agent-{secrets.token_hex(16)}",
        "LITELLM_RESEARCH_KEY": f"sk-research-{secrets.token_hex(16)}",
        "LITELLM_PIPELINE_KEY": f"sk-pipeline-{secrets.token_hex(16)}",
        "EMBEDDING_MODEL_NAME": "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
        "DATA_SEED": "42",
    }


def _load_env(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    if not path.exists():
        return data
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip()
    return data


def main() -> None:
    existing = _load_env(ENV_PATH)
    defaults = _default_values()
    merged = {**defaults, **{k: v for k, v in existing.items() if v}}
    lines = [f"{k}={v}" for k, v in merged.items()]
    ENV_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")
    try:
        os.chmod(ENV_PATH, 0o600)
    except OSError:
        pass
    print(f"Environment ready at {ENV_PATH} ({len(merged)} keys)")

    prom_secrets_dir = ROOT / "infra" / "prometheus" / "secrets"
    prom_secrets_dir.mkdir(parents=True, exist_ok=True)
    for fname, val in [
        ("litellm.token", merged["LITELLM_MASTER_KEY"]),
        ("qdrant.token", merged["QDRANT_API_KEY"]),
    ]:
        fpath = prom_secrets_dir / fname
        fpath.write_text(val, encoding="utf-8")
        try:
            os.chmod(fpath, 0o600)
        except OSError:
            pass

    if not LLM_ENV_PATH.exists():
        print(
            "WARNING: .llm.env not found. Create .llm.env (chmod 600) with:\n"
            "  LLM_API_KEY=<your-provider-key>\n"
            "  LLM_MODEL=openrouter/anthropic/claude-3.5-haiku\n"
            "before calling `make up`."
        )


if __name__ == "__main__":
    main()

