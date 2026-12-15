"""Bootstrap Capstone Day 28 stack idempotently: env, data, compose up, DB seed, virtual keys, initial pipeline run."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent


def load_env_file(path: Path) -> dict[str, str]:
    vals: dict[str, str] = {}
    if not path.exists():
        return vals
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        vals[k.strip()] = v.strip()
    return vals


def run(cmd: list[str], env: dict[str, str] | None = None) -> None:
    print(f"+ {' '.join(cmd)}")
    subprocess.check_call(cmd, cwd=str(ROOT), env=env)


def wait_http(url: str, headers: dict[str, str] | None = None, timeout_s: int = 180) -> None:
    deadline = time.monotonic() + timeout_s
    last_err = ""
    while time.monotonic() < deadline:
        try:
            with httpx.Client(timeout=5.0) as client:
                r = client.get(url, headers=headers or {})
                if r.status_code < 400:
                    print(f"Ready: {url} ({r.status_code})")
                    return
                last_err = f"HTTP {r.status_code}"
        except Exception as exc:
            last_err = str(exc)
        time.sleep(3)
    raise TimeoutError(f"Timed out waiting for {url}: {last_err}")


def provision_litellm_key(
    litellm_url: str, master_key: str, key_value: str, alias: str, max_budget: float
) -> None:
    headers = {"Authorization": f"Bearer {master_key}"}
    with httpx.Client(timeout=15.0) as client:
        info = client.get(f"{litellm_url}/key/info", params={"key": key_value}, headers=headers)
        if info.status_code == 200:
            print(f"LiteLLM virtual key '{alias}' already provisioned")
            return
        resp = client.post(
            f"{litellm_url}/key/generate",
            headers=headers,
            json={
                "key": key_value,
                "key_alias": alias,
                "max_budget": max_budget,
                "budget_duration": "30d",
                "models": ["llm", "embed"],
            },
        )
        if resp.status_code < 300:
            print(f"Provisioned LiteLLM virtual key '{alias}' (budget=${max_budget})")
        else:
            print(f"Warning: could not provision key '{alias}': {resp.status_code} {resp.text[:200]}")


def trigger_step(pipeline_url: str, token: str, step: str, run_id: str) -> dict:
    with httpx.Client(timeout=180.0) as client:
        resp = client.post(
            f"{pipeline_url}/steps/{step}",
            headers={"Authorization": f"Bearer {token}"},
            json={"airflow_run_id": run_id},
        )
        resp.raise_for_status()
        data = resp.json()
        print(f"Step {step}: {data}")
        return data


def main() -> None:
    run([sys.executable, "scripts/init_env.py"])
    if not (ROOT / ".llm.env").exists():
        raise SystemExit("ERROR: Missing .llm.env with LLM_API_KEY and LLM_MODEL.")
    if not (ROOT / "models" / "paraphrase-multilingual-MiniLM-L12-v2" / "config.json").exists():
        run([sys.executable, "scripts/download_models.py"])

    env_map = {**os.environ, **load_env_file(ROOT / ".env"), **load_env_file(ROOT / ".llm.env")}
    run([sys.executable, "scripts/generate_data.py", "--seed", env_map.get("DATA_SEED", "42")], env=env_map)

    compose_cmd = [
        "docker",
        "compose",
        "--profile",
        "core",
        "--profile",
        "data",
        "--profile",
        "agents",
        "--profile",
        "observability",
        "up",
        "-d",
        "--build",
    ]
    run(compose_cmd, env=env_map)

    wait_http("http://127.0.0.1:28107/healthz", timeout_s=120)
    wait_http("http://127.0.0.1:28108/health/liveliness", timeout_s=180)
    wait_http("http://127.0.0.1:28115/connectors", timeout_s=120)
    wait_http("http://127.0.0.1:28116/health", timeout_s=120)
    wait_http("http://127.0.0.1:28101/health", timeout_s=180)

    # Seed Postgres via docker compose exec postgres or host if psycopg installed; use pipeline/mcp container-less or docker exec python
    # Easiest portable way: run seed inside postgres via python or copy? Let's invoke seed_postgres inside pipeline/agent_api or local python if psycopg exists.
    try:
        import psycopg  # noqa: F401
        seed_env = {
            **env_map,
            "CAPSTONE_ADMIN_DSN": f"postgresql://postgres:{env_map['PG_ADMIN_PASSWORD']}@127.0.0.1:5432/capstone",
        }
        # Postgres port isn't published to host per spec; run via docker compose exec into agent-api/pipeline or temp container on core-net!
        raise ImportError("Use container network to reach postgres")
    except ImportError:
        run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "pipeline",
                "python",
                "-c",
                (
                    "import json, os, psycopg; "
                    "from pathlib import Path; "
                    "dsn = os.environ['CAPSTONE_ADMIN_DSN']; "
                    "accs = json.loads(Path('/app/data/generated/accounts.json').read_text()); "
                    "ords = json.loads(Path('/app/data/generated/orders.json').read_text()); "
                    "reqs = json.loads(Path('/app/data/generated/credit_requests.json').read_text()); "
                    "conn = psycopg.connect(dsn); "
                    "cur = conn.cursor(); "
                    "cur.executemany('INSERT INTO crm.accounts VALUES (%(id)s,%(display_name)s,%(region)s,%(segment)s,%(status)s,%(credit_vnd)s,%(updated_at)s) ON CONFLICT (id) DO NOTHING', accs); "
                    "cur.executemany('INSERT INTO erp.orders VALUES (%(id)s,%(account_id)s,%(amount_vnd)s,%(status)s,%(updated_at)s) ON CONFLICT (id) DO NOTHING', ords); "
                    "cur.executemany('INSERT INTO erp.credit_requests VALUES (%(id)s,%(account_id)s,%(requested_vnd)s,%(reason)s,%(status)s,%(idempotency_key)s,%(updated_at)s) ON CONFLICT (idempotency_key) DO NOTHING', reqs); "
                    "conn.commit(); conn.close(); "
                    "print('Seeded Postgres successfully')"
                ),
            ],
            env={
                **env_map,
                "CAPSTONE_ADMIN_DSN": f"postgresql://postgres:{env_map['PG_ADMIN_PASSWORD']}@postgres:5432/capstone",
            },
        )

    litellm_url = "http://127.0.0.1:28108"
    master_key = env_map["LITELLM_MASTER_KEY"]
    provision_litellm_key(litellm_url, master_key, env_map["LITELLM_AGENT_KEY"], "agent-api", 1.0)
    provision_litellm_key(litellm_url, master_key, env_map["LITELLM_RESEARCH_KEY"], "research-agent", 0.5)
    provision_litellm_key(litellm_url, master_key, env_map["LITELLM_PIPELINE_KEY"], "pipeline", 0.1)

    # Give Debezium a few seconds to finish initial snapshot into Kafka
    time.sleep(8)
    ptoken = env_map["PIPELINE_TOKEN"]
    purl = "http://127.0.0.1:28116"
    run_id = f"bootstrap-{int(time.time())}"
    b = trigger_step(purl, ptoken, "bronze", run_id)
    if b.get("changed"):
        trigger_step(purl, ptoken, "silver", run_id)
        trigger_step(purl, ptoken, "contract", run_id)
        trigger_step(purl, ptoken, "gold", run_id)
        trigger_step(purl, ptoken, "publish", run_id)

    db = trigger_step(purl, ptoken, "docs_bronze", run_id)
    if db.get("changed"):
        trigger_step(purl, ptoken, "docs_silver", run_id)
        trigger_step(purl, ptoken, "docs_contract", run_id)
        trigger_step(purl, ptoken, "docs_embed", run_id)

    # Unpause Airflow DAGs
    for dag_id in ("cdc_lakehouse_pipeline", "docs_qdrant_pipeline"):
        subprocess.run(
            ["docker", "compose", "exec", "-T", "airflow-webserver", "airflow", "dags", "unpause", dag_id],
            cwd=str(ROOT),
            check=False,
        )

    print("Capstone Day 28 stack is UP and bootstrapped.")


if __name__ == "__main__":
    main()
