"""Verify checkpoints CP1..CP6 against the running Docker Compose stack."""

from __future__ import annotations

import argparse
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent


def load_env(path: Path) -> dict[str, str]:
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


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify CP1..CP6 on running stack.")
    parser.add_argument("--save-evidence", action="store_true")
    args = parser.parse_args()

    env = {**os.environ, **load_env(ROOT / ".env")}
    results: list[str] = [f"Checkpoint Verification @ {datetime.now(timezone.utc).isoformat()}"]
    failures = 0

    with httpx.Client(timeout=20.0) as client:
        # CP1: Core
        try:
            r_q_noauth = client.get("http://127.0.0.1:28107/collections")
            assert r_q_noauth.status_code in (401, 403), f"Qdrant allowed unauthenticated: {r_q_noauth.status_code}"
            r_l = client.get("http://127.0.0.1:28108/health/liveliness")
            assert r_l.status_code == 200
            r_emb = client.post(
                "http://127.0.0.1:28108/v1/embeddings",
                headers={"Authorization": f"Bearer {env['LITELLM_MASTER_KEY']}"},
                json={"model": "embed", "input": ["Kiểm tra embedding 384 chiều"]},
            )
            assert r_emb.status_code == 200 and len(r_emb.json()["data"][0]["embedding"]) == 384
            results.append("[PASS] CP1 Core (Qdrant auth, LiteLLM health, embed=384)")
        except Exception as exc:
            failures += 1
            results.append(f"[FAIL] CP1 Core: {exc}")

        # CP2: CDC
        try:
            r_conn = client.get("http://127.0.0.1:28115/connectors/vin-day28-pg/status")
            assert r_conn.status_code == 200 and r_conn.json()["connector"]["state"] == "RUNNING"
            results.append("[PASS] CP2 Debezium Connector RUNNING")
        except Exception as exc:
            failures += 1
            results.append(f"[FAIL] CP2 CDC: {exc}")

        # CP3: Lakehouse
        try:
            r_pub = client.get(
                "http://127.0.0.1:28116/publication",
                headers={"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"},
            )
            assert r_pub.status_code == 200 and r_pub.json()["gold_version"] >= 0
            results.append(f"[PASS] CP3 Lakehouse published gold_version={r_pub.json()['gold_version']}")
        except Exception as exc:
            failures += 1
            results.append(f"[FAIL] CP3 Lakehouse: {exc}")

        # CP4: Gateway, MCP, A2A
        try:
            r_card = client.get("http://127.0.0.1:28111/.well-known/agent-card.json")
            assert r_card.status_code == 200
            r_a2a_noauth = client.post("http://127.0.0.1:28111/", json={"jsonrpc": "2.0", "id": "1", "params": {"question": "hi"}})
            assert r_a2a_noauth.status_code in (401, 403)
            results.append("[PASS] CP4 A2A card public & POST protected")
        except Exception as exc:
            failures += 1
            results.append(f"[FAIL] CP4 Gateway/A2A: {exc}")

        # CP5: Agent API & Sandbox probe
        try:
            r_login = client.post(
                "http://127.0.0.1:28101/auth/login",
                json={"username": "analyst", "password": env["ANALYST_PASSWORD"]},
            )
            assert r_login.status_code == 200
            tok = r_login.json()["access_token"]
            r_probe = client.get(
                "http://127.0.0.1:28101/sandbox/probe",
                headers={"Authorization": f"Bearer {tok}"},
            )
            assert r_probe.status_code == 200
            results.append(f"[PASS] CP5 Agent API login & sandbox probe ({r_probe.json().get('runtime')})")
        except Exception as exc:
            failures += 1
            results.append(f"[FAIL] CP5 Agent API: {exc}")

        # CP6: Observability
        try:
            r_prom = client.get("http://127.0.0.1:28106/api/v1/targets")
            active = r_prom.json()["data"]["activeTargets"]
            up_count = sum(1 for t in active if t.get("health") == "up")
            assert up_count >= 10, f"Expected 10/10 targets up, got {up_count}/{len(active)}"
            r_graf = client.get("http://127.0.0.1:28105/api/health")
            assert r_graf.status_code == 200
            results.append(f"[PASS] CP6 Prometheus targets up {up_count}/{len(active)} & Grafana healthy")
        except Exception as exc:
            failures += 1
            results.append(f"[FAIL] CP6 Observability: {exc}")

    # Check containers
    ps = subprocess.run(
        ["docker", "compose", "ps", "--format", "table {{.Service}}\t{{.State}}\t{{.Health}}"],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
    )
    results.append("\n--- docker compose ps ---\n" + ps.stdout.strip())

    report = "\n".join(results) + "\n"
    print(report)
    if args.save_evidence:
        ev_path = ROOT / "evidence" / "cp-verify.txt"
        ev_path.parent.mkdir(parents=True, exist_ok=True)
        ev_path.write_text(report, encoding="utf-8")

    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()

