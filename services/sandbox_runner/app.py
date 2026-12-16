"""sandbox-runner: Hardened ephemeral Python container execution via Docker SDK."""

from __future__ import annotations

import hmac
import os
import time
from typing import Any

import docker
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

app = FastAPI(title="vin-day28-sandbox-runner")

SANDBOX_TOKEN = os.getenv("SANDBOX_TOKEN", "")
SANDBOX_IMAGE = os.getenv("SANDBOX_IMAGE", "python:3.12-slim")
SANDBOX_TIMEOUT_S = int(os.getenv("SANDBOX_TIMEOUT_S", "10"))

SANDBOX_COUNTER = Counter(
    "day28_sandbox_runs_total",
    "Total sandbox execution runs",
    ["outcome"],
)


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=8000)


def require_sandbox_token(authorization: str | None = Header(default=None)) -> None:
    if not SANDBOX_TOKEN:
        raise HTTPException(status_code=500, detail="SANDBOX_TOKEN not configured")
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.split(" ", 1)[1].strip()
    if not hmac.compare_digest(token, SANDBOX_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid sandbox token")


def _detect_runtime(client: docker.DockerClient) -> str:
    try:
        info = client.info()
        runtimes = info.get("Runtimes") or {}
        if "runsc" in runtimes:
            return "runsc"
    except Exception:
        pass
    return "runc"


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "sandbox-runner"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe", dependencies=[Depends(require_sandbox_token)])
def probe() -> dict[str, Any]:
    client = docker.from_env()
    runtime = _detect_runtime(client)
    info = client.info()
    return {
        "kernel": info.get("KernelVersion", os.uname().release if hasattr(os, "uname") else "unknown"),
        "runtime": runtime,
        "image": SANDBOX_IMAGE,
    }


@app.post("/run", dependencies=[Depends(require_sandbox_token)])
def run_code(req: RunRequest) -> dict[str, Any]:
    client = docker.from_env()
    selected_runtime = _detect_runtime(client)
    started = time.monotonic()
    container = None
    timed_out = False
    exit_code = -1
    stdout_text = ""
    stderr_text = ""
    oom_killed = False
    actual_runtime = selected_runtime

    try:
        create_kwargs: dict[str, Any] = {
            "image": SANDBOX_IMAGE,
            "command": ["python", "-I", "-c", req.code],
            "network_mode": "none",
            "read_only": True,
            "cap_drop": ["ALL"],
            "security_opt": ["no-new-privileges:true"],
            "user": "65534:65534",
            "pids_limit": 64,
            "mem_limit": "128m",
            "memswap_limit": "128m",
            "nano_cpus": 500_000_000,
            "tmpfs": {"/tmp": "rw,noexec,nosuid,size=32m"},
            "detach": True,
        }
        if selected_runtime == "runsc":
            create_kwargs["runtime"] = "runsc"

        container = client.containers.create(**create_kwargs)
        container.start()
        try:
            wait_res = container.wait(timeout=SANDBOX_TIMEOUT_S)
            exit_code = int(wait_res.get("StatusCode", -1))
        except Exception:
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except Exception:
                pass

        container.reload()
        attrs = container.attrs or {}
        state = attrs.get("State") or {}
        oom_killed = bool(state.get("OOMKilled", False))
        actual_runtime = (attrs.get("HostConfig") or {}).get("Runtime") or selected_runtime
        stdout_text = container.logs(stdout=True, stderr=False).decode("utf-8", errors="replace")[:4000]
        stderr_text = container.logs(stdout=False, stderr=True).decode("utf-8", errors="replace")[:2000]

        outcome = "timeout" if timed_out else ("ok" if exit_code == 0 else "error")
        SANDBOX_COUNTER.labels(outcome=outcome).inc()
        return {
            "exit_code": exit_code,
            "timed_out": timed_out,
            "stdout": stdout_text,
            "stderr": stderr_text,
            "oom_killed": oom_killed,
            "runtime": actual_runtime,
            "seconds": round(time.monotonic() - started, 3),
        }
    except Exception as exc:
        SANDBOX_COUNTER.labels(outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except Exception:
                pass

