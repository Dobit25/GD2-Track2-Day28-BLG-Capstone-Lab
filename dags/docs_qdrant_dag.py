"""Airflow DAG: Policy Documents JSON -> Bronze -> Silver -> Contract -> Embed -> Qdrant (every 10 minutes)."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.getenv("PIPELINE_URL", "http://pipeline:8000")
PIPELINE_TOKEN = os.getenv("PIPELINE_TOKEN", "")


def _call_step(step: str, **context) -> dict:
    run_id = context["run_id"]
    req = urllib.request.Request(
        f"{PIPELINE_URL}/steps/{step}",
        data=json.dumps({"airflow_run_id": run_id}).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {PIPELINE_TOKEN}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=240) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="ignore")
        if exc.code == 422:
            raise AirflowFailException(f"Docs contract failed (HTTP 422): {body}") from exc
        raise RuntimeError(f"Step {step} failed with HTTP {exc.code}: {body}") from exc


def _docs_bronze(**context) -> bool:
    result = _call_step("docs_bronze", **context)
    return bool(result.get("changed", False))


with DAG(
    dag_id="docs_qdrant_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": timedelta(seconds=20),
    },
    tags=["day28", "docs", "qdrant"],
) as dag:
    t_bronze = ShortCircuitOperator(
        task_id="docs_bronze",
        python_callable=_docs_bronze,
    )
    t_silver = PythonOperator(
        task_id="docs_silver",
        python_callable=_call_step,
        op_kwargs={"step": "docs_silver"},
    )
    t_contract = PythonOperator(
        task_id="docs_contract",
        python_callable=_call_step,
        op_kwargs={"step": "docs_contract"},
        retries=0,
    )
    t_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=_call_step,
        op_kwargs={"step": "docs_embed"},
    )

    t_bronze >> t_silver >> t_contract >> t_embed

