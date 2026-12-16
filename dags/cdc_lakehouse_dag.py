"""Airflow DAG: CDC Postgres -> Bronze -> Silver -> Contract -> Gold -> Publish (every 1 minute)."""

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
        with urllib.request.urlopen(req, timeout=180) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="ignore")
        if exc.code == 422:
            # Contract violation: fail immediately without Airflow retries
            raise AirflowFailException(f"Contract check failed (HTTP 422): {body}") from exc
        raise RuntimeError(f"Step {step} failed with HTTP {exc.code}: {body}") from exc


def _cdc_to_bronze(**context) -> bool:
    result = _call_step("bronze", **context)
    return bool(result.get("changed", False))


with DAG(
    dag_id="cdc_lakehouse_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
    },
    tags=["day28", "lakehouse", "cdc"],
) as dag:
    t_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=_cdc_to_bronze,
    )
    t_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=_call_step,
        op_kwargs={"step": "silver"},
    )
    t_contract = PythonOperator(
        task_id="contract_check",
        python_callable=_call_step,
        op_kwargs={"step": "contract"},
        retries=0,
    )
    t_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=_call_step,
        op_kwargs={"step": "gold"},
    )
    t_publish = PythonOperator(
        task_id="publish",
        python_callable=_call_step,
        op_kwargs={"step": "publish"},
    )

    t_bronze >> t_silver >> t_contract >> t_gold >> t_publish

