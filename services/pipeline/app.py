"""Lakehouse + Qdrant pipeline service (Bronze -> Silver -> Contract -> Gold -> Publish + Docs)."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import duckdb
import httpx
import psycopg
import pyarrow as pa
import yaml
from botocore.exceptions import ClientError
from deltalake import DeltaTable, write_deltalake
from fastapi import Depends, FastAPI, HTTPException, Header, Response
from kafka import KafkaConsumer, TopicPartition
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel
from qdrant_client import QdrantClient
from qdrant_client.http import models as qm

@asynccontextmanager
async def lifespan(_: FastAPI):
    for _ in range(10):
        try:
            ensure_buckets()
            break
        except Exception:
            time.sleep(2)
    yield


app = FastAPI(title="vin-day28-pipeline", lifespan=lifespan)

PIPELINE_TOKEN = os.getenv("PIPELINE_TOKEN", "")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "")
LAKE_BUCKET = os.getenv("LAKE_BUCKET", "lake")
INGEST_DSN = os.getenv("INGEST_DSN", "")
QDRANT_URL = os.getenv("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.getenv("QDRANT_API_KEY", "")
LITELLM_URL = os.getenv("LITELLM_URL", "http://litellm:4000")
LITELLM_EMBED_KEY = os.getenv("LITELLM_PIPELINE_KEY", "") or os.getenv("LITELLM_MASTER_KEY", "")
DOCS_PATH = Path(os.getenv("DOCS_JSON_PATH", "/app/data/documents.json"))
CONTRACTS_DIR = Path(os.getenv("CONTRACTS_DIR", "/app/contracts"))

CDC_TOPICS = {
    "vin.crm.accounts": "accounts",
    "vin.erp.orders": "orders",
    "vin.erp.credit_requests": "credit_requests",
}
ID_PATTERNS = {
    "vin.crm.accounts": re.compile(r"^C-[0-9]+$"),
    "vin.erp.orders": re.compile(r"^O-[0-9]+$"),
    "vin.erp.credit_requests": re.compile(r"^R-[0-9]+$"),
}

STEP_COUNTER = Counter(
    "day28_pipeline_steps_total",
    "Total pipeline step executions",
    ["step", "outcome"],
)
GOLD_VERSION_GAUGE = Gauge(
    "day28_pipeline_gold_version",
    "Latest published Gold table version",
)
PUBLISHED_SECONDS_GAUGE = Gauge(
    "day28_pipeline_published_seconds",
    "Unix epoch timestamp of latest Gold publish",
)
CDC_DELAY_GAUGE = Gauge(
    "day28_pipeline_cdc_delay_seconds",
    "CDC delay in seconds at latest Gold publish",
)


class StepRequest(BaseModel):
    airflow_run_id: str = "manual"


def require_pipeline_token(authorization: str | None = Header(default=None)) -> None:
    if not PIPELINE_TOKEN:
        raise HTTPException(status_code=500, detail="PIPELINE_TOKEN not configured")
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.split(" ", 1)[1].strip()
    if not hmac.compare_digest(token, PIPELINE_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid pipeline token")


def storage_options() -> dict[str, str]:
    return {
        "AWS_ACCESS_KEY_ID": MINIO_ACCESS_KEY,
        "AWS_SECRET_ACCESS_KEY": MINIO_SECRET_KEY,
        "AWS_ENDPOINT_URL": MINIO_ENDPOINT,
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def delta_uri(rel_path: str) -> str:
    return f"s3://{LAKE_BUCKET}/{rel_path.lstrip('/')}"


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def ensure_buckets() -> None:
    client = s3_client()
    for bucket in (LAKE_BUCKET, "artifacts", "langfuse"):
        try:
            client.head_bucket(Bucket=bucket)
        except ClientError:
            client.create_bucket(Bucket=bucket)


def put_json_object(key: str, payload: Any) -> None:
    ensure_buckets()
    s3_client().put_object(
        Bucket=LAKE_BUCKET,
        Key=key.lstrip("/"),
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def get_json_object(key: str) -> Any | None:
    try:
        resp = s3_client().get_object(Bucket=LAKE_BUCKET, Key=key.lstrip("/"))
        return json.loads(resp["Body"].read().decode("utf-8"))
    except ClientError:
        return None


def read_delta_arrow(rel_path: str) -> pa.Table | None:
    try:
        dt = DeltaTable(delta_uri(rel_path), storage_options=storage_options())
        return dt.to_pyarrow_table()
    except Exception:
        return None


def delta_version(rel_path: str) -> int:
    try:
        dt = DeltaTable(delta_uri(rel_path), storage_options=storage_options())
        return int(dt.version())
    except Exception:
        return -1


def emit_lineage(
    step: str,
    run_id: str,
    event_type: str,
    inputs: list[str],
    outputs: list[str],
    row_count: int = 0,
    error_message: str | None = None,
) -> None:
    now = datetime.now(timezone.utc)
    event = {
        "eventType": event_type,
        "eventTime": now.isoformat().replace("+00:00", "Z"),
        "run": {
            "runId": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{run_id}:{step}")),
            "facets": {
                "parent": {"airflow_run_id": run_id},
                **({"errorMessage": {"message": error_message}} if error_message else {}),
            },
        },
        "job": {"namespace": "vin-day28", "name": f"pipeline.{step}"},
        "inputs": [{"namespace": "vin-day28-lake", "name": name} for name in inputs],
        "outputs": [
            {
                "namespace": "vin-day28-lake",
                "name": name,
                "facets": {"outputStatistics": {"rowCount": row_count}},
            }
            for name in outputs
        ],
        "producer": "https://vin-day28.local/pipeline",
    }
    ts_part = now.strftime("%H%M%S%f")
    key = f"lineage/{now.strftime('%Y%m%d')}/{ts_part}_{step}_{event_type.lower()}.json"
    put_json_object(key, event)


def _extract_key_id(raw_key: bytes | None) -> str | None:
    if not raw_key:
        return None
    try:
        obj = json.loads(raw_key.decode("utf-8"))
        if isinstance(obj, dict):
            payload = obj.get("payload", obj)
            return str(payload.get("id")) if payload.get("id") is not None else None
        return str(obj)
    except Exception:
        return raw_key.decode("utf-8", errors="ignore").strip() or None


def _coerce_ts_iso(val: Any) -> str:
    if val is None:
        return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(val, (int, float)):
        # Debezium adaptive_time_microseconds -> microseconds since epoch
        seconds = val / 1_000_000 if val > 10**14 else (val / 1000 if val > 10**11 else val)
        return datetime.fromtimestamp(seconds, tz=timezone.utc).isoformat().replace("+00:00", "Z")
    return str(val)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "pipeline"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/steps/bronze", dependencies=[Depends(require_pipeline_token)])
def step_bronze(req: StepRequest) -> dict[str, Any]:
    step = "bronze"
    emit_lineage(step, req.airflow_run_id, "START", list(CDC_TOPICS.keys()), ["bronze/cdc"])
    try:
        ensure_buckets()
        max_offsets: dict[str, int] = {}
        existing = read_delta_arrow("bronze/cdc")
        if existing is not None and existing.num_rows > 0:
            con = duckdb.connect()
            con.register("bronze_tbl", existing)
            rows = con.execute(
                "SELECT topic, MAX(offset_id) FROM bronze_tbl GROUP BY topic"
            ).fetchall()
            for topic, max_off in rows:
                max_offsets[str(topic)] = int(max_off)

        consumer = KafkaConsumer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            enable_auto_commit=False,
            consumer_timeout_ms=2500,
            auto_offset_reset="earliest",
        )
        tps: list[TopicPartition] = []
        for topic in CDC_TOPICS:
            parts = consumer.partitions_for_topic(topic) or {0}
            for p in parts:
                tps.append(TopicPartition(topic, p))
        consumer.assign(tps)
        end_offsets = consumer.end_offsets(tps)
        for tp in tps:
            start_off = max_offsets.get(tp.topic, -1) + 1
            consumer.seek(tp, start_off)

        valid_rows: list[dict[str, Any]] = []
        quarantine_rows: list[dict[str, Any]] = []

        if any(end_offsets.get(tp, 0) > max_offsets.get(tp.topic, -1) + 1 for tp in tps):
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and len(valid_rows) < 10000:
                polled = consumer.poll(timeout_ms=800, max_records=1000)
                if not polled:
                    break
                for tp, messages in polled.items():
                    for msg in messages:
                        key_id = _extract_key_id(msg.key)
                        if msg.value is None:
                            # Tombstone event after delete
                            if key_id and ID_PATTERNS[tp.topic].match(key_id):
                                valid_rows.append(
                                    {
                                        "topic": tp.topic,
                                        "offset_id": int(msg.offset),
                                        "key_id": key_id,
                                        "op": "d",
                                        "after_json": None,
                                        "source_ms": int(msg.timestamp),
                                    }
                                )
                            continue
                        try:
                            raw = json.loads(msg.value.decode("utf-8"))
                            payload = raw.get("payload", raw) if isinstance(raw, dict) else {}
                            op = str(payload.get("op", ""))
                            if op not in {"c", "u", "r", "d"}:
                                raise ValueError(f"Invalid op '{op}'")
                            record_obj = payload.get("before") if op == "d" else payload.get("after")
                            if not isinstance(record_obj, dict):
                                raise ValueError("Missing after/before object")
                            rec_id = str(record_obj.get("id") or key_id or "")
                            if not ID_PATTERNS[tp.topic].match(rec_id):
                                raise ValueError(f"Invalid id '{rec_id}' for {tp.topic}")
                            src_ms = int(
                                (payload.get("source") or {}).get("ts_ms") or msg.timestamp or 0
                            )
                            valid_rows.append(
                                {
                                    "topic": tp.topic,
                                    "offset_id": int(msg.offset),
                                    "key_id": rec_id,
                                    "op": op,
                                    "after_json": None
                                    if op == "d"
                                    else json.dumps(record_obj, ensure_ascii=False),
                                    "source_ms": src_ms,
                                }
                            )
                        except Exception as exc:
                            STEP_COUNTER.labels(
                                step="bronze_contract_failure", outcome="failed"
                            ).inc()
                            quarantine_rows.append(
                                {
                                    "topic": tp.topic,
                                    "offset": int(msg.offset),
                                    "key_id": key_id,
                                    "error": str(exc),
                                }
                            )
        consumer.close()

        if quarantine_rows:
            put_json_object(
                f"quarantine/bronze_{req.airflow_run_id}_{int(time.time())}.json",
                quarantine_rows,
            )

        if not valid_rows:
            emit_lineage(step, req.airflow_run_id, "COMPLETE", list(CDC_TOPICS.keys()), ["bronze/cdc"], 0)
            STEP_COUNTER.labels(step=step, outcome="ok").inc()
            return {"changed": False, "rows": 0, "quarantined": len(quarantine_rows)}

        schema = pa.schema(
            [
                ("topic", pa.string()),
                ("offset_id", pa.int64()),
                ("key_id", pa.string()),
                ("op", pa.string()),
                ("after_json", pa.string()),
                ("source_ms", pa.int64()),
            ]
        )
        arrow_tbl = pa.Table.from_pylist(valid_rows, schema=schema)
        write_deltalake(
            delta_uri("bronze/cdc"),
            arrow_tbl,
            mode="append",
            storage_options=storage_options(),
        )
        emit_lineage(
            step, req.airflow_run_id, "COMPLETE", list(CDC_TOPICS.keys()), ["bronze/cdc"], len(valid_rows)
        )
        STEP_COUNTER.labels(step=step, outcome="ok").inc()
        return {"changed": True, "rows": len(valid_rows), "quarantined": len(quarantine_rows)}
    except Exception as exc:
        emit_lineage(step, req.airflow_run_id, "FAIL", list(CDC_TOPICS.keys()), ["bronze/cdc"], 0, str(exc))
        STEP_COUNTER.labels(step=step, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/silver", dependencies=[Depends(require_pipeline_token)])
def step_silver(req: StepRequest) -> dict[str, Any]:
    step = "silver"
    emit_lineage(step, req.airflow_run_id, "START", ["bronze/cdc"], ["silver/accounts", "silver/orders", "silver/credit_requests"])
    try:
        bronze = read_delta_arrow("bronze/cdc")
        if bronze is None:
            raise HTTPException(status_code=400, detail="bronze/cdc does not exist yet")

        con = duckdb.connect()
        con.register("bronze_cdc", bronze)
        counts: dict[str, int] = {}

        for topic, table_name in CDC_TOPICS.items():
            rows = con.execute(
                """
                WITH ranked AS (
                    SELECT *,
                           ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
                    FROM bronze_cdc
                    WHERE topic = ?
                )
                SELECT op, after_json
                FROM ranked
                WHERE rn = 1 AND op <> 'd' AND after_json IS NOT NULL
                """,
                [topic],
            ).fetchall()

            parsed: list[dict[str, Any]] = []
            for _, after_json in rows:
                obj = json.loads(after_json)
                if table_name == "accounts":
                    parsed.append(
                        {
                            "id": str(obj["id"]),
                            "display_name": str(obj["display_name"]),
                            "region": str(obj["region"]),
                            "segment": str(obj["segment"]),
                            "status": str(obj["status"]),
                            "credit_vnd": int(obj["credit_vnd"]),
                            "updated_at": _coerce_ts_iso(obj.get("updated_at")),
                        }
                    )
                elif table_name == "orders":
                    parsed.append(
                        {
                            "id": str(obj["id"]),
                            "account_id": str(obj["account_id"]),
                            "amount_vnd": int(obj["amount_vnd"]),
                            "status": str(obj["status"]),
                            "updated_at": _coerce_ts_iso(obj.get("updated_at")),
                        }
                    )
                elif table_name == "credit_requests":
                    parsed.append(
                        {
                            "id": str(obj["id"]),
                            "account_id": str(obj["account_id"]),
                            "requested_vnd": int(obj["requested_vnd"]),
                            "reason": str(obj["reason"]),
                            "status": str(obj["status"]),
                            "idempotency_key": str(obj["idempotency_key"]),
                            "updated_at": _coerce_ts_iso(obj.get("updated_at")),
                        }
                    )

            schemas = {
                "accounts": pa.schema(
                    [
                        ("id", pa.string()),
                        ("display_name", pa.string()),
                        ("region", pa.string()),
                        ("segment", pa.string()),
                        ("status", pa.string()),
                        ("credit_vnd", pa.int64()),
                        ("updated_at", pa.string()),
                    ]
                ),
                "orders": pa.schema(
                    [
                        ("id", pa.string()),
                        ("account_id", pa.string()),
                        ("amount_vnd", pa.int64()),
                        ("status", pa.string()),
                        ("updated_at", pa.string()),
                    ]
                ),
                "credit_requests": pa.schema(
                    [
                        ("id", pa.string()),
                        ("account_id", pa.string()),
                        ("requested_vnd", pa.int64()),
                        ("reason", pa.string()),
                        ("status", pa.string()),
                        ("idempotency_key", pa.string()),
                        ("updated_at", pa.string()),
                    ]
                ),
            }
            tbl = pa.Table.from_pylist(parsed, schema=schemas[table_name])
            write_deltalake(
                delta_uri(f"silver/{table_name}"),
                tbl,
                mode="overwrite",
                schema_mode="overwrite",
                storage_options=storage_options(),
            )
            counts[table_name] = len(parsed)

        total_rows = sum(counts.values())
        emit_lineage(
            step,
            req.airflow_run_id,
            "COMPLETE",
            ["bronze/cdc"],
            ["silver/accounts", "silver/orders", "silver/credit_requests"],
            total_rows,
        )
        STEP_COUNTER.labels(step=step, outcome="ok").inc()
        return {"changed": True, "counts": counts}
    except HTTPException:
        STEP_COUNTER.labels(step=step, outcome="failed").inc()
        raise
    except Exception as exc:
        emit_lineage(step, req.airflow_run_id, "FAIL", ["bronze/cdc"], ["silver/*"], 0, str(exc))
        STEP_COUNTER.labels(step=step, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


def run_contract_checks(contract_file: Path, tables: dict[str, pa.Table]) -> tuple[list[dict[str, Any]], int]:
    spec = yaml.safe_load(contract_file.read_text(encoding="utf-8"))
    con = duckdb.connect()
    for view_name, tbl in tables.items():
        con.register(view_name, tbl)
    failed: list[dict[str, Any]] = []
    checks = spec.get("checks", [])
    for chk in checks:
        violations = int(con.execute(chk["sql"]).fetchone()[0])
        if violations > 0:
            failed.append(
                {
                    "id": chk["id"],
                    "dataset": chk["dataset"],
                    "description": chk.get("description", ""),
                    "violations": violations,
                }
            )
    return failed, len(checks)


@app.post("/steps/contract", dependencies=[Depends(require_pipeline_token)])
def step_contract(req: StepRequest) -> dict[str, Any]:
    step = "contract"
    inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    emit_lineage(step, req.airflow_run_id, "START", inputs, ["contracts/"])
    try:
        acc = read_delta_arrow("silver/accounts")
        orders = read_delta_arrow("silver/orders")
        reqs = read_delta_arrow("silver/credit_requests")
        if acc is None or orders is None or reqs is None:
            raise HTTPException(status_code=400, detail="Silver tables missing")

        failed, total_checks = run_contract_checks(
            CONTRACTS_DIR / "silver_contract.yaml",
            {
                "silver_accounts": acc,
                "silver_orders": orders,
                "silver_credit_requests": reqs,
            },
        )
        report = {
            "airflow_run_id": req.airflow_run_id,
            "checked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "total_checks": total_checks,
            "ok": len(failed) == 0,
            "failed": failed,
        }
        put_json_object(f"contracts/silver_{req.airflow_run_id}_{int(time.time())}.json", report)

        if failed:
            put_json_object(f"quarantine/silver_{req.airflow_run_id}_{int(time.time())}.json", report)
            emit_lineage(step, req.airflow_run_id, "FAIL", inputs, ["quarantine/"], len(failed), "Contract failed")
            STEP_COUNTER.labels(step=step, outcome="failed").inc()
            return Response(
                status_code=422,
                content=json.dumps({"message": "Silver contract check failed", "failed": failed}, ensure_ascii=False),
                media_type="application/json",
            )

        emit_lineage(step, req.airflow_run_id, "COMPLETE", inputs, ["contracts/"], total_checks)
        STEP_COUNTER.labels(step=step, outcome="ok").inc()
        return {"ok": True, "changed": True, "checks": total_checks}
    except HTTPException:
        raise
    except Exception as exc:
        emit_lineage(step, req.airflow_run_id, "FAIL", inputs, ["contracts/"], 0, str(exc))
        STEP_COUNTER.labels(step=step, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/gold", dependencies=[Depends(require_pipeline_token)])
def step_gold(req: StepRequest) -> dict[str, Any]:
    step = "gold"
    inputs = ["silver/accounts", "silver/orders", "silver/credit_requests"]
    outputs = ["gold/account_facts", "gold/region_summary"]
    emit_lineage(step, req.airflow_run_id, "START", inputs, outputs)
    try:
        acc = read_delta_arrow("silver/accounts")
        orders = read_delta_arrow("silver/orders")
        reqs = read_delta_arrow("silver/credit_requests")
        if acc is None or orders is None or reqs is None:
            raise HTTPException(status_code=400, detail="Silver tables missing")

        con = duckdb.connect()
        con.register("silver_accounts", acc)
        con.register("silver_orders", orders)
        con.register("silver_credit_requests", reqs)

        facts_arrow = con.execute(
            """
            WITH order_agg AS (
                SELECT account_id,
                       COUNT(*) AS confirmed_orders_count,
                       CAST(COALESCE(SUM(amount_vnd), 0) AS BIGINT) AS confirmed_total_vnd
                FROM silver_orders
                WHERE status IN ('confirmed', 'paid')
                GROUP BY account_id
            ),
            req_agg AS (
                SELECT account_id,
                       COUNT(*) AS open_credit_requests
                FROM silver_credit_requests
                WHERE status = 'submitted'
                GROUP BY account_id
            )
            SELECT a.id AS account_id,
                   a.display_name,
                   a.region,
                   a.segment,
                   a.status,
                   CAST(a.credit_vnd AS BIGINT) AS credit_vnd,
                   CAST(COALESCE(o.confirmed_orders_count, 0) AS INTEGER) AS confirmed_orders_count,
                   CAST(COALESCE(o.confirmed_total_vnd, 0) AS BIGINT) AS confirmed_total_vnd,
                   CAST(COALESCE(r.open_credit_requests, 0) AS INTEGER) AS open_credit_requests
            FROM silver_accounts a
            LEFT JOIN order_agg o ON a.id = o.account_id
            LEFT JOIN req_agg r ON a.id = r.account_id
            ORDER BY a.id
            """
        ).fetch_arrow_table()

        write_deltalake(
            delta_uri("gold/account_facts"),
            facts_arrow,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=storage_options(),
        )

        con.register("gold_facts", facts_arrow)
        region_arrow = con.execute(
            """
            SELECT region,
                   CAST(COUNT(*) AS INTEGER) AS accounts_count,
                   CAST(COALESCE(SUM(credit_vnd), 0) AS BIGINT) AS total_credit_vnd,
                   CAST(COALESCE(SUM(confirmed_orders_count), 0) AS INTEGER) AS confirmed_orders_count,
                   CAST(COALESCE(SUM(confirmed_total_vnd), 0) AS BIGINT) AS confirmed_total_vnd
            FROM gold_facts
            GROUP BY region
            ORDER BY region
            """
        ).fetch_arrow_table()

        write_deltalake(
            delta_uri("gold/region_summary"),
            region_arrow,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=storage_options(),
        )

        v = delta_version("gold/account_facts")
        emit_lineage(step, req.airflow_run_id, "COMPLETE", inputs, outputs, facts_arrow.num_rows)
        STEP_COUNTER.labels(step=step, outcome="ok").inc()
        return {
            "changed": True,
            "gold_version": v,
            "account_facts_rows": facts_arrow.num_rows,
            "region_summary_rows": region_arrow.num_rows,
        }
    except HTTPException:
        raise
    except Exception as exc:
        emit_lineage(step, req.airflow_run_id, "FAIL", inputs, outputs, 0, str(exc))
        STEP_COUNTER.labels(step=step, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/publish", dependencies=[Depends(require_pipeline_token)])
def step_publish(req: StepRequest) -> dict[str, Any]:
    step = "publish"
    emit_lineage(step, req.airflow_run_id, "START", ["gold/account_facts"], ["serving.account_features"])
    try:
        facts = read_delta_arrow("gold/account_facts")
        if facts is None:
            raise HTTPException(status_code=400, detail="gold/account_facts missing")
        v = delta_version("gold/account_facts")
        rows = facts.to_pylist()
        now_epoch = time.time()

        cdc_delay = 0.0
        bronze = read_delta_arrow("bronze/cdc")
        if bronze is not None and bronze.num_rows > 0:
            con = duckdb.connect()
            con.register("b", bronze)
            max_ms = con.execute("SELECT MAX(source_ms) FROM b").fetchone()[0]
            if max_ms:
                cdc_delay = max(0.0, round(now_epoch - (float(max_ms) / 1000.0), 3))

        with psycopg.connect(INGEST_DSN, autocommit=False) as conn:
            with conn.cursor() as cur:
                account_ids = [r["account_id"] for r in rows]
                if account_ids:
                    cur.execute(
                        "DELETE FROM serving.account_features WHERE NOT (account_id = ANY(%s))",
                        (account_ids,),
                    )
                else:
                    cur.execute("DELETE FROM serving.account_features")

                cur.executemany(
                    """
                    INSERT INTO serving.account_features (
                        account_id, display_name, region, segment, status, credit_vnd,
                        confirmed_orders_count, confirmed_total_vnd, open_credit_requests,
                        gold_version, published_at
                    )
                    VALUES (
                        %(account_id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s, %(credit_vnd)s,
                        %(confirmed_orders_count)s, %(confirmed_total_vnd)s, %(open_credit_requests)s,
                        %(gold_version)s, NOW()
                    )
                    ON CONFLICT (account_id) DO UPDATE SET
                        display_name = EXCLUDED.display_name,
                        region = EXCLUDED.region,
                        segment = EXCLUDED.segment,
                        status = EXCLUDED.status,
                        credit_vnd = EXCLUDED.credit_vnd,
                        confirmed_orders_count = EXCLUDED.confirmed_orders_count,
                        confirmed_total_vnd = EXCLUDED.confirmed_total_vnd,
                        open_credit_requests = EXCLUDED.open_credit_requests,
                        gold_version = EXCLUDED.gold_version,
                        published_at = NOW()
                    """,
                    [{**r, "gold_version": v} for r in rows],
                )
            conn.commit()

        manifest = {
            "gold_version": v,
            "published_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "published_epoch": now_epoch,
            "cdc_delay_seconds": cdc_delay,
            "rows": len(rows),
        }
        put_json_object("manifests/latest.json", manifest)

        GOLD_VERSION_GAUGE.set(v)
        PUBLISHED_SECONDS_GAUGE.set(now_epoch)
        CDC_DELAY_GAUGE.set(cdc_delay)
        emit_lineage(step, req.airflow_run_id, "COMPLETE", ["gold/account_facts"], ["serving.account_features"], len(rows))
        STEP_COUNTER.labels(step=step, outcome="ok").inc()
        return {"changed": True, **manifest}
    except Exception as exc:
        emit_lineage(step, req.airflow_run_id, "FAIL", ["gold/account_facts"], ["serving.account_features"], 0, str(exc))
        STEP_COUNTER.labels(step=step, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_bronze", dependencies=[Depends(require_pipeline_token)])
def step_docs_bronze(req: StepRequest) -> dict[str, Any]:
    step = "docs_bronze"
    emit_lineage(step, req.airflow_run_id, "START", ["data/documents.json"], ["bronze/documents"])
    try:
        ensure_buckets()
        docs = json.loads(DOCS_PATH.read_text(encoding="utf-8"))
        existing = read_delta_arrow("bronze/documents")
        seen_hashes: set[tuple[str, str]] = set()
        if existing is not None:
            for r in existing.to_pylist():
                seen_hashes.add((r["id"], r["content_hash"]))

        new_rows: list[dict[str, Any]] = []
        now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        for idx, d in enumerate(docs):
            content_hash = hashlib.sha256(
                json.dumps(d, sort_keys=True, ensure_ascii=False).encode("utf-8")
            ).hexdigest()
            if (d["id"], content_hash) not in seen_hashes:
                new_rows.append(
                    {
                        "id": str(d["id"]),
                        "title": str(d["title"]),
                        "category": str(d["category"]),
                        "min_role": str(d["min_role"]),
                        "content": str(d["content"]),
                        "content_hash": content_hash,
                        "revision_ms": int(time.time() * 1000) + idx,
                        "ingested_at": now_iso,
                    }
                )

        if not new_rows:
            emit_lineage(step, req.airflow_run_id, "COMPLETE", ["data/documents.json"], ["bronze/documents"], 0)
            STEP_COUNTER.labels(step=step, outcome="ok").inc()
            return {"changed": False, "rows": 0}

        schema = pa.schema(
            [
                ("id", pa.string()),
                ("title", pa.string()),
                ("category", pa.string()),
                ("min_role", pa.string()),
                ("content", pa.string()),
                ("content_hash", pa.string()),
                ("revision_ms", pa.int64()),
                ("ingested_at", pa.string()),
            ]
        )
        write_deltalake(
            delta_uri("bronze/documents"),
            pa.Table.from_pylist(new_rows, schema=schema),
            mode="append",
            storage_options=storage_options(),
        )
        emit_lineage(step, req.airflow_run_id, "COMPLETE", ["data/documents.json"], ["bronze/documents"], len(new_rows))
        STEP_COUNTER.labels(step=step, outcome="ok").inc()
        return {"changed": True, "rows": len(new_rows)}
    except Exception as exc:
        emit_lineage(step, req.airflow_run_id, "FAIL", ["data/documents.json"], ["bronze/documents"], 0, str(exc))
        STEP_COUNTER.labels(step=step, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_silver", dependencies=[Depends(require_pipeline_token)])
def step_docs_silver(req: StepRequest) -> dict[str, Any]:
    step = "docs_silver"
    emit_lineage(step, req.airflow_run_id, "START", ["bronze/documents"], ["silver/documents"])
    try:
        bronze = read_delta_arrow("bronze/documents")
        if bronze is None:
            raise HTTPException(status_code=400, detail="bronze/documents missing")
        con = duckdb.connect()
        con.register("bronze_docs", bronze)
        silver_arrow = con.execute(
            """
            WITH ranked AS (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY revision_ms DESC) AS rn
                FROM bronze_docs
            )
            SELECT id, title, category, min_role, content, content_hash, ingested_at
            FROM ranked
            WHERE rn = 1
            ORDER BY id
            """
        ).fetch_arrow_table()
        write_deltalake(
            delta_uri("silver/documents"),
            silver_arrow,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=storage_options(),
        )
        emit_lineage(step, req.airflow_run_id, "COMPLETE", ["bronze/documents"], ["silver/documents"], silver_arrow.num_rows)
        STEP_COUNTER.labels(step=step, outcome="ok").inc()
        return {"changed": True, "rows": silver_arrow.num_rows}
    except HTTPException:
        raise
    except Exception as exc:
        emit_lineage(step, req.airflow_run_id, "FAIL", ["bronze/documents"], ["silver/documents"], 0, str(exc))
        STEP_COUNTER.labels(step=step, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_contract", dependencies=[Depends(require_pipeline_token)])
def step_docs_contract(req: StepRequest) -> dict[str, Any]:
    step = "docs_contract"
    emit_lineage(step, req.airflow_run_id, "START", ["silver/documents"], ["contracts/"])
    try:
        docs_tbl = read_delta_arrow("silver/documents")
        if docs_tbl is None:
            raise HTTPException(status_code=400, detail="silver/documents missing")
        failed, total_checks = run_contract_checks(
            CONTRACTS_DIR / "docs_contract.yaml",
            {"silver_documents": docs_tbl},
        )
        report = {
            "airflow_run_id": req.airflow_run_id,
            "checked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "total_checks": total_checks,
            "ok": len(failed) == 0,
            "failed": failed,
        }
        put_json_object(f"contracts/docs_{req.airflow_run_id}_{int(time.time())}.json", report)
        if failed:
            put_json_object(f"quarantine/docs_{req.airflow_run_id}_{int(time.time())}.json", report)
            emit_lineage(step, req.airflow_run_id, "FAIL", ["silver/documents"], ["quarantine/"], len(failed), "Docs contract failed")
            STEP_COUNTER.labels(step=step, outcome="failed").inc()
            return Response(
                status_code=422,
                content=json.dumps({"message": "Docs contract check failed", "failed": failed}, ensure_ascii=False),
                media_type="application/json",
            )
        emit_lineage(step, req.airflow_run_id, "COMPLETE", ["silver/documents"], ["contracts/"], total_checks)
        STEP_COUNTER.labels(step=step, outcome="ok").inc()
        return {"ok": True, "changed": True, "checks": total_checks}
    except HTTPException:
        raise
    except Exception as exc:
        emit_lineage(step, req.airflow_run_id, "FAIL", ["silver/documents"], ["contracts/"], 0, str(exc))
        STEP_COUNTER.labels(step=step, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/steps/docs_embed", dependencies=[Depends(require_pipeline_token)])
def step_docs_embed(req: StepRequest) -> dict[str, Any]:
    step = "docs_embed"
    emit_lineage(step, req.airflow_run_id, "START", ["silver/documents"], ["qdrant:docs"])
    try:
        docs_tbl = read_delta_arrow("silver/documents")
        if docs_tbl is None:
            raise HTTPException(status_code=400, detail="silver/documents missing")
        docs = docs_tbl.to_pylist()

        qdrant = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY, timeout=30.0)
        collections = [c.name for c in qdrant.get_collections().collections]
        if "docs" not in collections:
            qdrant.create_collection(
                collection_name="docs",
                vectors_config=qm.VectorParams(size=384, distance=qm.Distance.COSINE),
            )
        for field_name in ("doc_id", "category", "min_role"):
            qdrant.create_payload_index(
                collection_name="docs",
                field_name=field_name,
                field_schema=qm.PayloadSchemaType.KEYWORD,
            )

        points: list[qm.PointStruct] = []
        headers = {"Authorization": f"Bearer {LITELLM_EMBED_KEY}"}
        with httpx.Client(timeout=60.0) as client:
            for i in range(0, len(docs), 16):
                batch = docs[i : i + 16]
                texts = [f"{d['title']}\n\n{d['content']}" for d in batch]
                resp = client.post(
                    f"{LITELLM_URL}/v1/embeddings",
                    headers=headers,
                    json={"model": "embed", "input": texts},
                )
                resp.raise_for_status()
                emb_data = resp.json()["data"]
                emb_data.sort(key=lambda item: item["index"])
                for d, item in zip(batch, emb_data):
                    vec = item["embedding"]
                    if len(vec) != 384:
                        raise ValueError(f"Expected 384-dim embedding, got {len(vec)}")
                    pid = int(hashlib.sha256(d["id"].encode("utf-8")).hexdigest()[:15], 16)
                    points.append(
                        qm.PointStruct(
                            id=pid,
                            vector=vec,
                            payload={
                                "doc_id": d["id"],
                                "title": d["title"],
                                "category": d["category"],
                                "min_role": d["min_role"],
                                "content": d["content"],
                            },
                        )
                    )

        if points:
            qdrant.upsert(collection_name="docs", points=points, wait=True)

        valid_doc_ids = {d["id"] for d in docs}
        existing_points, _ = qdrant.scroll(collection_name="docs", limit=2000, with_payload=True, with_vectors=False)
        stale_ids = [
            pt.id for pt in existing_points if (pt.payload or {}).get("doc_id") not in valid_doc_ids
        ]
        if stale_ids:
            qdrant.delete(collection_name="docs", points_selector=qm.PointIdsList(points=stale_ids), wait=True)

        emit_lineage(step, req.airflow_run_id, "COMPLETE", ["silver/documents"], ["qdrant:docs"], len(points))
        STEP_COUNTER.labels(step=step, outcome="ok").inc()
        return {"changed": True, "upserted": len(points), "deleted": len(stale_ids)}
    except Exception as exc:
        emit_lineage(step, req.airflow_run_id, "FAIL", ["silver/documents"], ["qdrant:docs"], 0, str(exc))
        STEP_COUNTER.labels(step=step, outcome="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/publication", dependencies=[Depends(require_pipeline_token)])
def get_publication() -> dict[str, Any]:
    manifest = get_json_object("manifests/latest.json")
    if not manifest:
        raise HTTPException(status_code=404, detail="No publication manifest yet")
    return manifest


@app.get("/facts/{account_id}", dependencies=[Depends(require_pipeline_token)])
def get_account_facts(account_id: str) -> dict[str, Any]:
    facts = read_delta_arrow("gold/account_facts")
    if facts is None:
        raise HTTPException(status_code=404, detail="gold/account_facts not built yet")
    manifest = get_json_object("manifests/latest.json") or {}
    v = manifest.get("gold_version", delta_version("gold/account_facts"))
    con = duckdb.connect()
    con.register("gold_facts", facts)
    rows = con.execute("SELECT * FROM gold_facts WHERE account_id = ?", [account_id]).fetch_arrow_table().to_pylist()
    if not rows:
        raise HTTPException(status_code=404, detail=f"Account {account_id} not found in Gold")
    row = rows[0]
    row["gold_version"] = v
    return row


@app.get("/gold/region_summary", dependencies=[Depends(require_pipeline_token)])
def get_region_summary() -> dict[str, Any]:
    summary = read_delta_arrow("gold/region_summary")
    if summary is None:
        raise HTTPException(status_code=404, detail="gold/region_summary not built yet")
    manifest = get_json_object("manifests/latest.json") or {}
    v = manifest.get("gold_version", delta_version("gold/account_facts"))
    return {"gold_version": v, "regions": summary.to_pylist()}


@app.get("/tables", dependencies=[Depends(require_pipeline_token)])
def get_tables() -> dict[str, Any]:
    tables = [
        "bronze/cdc",
        "bronze/documents",
        "silver/accounts",
        "silver/orders",
        "silver/credit_requests",
        "silver/documents",
        "gold/account_facts",
        "gold/region_summary",
    ]
    out: dict[str, Any] = {}
    for name in tables:
        tbl = read_delta_arrow(name)
        out[name] = {
            "version": delta_version(name),
            "rows": tbl.num_rows if tbl is not None else 0,
        }
    return out


@app.get("/lineage/events", dependencies=[Depends(require_pipeline_token)])
def get_lineage_events(limit: int = 20) -> dict[str, Any]:
    limit = max(1, min(limit, 100))
    client = s3_client()
    try:
        resp = client.list_objects_v2(Bucket=LAKE_BUCKET, Prefix="lineage/")
    except ClientError:
        return {"events": []}
    objs = sorted(resp.get("Contents", []), key=lambda o: o["Key"], reverse=True)[:limit]
    events = []
    for obj in objs:
        data = get_json_object(obj["Key"])
        if data:
            events.append(data)
    return {"events": events}

