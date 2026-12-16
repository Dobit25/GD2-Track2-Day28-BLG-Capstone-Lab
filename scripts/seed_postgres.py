"""Idempotently seed PostgreSQL capstone database from generated JSON files."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import psycopg


def load_json(path: Path) -> list[dict]:
    return json.loads(path.read_text(encoding="utf-8"))


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed Postgres capstone DB.")
    parser.add_argument("--data-dir", type=Path, default=Path("data/generated"))
    parser.add_argument("--reset", action="store_true", help="Truncate tables before seeding")
    parser.add_argument(
        "--dsn",
        default=os.getenv(
            "CAPSTONE_ADMIN_DSN",
            f"postgresql://postgres:{os.getenv('PG_ADMIN_PASSWORD', '')}@127.0.0.1:5432/capstone",
        ),
    )
    args = parser.parse_args()

    accounts = load_json(args.data_dir / "accounts.json")
    orders = load_json(args.data_dir / "orders.json")
    credit_requests = load_json(args.data_dir / "credit_requests.json")

    with psycopg.connect(args.dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            if args.reset:
                cur.execute(
                    "TRUNCATE TABLE erp.credit_requests, erp.orders, crm.accounts, serving.account_features;"
                )

            cur.executemany(
                """
                INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at)
                VALUES (%(id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s, %(credit_vnd)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                accounts,
            )
            cur.executemany(
                """
                INSERT INTO erp.orders (id, account_id, amount_vnd, status, updated_at)
                VALUES (%(id)s, %(account_id)s, %(amount_vnd)s, %(status)s, %(updated_at)s)
                ON CONFLICT (id) DO NOTHING
                """,
                orders,
            )
            cur.executemany(
                """
                INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                VALUES (%(id)s, %(account_id)s, %(requested_vnd)s, %(reason)s, %(status)s, %(idempotency_key)s, %(updated_at)s)
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                credit_requests,
            )
        conn.commit()

    print(
        f"Seeded accounts={len(accounts)}, orders={len(orders)}, credit_requests={len(credit_requests)}"
    )


if __name__ == "__main__":
    main()

