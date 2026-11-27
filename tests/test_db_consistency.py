"""Pengujian konsistensi data PostgreSQL dan MongoDB."""

import psycopg
from pymongo import MongoClient

from src.config import MONGO_DB, MONGO_URI, PG_CONFIG
from src.reconcile_audit import run_reconciliation


def test_postgres_and_mongo_populated():
    with psycopg.connect(**PG_CONFIG) as conn:
        with conn.cursor() as cur:
            for table in ("customers", "sellers", "orders", "order_items", "order_payments", "shipments"):
                cur.execute(f"SELECT COUNT(*) FROM {table}")
                assert cur.fetchone()[0] > 0, f"Tabel {table} kosong"

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        db = client[MONGO_DB]
        assert db["products"].count_documents({}) > 0
        assert db["reviews"].count_documents({}) > 0
    finally:
        client.close()


def test_cross_db_reconciliation():
    res = run_reconciliation()
    assert res["orphan_products"] == 0
    assert res["orphan_review_orders"] == 0
