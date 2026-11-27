"""Script rekonsiliasi lintas-database (PostgreSQL <-> MongoDB) dan pencatatan audit."""

from datetime import datetime, timezone
from uuid import uuid4

import psycopg
from pymongo import MongoClient

from src.config import MONGO_DB, MONGO_URI, PG_CONFIG
from src.logger import get_logger

logger = get_logger("reconcile_audit", "reconcile_audit.log")


def run_reconciliation() -> dict[str, int]:
    """Memeriksa konsistensi dan orphan record antara PostgreSQL dan MongoDB."""
    run_id = str(uuid4())
    with psycopg.connect(**PG_CONFIG) as pg_conn:
        with pg_conn.cursor() as cur:
            cur.execute("SELECT DISTINCT product_id FROM order_items")
            pg_product_ids = {r[0] for r in cur.fetchall()}

            cur.execute("SELECT order_id FROM orders")
            pg_order_ids = {r[0] for r in cur.fetchall()}

        mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        try:
            mongo_db = mongo_client[MONGO_DB]
            mongo_product_ids = {
                doc["_id"] for doc in mongo_db["products"].find({}, {"_id": 1})
            }
            mongo_review_order_ids = {
                doc["order_id"]
                for doc in mongo_db["reviews"].find({}, {"order_id": 1})
                if doc.get("order_id")
            }
        finally:
            mongo_client.close()

        orphan_products = pg_product_ids - mongo_product_ids
        orphan_review_orders = mongo_review_order_ids - pg_order_ids

        total_checked = len(pg_product_ids) + len(mongo_review_order_ids)
        total_orphans = len(orphan_products) + len(orphan_review_orders)

        with pg_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO etl_audit_log
                    (run_id, stage, source, rows_in, rows_ok, rows_rejected, reason, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    run_id,
                    "reconcile_cross_db",
                    "postgres<->mongodb",
                    total_checked,
                    total_checked - total_orphans,
                    total_orphans,
                    f"orphan_products={len(orphan_products)}, orphan_review_orders={len(orphan_review_orders)}",
                    datetime.now(timezone.utc).replace(tzinfo=None),
                ),
            )
        pg_conn.commit()

    result = {
        "pg_products": len(pg_product_ids),
        "mongo_products": len(mongo_product_ids),
        "orphan_products": len(orphan_products),
        "mongo_review_orders": len(mongo_review_order_ids),
        "orphan_review_orders": len(orphan_review_orders),
    }
    logger.info("Hasil rekonsiliasi lintas-DB: %s", result)
    return result


if __name__ == "__main__":
    print(run_reconciliation())
