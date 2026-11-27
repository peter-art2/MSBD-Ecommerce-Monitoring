"""Benchmark evaluasi target proposal: E2E Latency, ETL Throughput, Dashboard Query, & Consistency."""

import time
import psycopg
from pymongo import MongoClient

from src.config import MONGO_DB, MONGO_URI, PG_CONFIG
from src.kafka_consumer import run_consumer
from src.kafka_producer import run_replay
from src.reconcile_audit import run_reconciliation


def benchmark_dashboard_queries() -> dict[str, float]:
    """Mengukur waktu eksekusi setiap query dashboard (target <= 1.0 detik)."""
    timings: dict[str, float] = {}

    with psycopg.connect(**PG_CONFIG) as conn:
        queries = {
            "pg_kpi": """
                SELECT
                    (SELECT COUNT(*) FROM orders),
                    (SELECT COALESCE(SUM(price + freight_value), 0) FROM order_items),
                    (SELECT COUNT(*) FROM shipments WHERE shipping_status = 'delivered_late'),
                    (SELECT COUNT(*) FROM shipments WHERE shipping_status LIKE 'delivered_%')
            """,
            "pg_sales_per_minute": "SELECT minute_bucket, order_count, items_sold, revenue FROM sales_per_minute ORDER BY minute_bucket",
            "pg_top_products": "SELECT product_id, COUNT(*), SUM(price + freight_value) FROM order_items GROUP BY product_id",
            "pg_shipping_status": "SELECT shipping_status, COUNT(*) FROM shipments GROUP BY shipping_status",
            "pg_order_status": "SELECT order_status, COUNT(*) FROM orders GROUP BY order_status",
        }
        for name, sql in queries.items():
            t0 = time.perf_counter()
            with conn.cursor() as cur:
                cur.execute(sql)
                cur.fetchall()
            timings[name] = (time.perf_counter() - t0) * 1000.0

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        db = client[MONGO_DB]
        t0 = time.perf_counter()
        list(db["reviews"].aggregate([{"$group": {"_id": "$score", "total": {"$sum": 1}}}]))
        timings["mongo_rating_dist"] = (time.perf_counter() - t0) * 1000.0

        t0 = time.perf_counter()
        list(
            db["products"].aggregate(
                [
                    {"$match": {"stats.review_count": {"$gt": 0}}},
                    {
                        "$group": {
                            "_id": "$category.en",
                            "total_reviews": {"$sum": "$stats.review_count"},
                            "total_rating": {"$sum": "$stats.rating_sum"},
                        }
                    },
                    {"$match": {"total_reviews": {"$gte": 20}}},
                    {"$limit": 10},
                ]
            )
        )
        timings["mongo_cat_rating"] = (time.perf_counter() - t0) * 1000.0
    finally:
        client.close()

    return timings


def main():
    print("=== 1. BENCHMARK E2E STREAMING (50 EVENTS) ===")
    t_start = time.perf_counter()
    sent = run_replay(speed=0, limit=50, start_date="2018-02-01")
    t_produce = time.perf_counter() - t_start

    t_cons_start = time.perf_counter()
    stats = run_consumer(max_messages=sent, idle_timeout=10.0)
    t_consume = time.perf_counter() - t_cons_start

    throughput = stats["processed"] / t_consume if t_consume > 0 else 0.0
    print(f"Produce {sent} events: {t_produce:.2f}s")
    print(f"Consume {stats['processed']} events: {t_consume:.2f}s ({throughput:.1f} events/detik)")

    print("\n=== 2. BENCHMARK DASHBOARD QUERIES (TARGET <= 1000 ms) ===")
    timings = benchmark_dashboard_queries()
    for qname, ms in timings.items():
        status = "PASS" if ms <= 1000.0 else "SLOW"
        print(f"  {qname:<22}: {ms:7.2f} ms [{status}]")

    print("\n=== 3. REKONSILIASI LINTAS-DB (TARGET 0 ORPHAN) ===")
    rec = run_reconciliation()
    print(f"  orphan_products={rec['orphan_products']}, orphan_review_orders={rec['orphan_review_orders']}")


if __name__ == "__main__":
    main()
