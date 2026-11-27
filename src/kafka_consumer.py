"""Kafka Idempotent Consumer untuk memproses stream Olist ke PostgreSQL & MongoDB."""

import argparse
import json
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import psycopg
from confluent_kafka import Consumer, KafkaError
from pymongo import MongoClient

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    KAFKA_TOPIC_ORDERS,
    KAFKA_TOPIC_REVIEWS,
    MONGO_DB,
    MONGO_URI,
    PG_CONFIG,
)
from src.logger import get_logger
from src.status_tracker import write_component_status
from src.transform_dq import (
    compute_shipment_enrichment,
    parse_iso_ts,
    validate_order_event,
    validate_review_event,
)

logger = get_logger("kafka_consumer", "kafka_consumer.log")


def ensure_idempotency_table(conn: psycopg.Connection) -> None:
    """Memastikan tabel pelacak idempotency event Kafka tersedia di PostgreSQL."""
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS kafka_processed_events (
                event_id VARCHAR(128) PRIMARY KEY,
                topic VARCHAR(64) NOT NULL,
                processed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
    conn.commit()


def record_rejection(
    conn: psycopg.Connection,
    run_id: str,
    source: str,
    record_key: str,
    reason: str,
) -> None:
    """Mencatat record yang gagal validasi DQ ke tabel rejected_records."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO rejected_records (run_id, stage, source, record_key, reason, created_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (run_id, "kafka_consumer", source, record_key, reason, datetime.now(timezone.utc).replace(tzinfo=None)),
        )


def record_audit_log(
    conn: psycopg.Connection,
    run_id: str,
    source: str,
    rows_in: int,
    rows_ok: int,
    rows_rejected: int,
    reason: str,
) -> None:
    """Mencatat ringkasan eksekusi consumer ke etl_audit_log."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl_audit_log
                (run_id, stage, source, rows_in, rows_ok, rows_rejected, reason, created_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                run_id,
                "kafka_consumer",
                source,
                rows_in,
                rows_ok,
                rows_rejected,
                reason,
                datetime.now(timezone.utc).replace(tzinfo=None),
            ),
        )
    conn.commit()


def process_order_event(
    conn: psycopg.Connection,
    event: dict[str, Any],
    valid_customers: set[str],
    valid_sellers: set[str],
    run_id: str,
) -> tuple[bool, bool]:
    """Memproses satu event order secara idempotent. Mengembalikan (is_ok, is_duplicate)."""
    payload = event.get("payload", {})
    event_id = event.get("event_id") or f"order:{payload.get('order_id', 'unknown')}"
    order_id = str(payload.get("order_id", ""))

    ok, err = validate_order_event(payload, valid_customers, valid_sellers)
    if not ok:
        record_rejection(conn, run_id, KAFKA_TOPIC_ORDERS, order_id, err or "validasi gagal")
        conn.commit()
        return False, False

    purchase_ts = parse_iso_ts(payload.get("purchase_ts"))
    approved_ts = parse_iso_ts(payload.get("approved_ts"))
    carrier_ts = parse_iso_ts(payload.get("carrier_pickup_ts"))
    delivered_ts = parse_iso_ts(payload.get("delivered_customer_ts"))
    estimated_ts = parse_iso_ts(payload.get("estimated_delivery_ts"))
    replay_ts = parse_iso_ts(event.get("replay_ts")) or datetime.now(timezone.utc).replace(tzinfo=None)

    shipping_status, delay_days, ship_err = compute_shipment_enrichment(
        purchase_ts, carrier_ts, delivered_ts, estimated_ts
    )
    if ship_err is not None:
        record_rejection(conn, run_id, KAFKA_TOPIC_ORDERS, order_id, ship_err)
        conn.commit()
        return False, False

    items = payload.get("items", [])
    payments = payload.get("payments", [])

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO orders (order_id, customer_id, order_status, purchase_ts, approved_ts, ingested_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (order_id) DO UPDATE SET
                order_status = EXCLUDED.order_status,
                approved_ts = EXCLUDED.approved_ts,
                ingested_at = EXCLUDED.ingested_at
            """,
            (
                order_id,
                payload["customer_id"],
                payload.get("order_status"),
                purchase_ts,
                approved_ts,
                replay_ts,
            ),
        )

        for item in items:
            cur.execute(
                """
                INSERT INTO order_items
                    (order_id, order_item_id, product_id, seller_id, shipping_limit_ts, price, freight_value)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (order_id, order_item_id) DO UPDATE SET
                    price = EXCLUDED.price,
                    freight_value = EXCLUDED.freight_value
                """,
                (
                    order_id,
                    int(item["order_item_id"]),
                    item["product_id"],
                    item["seller_id"],
                    parse_iso_ts(item.get("shipping_limit_ts")),
                    float(item["price"]),
                    float(item["freight_value"]),
                ),
            )

        for pay in payments:
            cur.execute(
                """
                INSERT INTO order_payments
                    (order_id, payment_sequential, payment_type, installments, payment_value)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (order_id, payment_sequential) DO UPDATE SET
                    payment_type = EXCLUDED.payment_type,
                    installments = EXCLUDED.installments,
                    payment_value = EXCLUDED.payment_value
                """,
                (
                    order_id,
                    int(pay["payment_sequential"]),
                    pay.get("payment_type"),
                    int(pay.get("installments", 1)),
                    float(pay["payment_value"]),
                ),
            )

        cur.execute(
            """
            INSERT INTO shipments
                (order_id, carrier_pickup_ts, delivered_customer_ts, estimated_delivery_ts, shipping_status, delay_days)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (order_id) DO UPDATE SET
                carrier_pickup_ts = EXCLUDED.carrier_pickup_ts,
                delivered_customer_ts = EXCLUDED.delivered_customer_ts,
                estimated_delivery_ts = EXCLUDED.estimated_delivery_ts,
                shipping_status = EXCLUDED.shipping_status,
                delay_days = EXCLUDED.delay_days
            """,
            (order_id, carrier_ts, delivered_ts, estimated_ts, shipping_status, delay_days),
        )

        # Idempotency guard untuk agregasi sales_per_minute agar tidak double-count
        cur.execute(
            """
            INSERT INTO kafka_processed_events (event_id, topic, processed_at)
            VALUES (%s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (event_id, KAFKA_TOPIC_ORDERS, replay_ts),
        )
        is_new_event = cur.fetchone() is not None

        if is_new_event:
            minute_bucket = replay_ts.replace(second=0, microsecond=0)
            items_sold = len(items)
            revenue = sum(float(i["price"]) + float(i.get("freight_value", 0.0)) for i in items)
            cur.execute(
                """
                INSERT INTO sales_per_minute (minute_bucket, order_count, items_sold, revenue)
                VALUES (%s, 1, %s, %s)
                ON CONFLICT (minute_bucket) DO UPDATE SET
                    order_count = sales_per_minute.order_count + EXCLUDED.order_count,
                    items_sold = sales_per_minute.items_sold + EXCLUDED.items_sold,
                    revenue = sales_per_minute.revenue + EXCLUDED.revenue
                """,
                (minute_bucket, items_sold, revenue),
            )

    conn.commit()
    return True, (not is_new_event)


def process_review_event(
    pg_conn: psycopg.Connection,
    mongo_db: Any,
    event: dict[str, Any],
    run_id: str,
) -> tuple[bool, bool]:
    """Memproses satu event review secara idempotent ke MongoDB. Mengembalikan (is_ok, is_duplicate)."""
    payload = event.get("payload", {})
    review_id = str(payload.get("review_id", ""))
    order_id = str(payload.get("order_id", ""))
    doc_id = f"{review_id}:{order_id}"

    ok, err = validate_review_event(payload)
    if not ok:
        record_rejection(pg_conn, run_id, KAFKA_TOPIC_REVIEWS, doc_id, err or "validasi review gagal")
        pg_conn.commit()
        return False, False

    score = int(payload["score"])
    product_ids = payload.get("product_ids", [])
    created_at = parse_iso_ts(payload.get("created_at"))
    replay_ts = parse_iso_ts(event.get("replay_ts")) or datetime.now(timezone.utc).replace(tzinfo=None)

    result = mongo_db["reviews"].update_one(
        {"_id": doc_id},
        {
            "$set": {
                "order_id": order_id,
                "product_ids": product_ids,
                "score": score,
                "title": payload.get("title"),
                "message": payload.get("message"),
                "created_at": created_at,
                "ingested_at": replay_ts,
            }
        },
        upsert=True,
    )

    # $inc rating stats HANYA jika review baru pertama kali masuk
    is_duplicate = result.upserted_id is None
    if not is_duplicate and product_ids:
        mongo_db["products"].update_many(
            {"_id": {"$in": product_ids}},
            {"$inc": {"stats.review_count": 1, "stats.rating_sum": score}},
        )

    return True, is_duplicate


def run_consumer(max_messages: int = 0, idle_timeout: float = 0.0) -> dict[str, int]:
    """Menjalankan Kafka consumer loop hingga max_messages atau idle_timeout tercapai."""
    run_id = str(uuid4())
    pg_conn = psycopg.connect(**PG_CONFIG)
    ensure_idempotency_table(pg_conn)

    with pg_conn.cursor() as cur:
        cur.execute("SELECT customer_id FROM customers")
        valid_customers = {r[0] for r in cur.fetchall()}
        cur.execute("SELECT seller_id FROM sellers")
        valid_sellers = {r[0] for r in cur.fetchall()}

    mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    mongo_db = mongo_client[MONGO_DB]

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": KAFKA_CONSUMER_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([KAFKA_TOPIC_ORDERS, KAFKA_TOPIC_REVIEWS])

    stats = {"processed": 0, "ok": 0, "rejected": 0, "duplicates": 0, "errors": 0}
    idle_seconds = 0.0
    last_replay_ts: str | None = None

    write_component_status("consumer", {"state": "running", **stats, "last_replay_ts": None})

    logger.info(
        "Kafka consumer dimulai (group=%s, topics=[%s, %s])",
        KAFKA_CONSUMER_GROUP,
        KAFKA_TOPIC_ORDERS,
        KAFKA_TOPIC_REVIEWS,
    )

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                idle_seconds += 1.0
                if int(idle_seconds) % 5 == 0:
                    write_component_status(
                        "consumer", {"state": "running", **stats, "last_replay_ts": last_replay_ts}
                    )
                if idle_timeout > 0 and idle_seconds >= idle_timeout:
                    logger.info("Idle timeout %.1fs tercapai, consumer berhenti.", idle_timeout)
                    break
                continue

            idle_seconds = 0.0
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka error: %s", msg.error())
                stats["errors"] += 1
                continue

            stats["processed"] += 1
            topic = msg.topic()
            try:
                event = json.loads(msg.value().decode("utf-8"))
                last_replay_ts = event.get("replay_ts") or last_replay_ts
                if topic == KAFKA_TOPIC_ORDERS:
                    is_ok, is_dup = process_order_event(
                        pg_conn, event, valid_customers, valid_sellers, run_id
                    )
                elif topic == KAFKA_TOPIC_REVIEWS:
                    is_ok, is_dup = process_review_event(pg_conn, mongo_db, event, run_id)
                else:
                    logger.warning("Topic tidak dikenal: %s", topic)
                    is_ok, is_dup = False, False

                if is_ok:
                    stats["ok"] += 1
                    if is_dup:
                        stats["duplicates"] += 1
                else:
                    stats["rejected"] += 1

                consumer.commit(message=msg, asynchronous=False)
            except Exception as exc:
                pg_conn.rollback()
                stats["errors"] += 1
                logger.exception("Error memproses pesan dari topic %s: %s", topic, exc)

            if stats["processed"] % 25 == 0:
                write_component_status(
                    "consumer", {"state": "running", **stats, "last_replay_ts": last_replay_ts}
                )

            if stats["processed"] % 100 == 0:
                logger.info(
                    "Consumer progress: processed=%d, ok=%d, rejected=%d, duplicates=%d, errors=%d",
                    stats["processed"],
                    stats["ok"],
                    stats["rejected"],
                    stats["duplicates"],
                    stats["errors"],
                )

            if max_messages > 0 and stats["processed"] >= max_messages:
                logger.info("Batas max_messages=%d tercapai.", max_messages)
                break
    except KeyboardInterrupt:
        logger.info("Consumer dihentikan oleh pengguna.")
    finally:
        if stats["processed"] > 0:
            record_audit_log(
                pg_conn,
                run_id=run_id,
                source=f"{KAFKA_TOPIC_ORDERS},{KAFKA_TOPIC_REVIEWS}",
                rows_in=stats["processed"],
                rows_ok=stats["ok"],
                rows_rejected=stats["rejected"],
                reason=f"Kafka consumer run selesai (duplicates={stats['duplicates']}, errors={stats['errors']})",
            )
        write_component_status("consumer", {"state": "stopped", **stats, "last_replay_ts": last_replay_ts})
        consumer.close()
        pg_conn.close()
        mongo_client.close()

    logger.info("Consumer selesai: %s", stats)
    return stats


def main():
    parser = argparse.ArgumentParser(
        description="Kafka Idempotent Consumer untuk Olist E-Commerce Monitoring."
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=0,
        help="Jumlah maksimum pesan yang diproses sebelum berhenti (0 = terus berjalan).",
    )
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=0.0,
        help="Berhenti otomatis setelah N detik tanpa pesan baru (0 = tidak berhenti).",
    )
    args = parser.parse_args()
    run_consumer(max_messages=args.max_messages, idle_timeout=args.idle_timeout)


if __name__ == "__main__":
    main()
