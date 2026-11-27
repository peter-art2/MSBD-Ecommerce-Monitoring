"""Kafka Replay Producer untuk memutar ulang dataset historis Olist secara kronologis."""

import argparse
import json
import time
from datetime import datetime, timezone
from typing import Any

import pandas as pd
from confluent_kafka import Producer

from src.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_ORDERS,
    KAFKA_TOPIC_REVIEWS,
    RAW_DATA_DIR,
)
from src.logger import get_logger
from src.status_tracker import write_component_status

logger = get_logger("kafka_producer", "kafka_producer.log")


def _clean_str(val: Any) -> str | None:
    if pd.isna(val):
        return None
    text = str(val).strip()
    return text if text else None


def _iso_or_none(val: Any) -> str | None:
    if pd.isna(val):
        return None
    ts = pd.to_datetime(val, errors="coerce")
    if pd.isna(ts):
        return None
    return ts.to_pydatetime().isoformat()


def build_replay_events(
    start_date: str | None = "2018-01-01",
    limit: int = 0,
) -> list[dict[str, Any]]:
    """Membaca CSV Olist dan menyusun timeline event kronologis (orders + reviews)."""
    logger.info("Membaca dataset CSV dari %s...", RAW_DATA_DIR)
    orders_df = pd.read_csv(RAW_DATA_DIR / "olist_orders_dataset.csv").drop_duplicates(
        subset=["order_id"], keep="first"
    )
    reviews_df = pd.read_csv(RAW_DATA_DIR / "olist_order_reviews_dataset.csv").drop_duplicates(
        subset=["review_id", "order_id"], keep="first"
    )

    orders_df["_ts"] = pd.to_datetime(orders_df["order_purchase_timestamp"], errors="coerce")
    orders_df = orders_df.dropna(subset=["_ts"])

    reviews_df["_ts"] = pd.to_datetime(reviews_df["review_creation_date"], errors="coerce")
    reviews_df = reviews_df.dropna(subset=["_ts"])

    if start_date:
        start_ts = pd.to_datetime(start_date)
        orders_df = orders_df[orders_df["_ts"] >= start_ts]
        reviews_df = reviews_df[reviews_df["_ts"] >= start_ts]

    # Gabungkan timeline ringan (index + tipe) lalu urutkan dan potong sesuai limit sebelum join
    timeline: list[tuple[datetime, str, int]] = []
    for idx, ts in zip(orders_df.index, orders_df["_ts"]):
        timeline.append((ts.to_pydatetime(), "order", idx))
    for idx, ts in zip(reviews_df.index, reviews_df["_ts"]):
        timeline.append((ts.to_pydatetime(), "review", idx))

    timeline.sort(key=lambda x: x[0])
    if limit > 0:
        timeline = timeline[:limit]

    selected_order_ids = {
        str(orders_df.at[idx, "order_id"]) for _, kind, idx in timeline if kind == "order"
    } | {
        str(reviews_df.at[idx, "order_id"]) for _, kind, idx in timeline if kind == "review"
    }

    items_df = pd.read_csv(RAW_DATA_DIR / "olist_order_items_dataset.csv")
    items_df = items_df[items_df["order_id"].astype(str).isin(selected_order_ids)]

    payments_df = pd.read_csv(RAW_DATA_DIR / "olist_order_payments_dataset.csv")
    payments_df = payments_df[payments_df["order_id"].astype(str).isin(selected_order_ids)]

    items_by_order: dict[str, list[dict[str, Any]]] = {}
    for r in items_df.to_dict("records"):
        oid = str(r["order_id"])
        items_by_order.setdefault(oid, []).append(
            {
                "order_item_id": int(r["order_item_id"]),
                "product_id": str(r["product_id"]),
                "seller_id": str(r["seller_id"]),
                "shipping_limit_ts": _iso_or_none(r["shipping_limit_date"]),
                "price": float(r["price"]),
                "freight_value": float(r["freight_value"]),
            }
        )

    payments_by_order: dict[str, list[dict[str, Any]]] = {}
    for r in payments_df.to_dict("records"):
        oid = str(r["order_id"])
        payments_by_order.setdefault(oid, []).append(
            {
                "payment_sequential": int(r["payment_sequential"]),
                "payment_type": _clean_str(r["payment_type"]),
                "installments": int(r["payment_installments"]),
                "payment_value": float(r["payment_value"]),
            }
        )

    order_products = {
        oid: list(dict.fromkeys(item["product_id"] for item in items))
        for oid, items in items_by_order.items()
    }

    events: list[dict[str, Any]] = []
    for hist_dt, kind, idx in timeline:
        if kind == "order":
            row = orders_df.loc[idx]
            order_id = str(row["order_id"])
            events.append(
                {
                    "_sort_ts": hist_dt,
                    "topic": KAFKA_TOPIC_ORDERS,
                    "key": order_id,
                    "event_id": f"order:{order_id}",
                    "event_type": "order_event",
                    "historical_ts": hist_dt.isoformat(),
                    "payload": {
                        "order_id": order_id,
                        "customer_id": str(row["customer_id"]),
                        "order_status": _clean_str(row["order_status"]),
                        "purchase_ts": hist_dt.isoformat(),
                        "approved_ts": _iso_or_none(row["order_approved_at"]),
                        "carrier_pickup_ts": _iso_or_none(row["order_delivered_carrier_date"]),
                        "delivered_customer_ts": _iso_or_none(row["order_delivered_customer_date"]),
                        "estimated_delivery_ts": _iso_or_none(row["order_estimated_delivery_date"]),
                        "items": items_by_order.get(order_id, []),
                        "payments": payments_by_order.get(order_id, []),
                    },
                }
            )
        else:
            row = reviews_df.loc[idx]
            review_id = str(row["review_id"])
            order_id = str(row["order_id"])
            score_val = row["review_score"]
            events.append(
                {
                    "_sort_ts": hist_dt,
                    "topic": KAFKA_TOPIC_REVIEWS,
                    "key": f"{review_id}:{order_id}",
                    "event_id": f"review:{review_id}:{order_id}",
                    "event_type": "review_event",
                    "historical_ts": hist_dt.isoformat(),
                    "payload": {
                        "review_id": review_id,
                        "order_id": order_id,
                        "product_ids": order_products.get(order_id, []),
                        "score": int(score_val) if not pd.isna(score_val) else None,
                        "title": _clean_str(row["review_comment_title"]),
                        "message": _clean_str(row["review_comment_message"]),
                        "created_at": hist_dt.isoformat(),
                    },
                }
            )

    logger.info("Total event siap replay: %d (start_date=%s)", len(events), start_date)
    return events


def run_replay(
    speed: float = 3600.0,
    limit: int = 500,
    start_date: str | None = "2018-01-01",
    max_sleep: float = 0.5,
) -> int:
    """Memutar ulang event historis ke Kafka sesuai faktor kecepatan replay."""
    events = build_replay_events(start_date=start_date, limit=limit)
    if not events:
        logger.warning("Tidak ada event untuk di-replay.")
        return 0

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    delivery_errors = 0

    def _on_delivery(err, _msg):
        nonlocal delivery_errors
        if err is not None:
            delivery_errors += 1
            logger.error("Gagal kirim ke Kafka: %s", err)

    sent_count = 0
    prev_hist_ts: datetime | None = None
    last_hist_ts: str | None = None
    last_replay_ts: str | None = None

    write_component_status(
        "producer",
        {
            "state": "running",
            "sent": 0,
            "target": len(events),
            "failed": 0,
            "speed_factor": speed,
            "last_historical_ts": None,
            "last_replay_ts": None,
        },
    )

    try:
        for ev in events:
            curr_hist_ts: datetime = ev.pop("_sort_ts")
            if prev_hist_ts is not None and speed > 0:
                delta_sec = (curr_hist_ts - prev_hist_ts).total_seconds()
                if delta_sec > 0:
                    delay = min(delta_sec / speed, max_sleep)
                    if delay > 0.001:
                        time.sleep(delay)
            prev_hist_ts = curr_hist_ts

            topic = ev.pop("topic")
            key = ev.pop("key")
            ev["replay_ts"] = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
            ev["speed_factor"] = speed
            last_hist_ts = ev["historical_ts"]
            last_replay_ts = ev["replay_ts"]

            producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=json.dumps(ev).encode("utf-8"),
                callback=_on_delivery,
            )
            producer.poll(0)
            sent_count += 1

            if sent_count % 25 == 0 or sent_count == len(events):
                write_component_status(
                    "producer",
                    {
                        "state": "running",
                        "sent": sent_count,
                        "target": len(events),
                        "failed": delivery_errors,
                        "speed_factor": speed,
                        "last_historical_ts": last_hist_ts,
                        "last_replay_ts": last_replay_ts,
                    },
                )

            if sent_count % 100 == 0:
                logger.info(
                    "Replay progress: %d/%d event terkirim (hist_ts=%s)",
                    sent_count,
                    len(events),
                    ev["historical_ts"],
                )
    finally:
        producer.flush(10)
        write_component_status(
            "producer",
            {
                "state": "completed",
                "sent": sent_count,
                "target": len(events),
                "failed": delivery_errors,
                "speed_factor": speed,
                "last_historical_ts": last_hist_ts,
                "last_replay_ts": last_replay_ts,
            },
        )

    logger.info(
        "Replay selesai: %d event dikirim, %d error pengiriman.",
        sent_count,
        delivery_errors,
    )
    return sent_count


def main():
    parser = argparse.ArgumentParser(
        description="Replay historis dataset Olist ke Apache Kafka secara kronologis."
    )
    parser.add_argument(
        "--speed",
        type=float,
        default=3600.0,
        help="Faktor kecepatan replay (misal 3600 = 1 jam historis per 1 detik; 0 = tanpa jeda).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=500,
        help="Jumlah maksimum event yang di-replay (0 = semua event).",
    )
    parser.add_argument(
        "--start-date",
        type=str,
        default="2018-01-01",
        help="Tanggal awal historis (YYYY-MM-DD), atau 'all' untuk dari awal 2016.",
    )
    parser.add_argument(
        "--max-sleep",
        type=float,
        default=0.5,
        help="Batas maksimal jeda antar event dalam detik agar demo tetap responsif.",
    )
    args = parser.parse_args()
    start = None if args.start_date.lower() == "all" else args.start_date
    run_replay(
        speed=args.speed,
        limit=args.limit,
        start_date=start,
        max_sleep=args.max_sleep,
    )


if __name__ == "__main__":
    main()
