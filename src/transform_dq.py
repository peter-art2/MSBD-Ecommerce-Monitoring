"""Modul transformasi, validasi kualitas data (DQ), dan pengayaan event Olist."""

from datetime import datetime
from typing import Any


def parse_iso_ts(value: Any) -> datetime | None:
    """Parse string timestamp ISO atau None menjadi naive UTC/local datetime."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo else value
    text = str(value).strip()
    if not text or text.lower() in ("nat", "nan", "none"):
        return None
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return dt.replace(tzinfo=None) if dt.tzinfo else dt


def compute_shipment_enrichment(
    purchase_ts: datetime | None,
    carrier_ts: datetime | None,
    delivered_ts: datetime | None,
    estimated_ts: datetime | None,
) -> tuple[str, int | None, str | None]:
    """
    Validasi kronologi pengiriman serta hitung shipping_status & delay_days.
    Mengembalikan (shipping_status, delay_days, error_reason).
    """
    if purchase_ts is None:
        return "pending", None, "purchase_ts tidak tersedia"

    if carrier_ts is not None and carrier_ts < purchase_ts:
        return "invalid", None, "Tanggal carrier lebih awal dari pembelian"
    if delivered_ts is not None and delivered_ts < purchase_ts:
        return "invalid", None, "Tanggal diterima lebih awal dari pembelian"
    if estimated_ts is not None and estimated_ts < purchase_ts:
        return "invalid", None, "Estimasi pengiriman lebih awal dari pembelian"
    if carrier_ts is not None and delivered_ts is not None and delivered_ts < carrier_ts:
        return "invalid", None, "Tanggal diterima lebih awal dari tanggal carrier"

    delay_days = None
    if delivered_ts is not None:
        if estimated_ts is None:
            shipping_status = "delivered_unknown_estimate"
        else:
            delay_days = (delivered_ts - estimated_ts).days
            shipping_status = "delivered_late" if delay_days > 0 else "delivered_on_time"
    elif carrier_ts is not None:
        shipping_status = "shipped"
    else:
        shipping_status = "pending"

    return shipping_status, delay_days, None


def validate_order_event(
    payload: dict[str, Any],
    valid_customers: set[str] | None = None,
    valid_sellers: set[str] | None = None,
) -> tuple[bool, str | None]:
    """Validasi event order sebelum dimuat ke PostgreSQL."""
    order_id = payload.get("order_id")
    customer_id = payload.get("customer_id")
    if not order_id or not customer_id:
        return False, "order_id atau customer_id kosong"

    if valid_customers is not None and customer_id not in valid_customers:
        return False, f"customer_id tidak ditemukan di master: {customer_id}"

    purchase_ts = parse_iso_ts(payload.get("purchase_ts"))
    if purchase_ts is None:
        return False, "purchase_ts tidak valid atau kosong"

    for item in payload.get("items", []):
        price = item.get("price")
        freight = item.get("freight_value", 0)
        seller_id = item.get("seller_id")
        if price is None or float(price) <= 0:
            return False, f"price <= 0 pada item {item.get('order_item_id')}"
        if freight is None or float(freight) < 0:
            return False, f"freight_value < 0 pada item {item.get('order_item_id')}"
        if valid_sellers is not None and seller_id not in valid_sellers:
            return False, f"seller_id tidak ditemukan di master: {seller_id}"

    for pay in payload.get("payments", []):
        pval = pay.get("payment_value")
        if pval is None or float(pval) < 0:
            return False, f"payment_value < 0 pada payment_sequential {pay.get('payment_sequential')}"

    return True, None


def validate_review_event(payload: dict[str, Any]) -> tuple[bool, str | None]:
    """Validasi event review sebelum dimuat ke MongoDB."""
    review_id = payload.get("review_id")
    order_id = payload.get("order_id")
    score = payload.get("score")

    if not review_id or not order_id:
        return False, "review_id atau order_id kosong"

    try:
        score_int = int(score)
    except (TypeError, ValueError):
        return False, f"review_score bukan integer: {score}"

    if score_int not in (1, 2, 3, 4, 5):
        return False, f"review_score di luar rentang 1..5: {score_int}"

    return True, None
