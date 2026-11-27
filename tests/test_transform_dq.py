"""Unit test untuk modul transformasi dan validasi kualitas data (DQ)."""

from datetime import datetime
from src.transform_dq import (
    compute_shipment_enrichment,
    parse_iso_ts,
    validate_order_event,
    validate_review_event,
)


def test_parse_iso_ts():
    assert parse_iso_ts(None) is None
    assert parse_iso_ts("") is None
    assert parse_iso_ts("2018-05-01T10:30:00") == datetime(2018, 5, 1, 10, 30, 0)


def test_shipment_enrichment_on_time_and_late():
    purchase = datetime(2018, 1, 1, 10, 0)
    carrier = datetime(2018, 1, 2, 10, 0)
    est = datetime(2018, 1, 10, 0, 0)

    status, delay, err = compute_shipment_enrichment(
        purchase, carrier, datetime(2018, 1, 8, 0, 0), est
    )
    assert err is None
    assert status == "delivered_on_time"
    assert delay == -2

    status2, delay2, err2 = compute_shipment_enrichment(
        purchase, carrier, datetime(2018, 1, 13, 0, 0), est
    )
    assert err2 is None
    assert status2 == "delivered_late"
    assert delay2 == 3


def test_shipment_enrichment_rejects_chronology_anomaly():
    purchase = datetime(2018, 1, 5, 10, 0)
    carrier = datetime(2018, 1, 2, 10, 0)
    status, delay, err = compute_shipment_enrichment(purchase, carrier, None, None)
    assert status == "invalid"
    assert delay is None
    assert err is not None


def test_validate_order_event():
    valid_cust = {"c1"}
    valid_sell = {"s1"}
    good_payload = {
        "order_id": "o1",
        "customer_id": "c1",
        "purchase_ts": "2018-05-01T12:00:00",
        "items": [{"order_item_id": 1, "seller_id": "s1", "price": 100.0, "freight_value": 15.0}],
        "payments": [{"payment_sequential": 1, "payment_value": 115.0}],
    }
    ok, err = validate_order_event(good_payload, valid_cust, valid_sell)
    assert ok is True
    assert err is None

    bad_price = {
        **good_payload,
        "items": [{"order_item_id": 1, "seller_id": "s1", "price": 0, "freight_value": 15.0}],
    }
    ok2, err2 = validate_order_event(bad_price, valid_cust, valid_sell)
    assert ok2 is False
    assert "price <= 0" in (err2 or "")


def test_validate_review_event():
    assert validate_review_event({"review_id": "r1", "order_id": "o1", "score": 5}) == (True, None)
    ok, err = validate_review_event({"review_id": "r1", "order_id": "o1", "score": 6})
    assert ok is False
    assert "1..5" in (err or "")
