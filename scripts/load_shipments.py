
from pathlib import Path
from uuid import uuid4
from datetime import datetime

import pandas as pd
import psycopg


# ==================================================
# 1. KONFIGURASI
# ==================================================

BASE_DIR = Path(__file__).resolve().parents[1]

CSV_FILE = (
    BASE_DIR
    / "data"
    / "raw"
    / "olist_orders_dataset.csv"
)

DB_CONFIG = {
    "host": "127.0.0.1",
    "port": 5432,
    "dbname": "olist_ecommerce",
    "user": "msbd_user",
    "password": "msbd_local_2026",
}

RUN_ID = str(uuid4())


# ==================================================
# 2. FUNGSI BANTU
# ==================================================

def parse_timestamp(value):
    """Mengubah nilai CSV menjadi timestamp atau None."""

    if pd.isna(value) or str(value).strip() == "":
        return None

    result = pd.to_datetime(value, errors="coerce")

    if pd.isna(result):
        raise ValueError("Format timestamp tidak valid")

    return result.to_pydatetime()


# ==================================================
# 3. PROSES ETL
# ==================================================

def main():

    print("====================================")
    print("ETL SHIPMENTS")
    print("====================================")

    if not CSV_FILE.exists():
        raise FileNotFoundError(
            f"CSV tidak ditemukan: {CSV_FILE}"
        )

    df = pd.read_csv(CSV_FILE)

    rows_in = len(df)

    print(f"Total data CSV: {rows_in}")

    required_columns = [
        "order_id",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    for column in required_columns:

        if column not in df.columns:
            raise ValueError(
                f"Kolom CSV tidak ditemukan: {column}"
            )

    # ==================================================
    # 4. AMBIL PURCHASE TIMESTAMP DARI POSTGRESQL
    # ==================================================

    print("Menghubungkan ke PostgreSQL...")

    with psycopg.connect(**DB_CONFIG) as conn:

        with conn.cursor() as cur:

            cur.execute("""
                SELECT order_id, purchase_ts
                FROM orders
            """)

            purchase_dates = dict(cur.fetchall())

    print(
        f"Order tersedia: {len(purchase_dates)}"
    )

    # ==================================================
    # 5. HAPUS DUPLIKASI
    # ==================================================

    duplicate_mask = df.duplicated(
        subset=["order_id"],
        keep="first"
    )

    duplicate_rows = df[duplicate_mask].copy()

    duplicate_count = len(duplicate_rows)

    df = df.loc[~duplicate_mask].copy()

    print(f"Data duplikat: {duplicate_count}")

    # ==================================================
    # 6. VALIDASI DAN TRANSFORMASI
    # ==================================================

    valid_records = []
    rejected_records = []

    rejection_reasons = {}

    def add_rejection(record_key, reason):

        rejected_records.append({
            "record_key": str(record_key),
            "reason": reason,
        })

        rejection_reasons[reason] = (
            rejection_reasons.get(reason, 0) + 1
        )

    for _, row in df.iterrows():

        order_id = row["order_id"]

        carrier_ts = None
        delivered_ts = None
        estimated_ts = None

        try:

            if pd.isna(order_id) or str(order_id).strip() == "":
                raise ValueError("order_id kosong")

            order_id = str(order_id).strip()

            if order_id not in purchase_dates:
                raise ValueError(
                    "order_id tidak ditemukan di tabel orders"
                )

            purchase_ts = purchase_dates[order_id]

            if purchase_ts is None:
                raise ValueError(
                    "purchase_ts tidak tersedia"
                )

            carrier_ts = parse_timestamp(
                row["order_delivered_carrier_date"]
            )

            delivered_ts = parse_timestamp(
                row["order_delivered_customer_date"]
            )

            estimated_ts = parse_timestamp(
                row["order_estimated_delivery_date"]
            )

            # ------------------------------------------
            # VALIDASI KRONOLOGI TANGGAL
            # ------------------------------------------

            if (
                carrier_ts is not None
                and carrier_ts < purchase_ts
            ):
                raise ValueError(
                    "Tanggal carrier lebih awal dari pembelian"
                )

            if (
                delivered_ts is not None
                and delivered_ts < purchase_ts
            ):
                raise ValueError(
                    "Tanggal diterima lebih awal dari pembelian"
                )

            if (
                estimated_ts is not None
                and estimated_ts < purchase_ts
            ):
                raise ValueError(
                    "Estimasi pengiriman lebih awal dari pembelian"
                )

            if (
                carrier_ts is not None
                and delivered_ts is not None
                and delivered_ts < carrier_ts
            ):
                raise ValueError(
                    "Tanggal diterima lebih awal dari tanggal carrier"
                )

        except ValueError as error:

            reason = str(error)

            add_rejection(
                order_id,
                reason
            )

            continue

        # ==================================================
        # 7. BENTUK SHIPPING STATUS DAN DELAY DAYS
        # ==================================================

        delay_days = None

        if delivered_ts is not None:

            if estimated_ts is None:

                shipping_status = "delivered_unknown_estimate"

            else:

                delay_days = (
                    delivered_ts - estimated_ts
                ).days

                if delay_days > 0:
                    shipping_status = "delivered_late"
                else:
                    shipping_status = "delivered_on_time"

        elif carrier_ts is not None:

            shipping_status = "shipped"

        else:

            shipping_status = "pending"

        valid_records.append((
            order_id,
            carrier_ts,
            delivered_ts,
            estimated_ts,
            shipping_status,
            delay_days,
        ))

    # ==================================================
    # 8. CATAT DUPLIKASI
    # ==================================================

    for _, row in duplicate_rows.iterrows():

        duplicate_reason = (
            "Duplikasi order_id dalam CSV"
        )

        add_rejection(
            row["order_id"],
            duplicate_reason
        )

    total_valid = len(valid_records)
    total_rejected = len(rejected_records)

    print(f"Data valid: {total_valid}")
    print(f"Data ditolak: {total_rejected}")

    # ==================================================
    # 9. SIAPKAN RINGKASAN AUDIT
    # ==================================================

    source_file = "olist_orders_dataset.csv"

    if rejection_reasons:

        reason_summary = "; ".join(
            f"{reason}: {count}"
            for reason, count in rejection_reasons.items()
        )

    else:

        reason_summary = "Import shipments selesai"

    # ==================================================
    # 10. LOAD, REJECTED RECORDS, DAN AUDIT LOG
    # ==================================================

    print("Memuat data ke PostgreSQL...")

    with psycopg.connect(**DB_CONFIG) as conn:

        with conn.cursor() as cur:

            # ------------------------------------------
            # INSERT / UPSERT SHIPMENTS
            # ------------------------------------------

            if valid_records:

                cur.executemany(
                    """
                    INSERT INTO shipments (
                        order_id,
                        carrier_pickup_ts,
                        delivered_customer_ts,
                        estimated_delivery_ts,
                        shipping_status,
                        delay_days
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)

                    ON CONFLICT (order_id)
                    DO UPDATE SET
                        carrier_pickup_ts =
                            EXCLUDED.carrier_pickup_ts,
                        delivered_customer_ts =
                            EXCLUDED.delivered_customer_ts,
                        estimated_delivery_ts =
                            EXCLUDED.estimated_delivery_ts,
                        shipping_status =
                            EXCLUDED.shipping_status,
                        delay_days =
                            EXCLUDED.delay_days
                    """,
                    valid_records,
                )

            # ------------------------------------------
            # INSERT REJECTED RECORDS
            # ------------------------------------------

            if rejected_records:

                cur.executemany(
                    """
                    INSERT INTO rejected_records (
                        run_id,
                        stage,
                        source,
                        record_key,
                        reason,
                        created_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            RUN_ID,
                            "shipments",
                            source_file,
                            item["record_key"],
                            item["reason"],
                            datetime.now(),
                        )
                        for item in rejected_records
                    ],
                )

            # ------------------------------------------
            # INSERT AUDIT LOG OTOMATIS
            # ------------------------------------------

            cur.execute(
                """
                INSERT INTO etl_audit_log (
                    run_id,
                    stage,
                    source,
                    rows_in,
                    rows_ok,
                    rows_rejected,
                    reason,
                    created_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    RUN_ID,
                    "shipments",
                    source_file,
                    rows_in,
                    total_valid,
                    total_rejected,
                    reason_summary,
                    datetime.now(),
                )
            )

            # ------------------------------------------
            # HITUNG TOTAL DATABASE
            # ------------------------------------------

            cur.execute(
                "SELECT COUNT(*) FROM shipments"
            )

            total_database = cur.fetchone()[0]

            cur.execute(
                "SELECT COUNT(*) FROM rejected_records"
            )

            total_rejected_database = cur.fetchone()[0]

            cur.execute(
                """
                SELECT COUNT(*)
                FROM etl_audit_log
                WHERE run_id = %s
                """,
                (RUN_ID,)
            )

            audit_count = cur.fetchone()[0]

    # ==================================================
    # 11. LAPORAN HASIL
    # ==================================================

    print()
    print("====================================")
    print("ETL SHIPMENTS SELESAI")
    print("====================================")

    print(f"CSV awal          : {rows_in}")
    print(f"Data duplikat     : {duplicate_count}")
    print(f"Data valid        : {total_valid}")
    print(f"Data ditolak      : {total_rejected}")
    print(f"Total shipments   : {total_database}")
    print(f"Total rejected DB : {total_rejected_database}")
    print(f"RUN ID            : {RUN_ID}")
    print(f"Audit log dibuat  : {audit_count}")

    print("====================================")


if __name__ == "__main__":
    main()
