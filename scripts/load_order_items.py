
from pathlib import Path
from datetime import datetime
from decimal import Decimal, InvalidOperation
from uuid import uuid4

import pandas as pd
import psycopg
from pymongo import MongoClient


# ==========================================
# KONFIGURASI
# ==========================================

PROJECT_DIR = Path(__file__).resolve().parents[1]
CSV_FILE = PROJECT_DIR / "data" / "raw" / "olist_order_items_dataset.csv"

DB_CONFIG = {
    "host": "127.0.0.1",
    "port": 5432,
    "dbname": "olist_ecommerce",
    "user": "msbd_user",
    "password": "msbd_local_2026",
}

MONGO_URI = "mongodb://127.0.0.1:27017/"
MONGO_DB = "olist_ecommerce"

BATCH_SIZE = 1000
RUN_ID = str(uuid4())


# ==========================================
# FUNGSI BANTU
# ==========================================

def clean_text(value):
    if pd.isna(value):
        return None

    value = str(value).strip()
    return value if value else None


def parse_decimal(value):
    if pd.isna(value):
        return None

    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def parse_integer(value):
    if pd.isna(value):
        return None

    try:
        number = Decimal(str(value))

        if number != number.to_integral_value():
            return None

        return int(number)

    except (InvalidOperation, ValueError):
        return None


def parse_timestamp(value):
    if pd.isna(value) or str(value).strip() == "":
        return None, True

    result = pd.to_datetime(value, errors="coerce")

    if pd.isna(result):
        return None, False

    return result.to_pydatetime(), True


# ==========================================
# PROSES UTAMA
# ==========================================

def main():

    if not CSV_FILE.exists():
        raise FileNotFoundError(CSV_FILE)

    print("====================================")
    print("IMPORT ORDER ITEMS POSTGRESQL")
    print("====================================")

    print("Membaca CSV order items...")
    df = pd.read_csv(CSV_FILE)

    rows_in = len(df)

    print(f"Jumlah data CSV: {rows_in}")

    required_columns = [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
    ]

    missing = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing:
        raise ValueError(
            f"Kolom CSV tidak ditemukan: {missing}"
        )

    # --------------------------------------
    # DETEKSI DUPLIKASI
    # --------------------------------------

    duplicate_mask = df.duplicated(
        subset=["order_id", "order_item_id"],
        keep="first"
    )

    duplicate_rows = df[duplicate_mask]
    df = df[~duplicate_mask].copy()

    duplicate_count = len(duplicate_rows)

    print(f"Duplikasi dihapus: {duplicate_count}")

    # --------------------------------------
    # KONEKSI DATABASE
    # --------------------------------------

    print("Menghubungkan ke PostgreSQL...")
    pg_conn = psycopg.connect(**DB_CONFIG)

    print("Menghubungkan ke MongoDB...")
    mongo_client = MongoClient(MONGO_URI)
    mongo_db = mongo_client[MONGO_DB]

    valid_batch = []
    rejected_batch = []

    total_valid = 0
    total_rejected = 0
    total_upserted = 0

    rejection_reasons = {}

    try:

        # ----------------------------------
        # AMBIL MASTER KEY POSTGRESQL
        # ----------------------------------

        with pg_conn.cursor() as cur:

            cur.execute("SELECT order_id FROM orders")
            valid_orders = {
                row[0] for row in cur.fetchall()
            }

            cur.execute("SELECT seller_id FROM sellers")
            valid_sellers = {
                row[0] for row in cur.fetchall()
            }

        # ----------------------------------
        # AMBIL PRODUCT ID MONGODB
        # ----------------------------------

        valid_products = set(
            mongo_db.products.distinct("_id")
        )

        print(f"Orders tersedia   : {len(valid_orders)}")
        print(f"Sellers tersedia  : {len(valid_sellers)}")
        print(f"Products tersedia : {len(valid_products)}")

        # ----------------------------------
        # FUNGSI SIMPAN BATCH
        # ----------------------------------

        def save_batches():

            nonlocal total_upserted
            nonlocal total_rejected

            if valid_batch:

                with pg_conn.cursor() as cur:

                    cur.executemany(
                        """
                        INSERT INTO order_items (
                            order_id,
                            order_item_id,
                            product_id,
                            seller_id,
                            shipping_limit_ts,
                            price,
                            freight_value
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s)

                        ON CONFLICT (order_id, order_item_id)
                        DO UPDATE SET
                            product_id = EXCLUDED.product_id,
                            seller_id = EXCLUDED.seller_id,
                            shipping_limit_ts = EXCLUDED.shipping_limit_ts,
                            price = EXCLUDED.price,
                            freight_value = EXCLUDED.freight_value
                        """,
                        valid_batch
                    )

                total_upserted += len(valid_batch)
                valid_batch.clear()

            if rejected_batch:

                with pg_conn.cursor() as cur:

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
                        rejected_batch
                    )

                total_rejected += len(rejected_batch)
                rejected_batch.clear()

            pg_conn.commit()

        # ----------------------------------
        # VALIDASI DAN TRANSFORMASI
        # ----------------------------------

        for index, row in df.iterrows():

            order_id = clean_text(row["order_id"])
            item_id = parse_integer(row["order_item_id"])
            product_id = clean_text(row["product_id"])
            seller_id = clean_text(row["seller_id"])

            price = parse_decimal(row["price"])
            freight = parse_decimal(row["freight_value"])

            shipping_ts, shipping_valid = parse_timestamp(
                row["shipping_limit_date"]
            )

            reason = None

            if not order_id:
                reason = "order_id kosong"

            elif item_id is None or item_id <= 0:
                reason = "order_item_id tidak valid"

            elif order_id not in valid_orders:
                reason = "order_id tidak ditemukan di tabel orders"

            elif not product_id or product_id not in valid_products:
                reason = "product_id tidak ditemukan di MongoDB products"

            elif not seller_id or seller_id not in valid_sellers:
                reason = "seller_id tidak ditemukan di tabel sellers"

            elif price is None or price <= 0:
                reason = "price kosong, tidak valid, atau kurang dari/sama dengan 0"

            elif freight is None or freight < 0:
                reason = "freight_value kosong, tidak valid, atau negatif"

            elif not shipping_valid:
                reason = "shipping_limit_date tidak valid"

            if reason:

                rejected_batch.append(
                    (
                        RUN_ID,
                        "load_order_items",
                        "olist_order_items_dataset.csv",
                        f"{order_id or 'unknown'}:{item_id}",
                        reason,
                        datetime.now(),
                    )
                )

                rejection_reasons[reason] = (
                    rejection_reasons.get(reason, 0) + 1
                )

            else:

                valid_batch.append(
                    (
                        order_id,
                        item_id,
                        product_id,
                        seller_id,
                        shipping_ts,
                        price,
                        freight,
                    )
                )

            if (
                len(valid_batch) >= BATCH_SIZE
                or len(rejected_batch) >= BATCH_SIZE
            ):
                save_batches()

            processed = index + 1

            if processed % 10000 == 0:
                print(f"Data diperiksa: {processed}")

        # Simpan batch terakhir.
        save_batches()

        # ----------------------------------
        # CATAT DUPLIKASI CSV
        # ----------------------------------

        for _, row in duplicate_rows.iterrows():

            duplicate_key = (
                f"{clean_text(row['order_id'])}:"
                f"{clean_text(row['order_item_id'])}"
            )

            duplicate_reason = (
                "Duplikasi order_id dan order_item_id dalam CSV"
            )

            with pg_conn.cursor() as cur:

                cur.execute(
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
                    (
                        RUN_ID,
                        "load_order_items",
                        "olist_order_items_dataset.csv",
                        duplicate_key,
                        duplicate_reason,
                        datetime.now(),
                    )
                )

            total_rejected += 1

            rejection_reasons[duplicate_reason] = (
                rejection_reasons.get(duplicate_reason, 0) + 1
            )

        pg_conn.commit()

        total_valid = total_upserted

        # ----------------------------------
        # AUDIT LOG OTOMATIS
        # ----------------------------------

        if rejection_reasons:

            reason_summary = "; ".join(
                f"{reason}: {count}"
                for reason, count in rejection_reasons.items()
            )

        else:

            reason_summary = "Import order items selesai"

        with pg_conn.cursor() as cur:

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
                    "order_items",
                    "olist_order_items_dataset.csv",
                    rows_in,
                    total_valid,
                    total_rejected,
                    reason_summary,
                    datetime.now(),
                )
            )

        pg_conn.commit()

        # ----------------------------------
        # LAPORAN HASIL
        # ----------------------------------

        print()
        print("====================================")
        print("IMPORT ORDER ITEMS SELESAI")
        print("====================================")

        print(f"Jumlah CSV awal : {rows_in}")
        print(f"Duplikasi       : {duplicate_count}")
        print(f"Data valid      : {total_valid}")
        print(f"Data ditolak    : {total_rejected}")
        print(f"Run ID          : {RUN_ID}")

        with pg_conn.cursor() as cur:

            cur.execute("SELECT COUNT(*) FROM order_items")
            print(
                f"Total order_items DB : {cur.fetchone()[0]}"
            )

            cur.execute("SELECT COUNT(*) FROM rejected_records")
            print(
                f"Total rejected DB    : {cur.fetchone()[0]}"
            )

            cur.execute(
                """
                SELECT COUNT(*)
                FROM etl_audit_log
                WHERE run_id = %s
                """,
                (RUN_ID,)
            )

            print(
                f"Audit log dibuat     : {cur.fetchone()[0]}"
            )

        print("====================================")

    except Exception:

        pg_conn.rollback()
        raise

    finally:

        pg_conn.close()
        mongo_client.close()


if __name__ == "__main__":
    main()
