
from pathlib import Path
from datetime import datetime
from uuid import uuid4

import pandas as pd
import psycopg


# ==========================================
# KONFIGURASI
# ==========================================

PROJECT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_DIR / "data" / "raw"
CSV_FILE = RAW_DIR / "olist_orders_dataset.csv"

DB_CONFIG = {
    "host": "127.0.0.1",
    "port": 5432,
    "dbname": "olist_ecommerce",
    "user": "msbd_user",
    "password": "msbd_local_2026",
}

BATCH_SIZE = 1000
RUN_ID = str(uuid4())
SOURCE_NAME = "olist_orders_dataset.csv"


# ==========================================
# FUNGSI BANTU
# ==========================================

def clean_text(value):
    if pd.isna(value):
        return None

    value = str(value).strip()
    return value if value else None


def parse_timestamp(value):
    if pd.isna(value) or str(value).strip() == "":
        return None, False

    result = pd.to_datetime(value, errors="coerce")

    if pd.isna(result):
        return None, False

    return result.to_pydatetime(), True


# ==========================================
# PROSES UTAMA
# ==========================================

def main():

    if not CSV_FILE.exists():
        raise FileNotFoundError(
            f"File CSV tidak ditemukan: {CSV_FILE}"
        )

    print("====================================")
    print("IMPORT ORDERS POSTGRESQL")
    print("====================================")

    df = pd.read_csv(CSV_FILE)
    rows_in = len(df)

    print(f"Jumlah data CSV: {rows_in}")

    required_columns = [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
    ]

    missing_columns = [
        col for col in required_columns if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Kolom CSV tidak ditemukan: {missing_columns}"
        )

    duplicate_mask = df["order_id"].duplicated(keep="first")
    duplicate_rows = df[duplicate_mask]
    df = df[~duplicate_mask].copy()

    print(f"Duplikasi order_id: {len(duplicate_rows)}")

    conn = psycopg.connect(**DB_CONFIG)

    total_valid = 0
    total_rejected = 0

    valid_batch = []
    rejected_batch = []

    try:

        with conn.cursor() as cur:
            cur.execute("SELECT customer_id FROM customers")
            valid_customers = {
                row[0] for row in cur.fetchall()
            }

        print(
            f"Jumlah customer tersedia: {len(valid_customers)}"
        )

        def save_batches():

            if valid_batch:
                with conn.cursor() as cur:
                    cur.executemany(
                        """
                        INSERT INTO orders (
                            order_id,
                            customer_id,
                            order_status,
                            purchase_ts,
                            approved_ts,
                            ingested_at
                        )
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (order_id)
                        DO UPDATE SET
                            customer_id = EXCLUDED.customer_id,
                            order_status = EXCLUDED.order_status,
                            purchase_ts = EXCLUDED.purchase_ts,
                            approved_ts = EXCLUDED.approved_ts,
                            ingested_at = EXCLUDED.ingested_at
                        """,
                        valid_batch
                    )

                valid_batch.clear()

            if rejected_batch:
                with conn.cursor() as cur:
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

                rejected_batch.clear()

            conn.commit()

        # ======================================
        # VALIDASI DATA
        # ======================================

        for index, row in df.iterrows():

            order_id = clean_text(row["order_id"])
            customer_id = clean_text(row["customer_id"])
            order_status = clean_text(row["order_status"])

            reason = None

            purchase_ts, purchase_valid = parse_timestamp(
                row["order_purchase_timestamp"]
            )

            approved_ts, approved_valid = parse_timestamp(
                row["order_approved_at"]
            )

            if not order_id:
                reason = "order_id kosong"

            elif not customer_id:
                reason = "customer_id kosong"

            elif customer_id not in valid_customers:
                reason = "customer_id tidak ditemukan di tabel customers"

            elif not purchase_valid:
                reason = "purchase timestamp kosong atau tidak valid"

            elif (
                clean_text(row["order_approved_at"]) is not None
                and not approved_valid
            ):
                reason = "approved timestamp tidak valid"

            if reason:

                rejected_batch.append((
                    RUN_ID,
                    "load_orders",
                    SOURCE_NAME,
                    order_id or f"row_{index + 2}",
                    reason,
                    datetime.now(),
                ))

                total_rejected += 1

            else:

                valid_batch.append((
                    order_id,
                    customer_id,
                    order_status,
                    purchase_ts,
                    approved_ts,
                    datetime.now(),
                ))

                total_valid += 1

            if (
                len(valid_batch) >= BATCH_SIZE
                or len(rejected_batch) >= BATCH_SIZE
            ):
                save_batches()

            processed = index + 1

            if processed % 10000 == 0:
                print(f"Data diperiksa: {processed}")

        # Simpan sisa batch
        save_batches()

        # ======================================
        # CATAT DUPLIKASI
        # ======================================

        if len(duplicate_rows) > 0:

            duplicate_records = []

            for _, row in duplicate_rows.iterrows():

                duplicate_id = clean_text(row["order_id"])

                duplicate_records.append((
                    RUN_ID,
                    "load_orders",
                    SOURCE_NAME,
                    duplicate_id or "unknown",
                    "Duplikasi order_id dalam CSV",
                    datetime.now(),
                ))

            with conn.cursor() as cur:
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
                    duplicate_records
                )

            total_rejected += len(duplicate_records)

        # ======================================
        # CATAT ETL AUDIT LOG
        # ======================================

        with conn.cursor() as cur:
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
                VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
                """,
                (
                    RUN_ID,
                    "orders",
                    SOURCE_NAME,
                    rows_in,
                    total_valid,
                    total_rejected,
                    "Import orders selesai"
                    if total_rejected == 0
                    else f"{total_rejected} data ditolak; periksa rejected_records",
                )
            )

        conn.commit()

        # ======================================
        # LAPORAN
        # ======================================

        print()
        print("====================================")
        print("IMPORT ORDERS SELESAI")
        print("====================================")
        print(f"Jumlah CSV awal : {rows_in}")
        print(f"Data valid      : {total_valid}")
        print(f"Data ditolak    : {total_rejected}")
        print(f"Run ID          : {RUN_ID}")

        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM orders")
            print(f"Total orders DB : {cur.fetchone()[0]}")

            cur.execute(
                "SELECT COUNT(*) FROM rejected_records"
            )
            print(f"Total rejected  : {cur.fetchone()[0]}")

            cur.execute(
                "SELECT COUNT(*) FROM etl_audit_log WHERE run_id = %s",
                (RUN_ID,)
            )
            print(f"Audit log dibuat: {cur.fetchone()[0]}")

        print("====================================")

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


if __name__ == "__main__":
    main()
