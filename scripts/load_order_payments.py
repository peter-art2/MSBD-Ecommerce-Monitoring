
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
    / "olist_order_payments_dataset.csv"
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
# 2. PROSES UTAMA
# ==================================================

def main():

    print("====================================")
    print("ETL ORDER PAYMENTS")
    print("====================================")

    if not CSV_FILE.exists():
        raise FileNotFoundError(
            f"File CSV tidak ditemukan: {CSV_FILE}"
        )

    # ----------------------------------------------
    # BACA CSV
    # ----------------------------------------------

    df = pd.read_csv(CSV_FILE)

    rows_in = len(df)

    print(f"Total data CSV: {rows_in}")

    required_columns = [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    ]

    for col in required_columns:
        if col not in df.columns:
            raise ValueError(
                f"Kolom CSV tidak ditemukan: {col}"
            )

    # ----------------------------------------------
    # TRANSFORMASI TIPE DATA
    # ----------------------------------------------

    df["payment_sequential"] = pd.to_numeric(
        df["payment_sequential"],
        errors="coerce"
    )

    df["payment_installments"] = pd.to_numeric(
        df["payment_installments"],
        errors="coerce"
    )

    df["payment_value"] = pd.to_numeric(
        df["payment_value"],
        errors="coerce"
    )

    # ----------------------------------------------
    # DETEKSI DUPLIKASI
    # ----------------------------------------------

    duplicate_mask = df.duplicated(
        subset=["order_id", "payment_sequential"],
        keep="first"
    )

    duplicate_rows = df[duplicate_mask].copy()

    duplicate_count = len(duplicate_rows)

    df = df.loc[~duplicate_mask].copy()

    print(f"Data duplikat: {duplicate_count}")

    # ----------------------------------------------
    # AMBIL ORDER ID DARI POSTGRESQL
    # ----------------------------------------------

    print("Menghubungkan ke PostgreSQL...")

    with psycopg.connect(**DB_CONFIG) as conn:

        with conn.cursor() as cur:

            cur.execute(
                "SELECT order_id FROM orders"
            )

            available_orders = {
                row[0] for row in cur.fetchall()
            }

    print(
        f"Order tersedia di database: "
        f"{len(available_orders)}"
    )

    # ==================================================
    # 3. VALIDASI DATA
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

    # ----------------------------------------------
    # VALIDASI RECORD
    # ----------------------------------------------

    for _, row in df.iterrows():

        order_id = row["order_id"]
        sequential = row["payment_sequential"]
        payment_type = row["payment_type"]
        installments = row["payment_installments"]
        payment_value = row["payment_value"]

        reason = None

        if pd.isna(order_id) or str(order_id).strip() == "":
            reason = "order_id kosong"

        elif pd.isna(sequential):
            reason = "payment_sequential tidak valid"

        elif pd.isna(installments):
            reason = "payment_installments tidak valid"

        elif pd.isna(payment_value):
            reason = "payment_value tidak valid"

        elif pd.isna(payment_type) or str(payment_type).strip() == "":
            reason = "payment_type kosong"

        elif sequential % 1 != 0 or sequential < 1:
            reason = "payment_sequential harus bilangan bulat positif"

        elif installments % 1 != 0 or installments < 0:
            reason = "payment_installments tidak valid"

        elif payment_value < 0:
            reason = "payment_value negatif"

        elif str(order_id).strip() not in available_orders:
            reason = "order_id tidak ditemukan di tabel orders"

        if reason:

            add_rejection(
                order_id,
                reason
            )

        else:

            valid_records.append((
                str(order_id).strip(),
                int(sequential),
                str(payment_type).strip(),
                int(installments),
                float(payment_value),
            ))

    # ----------------------------------------------
    # CATAT DUPLIKASI SEBAGAI REJECTED
    # ----------------------------------------------

    for _, row in duplicate_rows.iterrows():

        order_id = row["order_id"]
        sequential = row["payment_sequential"]

        duplicate_key = (
            f"{order_id}:{sequential}"
        )

        add_rejection(
            duplicate_key,
            "Duplikasi order_id dan payment_sequential dalam CSV"
        )

    total_valid = len(valid_records)
    total_rejected = len(rejected_records)

    print(f"Data valid: {total_valid}")
    print(f"Data ditolak: {total_rejected}")

    # ==================================================
    # 4. LOAD DAN AUDIT LOG
    # ==================================================

    source_file = "olist_order_payments_dataset.csv"

    reason_summary = (
        "; ".join(
            f"{reason}: {count}"
            for reason, count in rejection_reasons.items()
        )
        if rejection_reasons
        else "Import order payments selesai"
    )

    print("Memuat data ke PostgreSQL...")

    with psycopg.connect(**DB_CONFIG) as conn:

        with conn.cursor() as cur:

            # ------------------------------------------
            # INSERT / UPSERT ORDER PAYMENTS
            # ------------------------------------------

            if valid_records:

                cur.executemany(
                    """
                    INSERT INTO order_payments (
                        order_id,
                        payment_sequential,
                        payment_type,
                        installments,
                        payment_value
                    )
                    VALUES (%s, %s, %s, %s, %s)

                    ON CONFLICT (
                        order_id,
                        payment_sequential
                    )
                    DO UPDATE SET
                        payment_type = EXCLUDED.payment_type,
                        installments = EXCLUDED.installments,
                        payment_value = EXCLUDED.payment_value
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
                            "order_payments",
                            source_file,
                            item["record_key"],
                            item["reason"],
                            datetime.now(),
                        )
                        for item in rejected_records
                    ],
                )

            # ------------------------------------------
            # INSERT AUDIT LOG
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
                    "order_payments",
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
                "SELECT COUNT(*) FROM order_payments"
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
    # 5. LAPORAN HASIL
    # ==================================================

    print()
    print("====================================")
    print("ETL ORDER PAYMENTS SELESAI")
    print("====================================")

    print(f"CSV awal             : {rows_in}")
    print(f"Duplikat             : {duplicate_count}")
    print(f"Data valid           : {total_valid}")
    print(f"Data ditolak         : {total_rejected}")
    print(f"Total order_payments : {total_database}")
    print(f"Total rejected DB    : {total_rejected_database}")
    print(f"RUN ID               : {RUN_ID}")
    print(f"Audit log dibuat     : {audit_count}")

    print("====================================")


if __name__ == "__main__":
    main()
