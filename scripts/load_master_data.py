
from pathlib import Path
import os

import pandas as pd
import psycopg


# ==========================================
# KONFIGURASI DATABASE
# ==========================================

DB_CONFIG = {
    "host": os.getenv("PGHOST", "127.0.0.1"),
    "port": os.getenv("PGPORT", "5432"),
    "dbname": os.getenv("PGDATABASE", "olist_ecommerce"),
    "user": os.getenv("PGUSER", "msbd_user"),
    "password": os.getenv("PGPASSWORD"),
}

if not DB_CONFIG["password"]:
    raise RuntimeError(
        "Password belum diatur. "
        "Atur environment variable PGPASSWORD terlebih dahulu."
    )

# Lokasi folder utama proyek
PROJECT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_DIR / "data" / "raw"

BATCH_SIZE = 1000


# ==========================================
# FUNGSI IMPORT DATA
# ==========================================

def load_csv_to_postgres(
    filename,
    table_name,
    columns,
    insert_sql
):
    file_path = RAW_DIR / filename

    print("\n" + "=" * 50)
    print(f"MEMPROSES: {filename}")

    if not file_path.exists():
        raise FileNotFoundError(f"File tidak ditemukan: {file_path}")

    # Membaca CSV
    df = pd.read_csv(file_path)

    # Memilih dan mengurutkan kolom sesuai database
    df = df[columns]

    # Mengubah nilai kosong menjadi None agar masuk sebagai SQL NULL
    df = df.astype(object).where(pd.notna(df), None)

    records = list(df.itertuples(index=False, name=None))

    print(f"Jumlah data CSV: {len(records)}")

    # Memasukkan data dalam batch
    total = 0

    with psycopg.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:

            for start in range(0, len(records), BATCH_SIZE):
                batch = records[start:start + BATCH_SIZE]

                cur.executemany(insert_sql, batch)
                total += len(batch)

                print(f"Berhasil diproses: {total}/{len(records)}")

    print(f"SELESAI: {table_name}")
    print(f"Total data diproses: {total}")


# ==========================================
# IMPORT CUSTOMERS
# ==========================================

CUSTOMER_SQL = """
INSERT INTO customers (
    customer_id,
    customer_unique_id,
    zip_code_prefix,
    city,
    state
)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (customer_id)
DO UPDATE SET
    customer_unique_id = EXCLUDED.customer_unique_id,
    zip_code_prefix = EXCLUDED.zip_code_prefix,
    city = EXCLUDED.city,
    state = EXCLUDED.state;
"""

load_csv_to_postgres(
    filename="olist_customers_dataset.csv",
    table_name="customers",
    columns=[
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ],
    insert_sql=CUSTOMER_SQL,
)


# ==========================================
# IMPORT SELLERS
# ==========================================

SELLER_SQL = """
INSERT INTO sellers (
    seller_id,
    zip_code_prefix,
    city,
    state
)
VALUES (%s, %s, %s, %s)
ON CONFLICT (seller_id)
DO UPDATE SET
    zip_code_prefix = EXCLUDED.zip_code_prefix,
    city = EXCLUDED.city,
    state = EXCLUDED.state;
"""

load_csv_to_postgres(
    filename="olist_sellers_dataset.csv",
    table_name="sellers",
    columns=[
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
    ],
    insert_sql=SELLER_SQL,
)

print("\nIMPORT DATA MASTER SELESAI!")
