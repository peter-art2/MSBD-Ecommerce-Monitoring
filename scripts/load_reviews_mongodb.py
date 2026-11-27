
from pathlib import Path

import pandas as pd
from pymongo import MongoClient, UpdateOne

# ==========================================
# KONFIGURASI
# ==========================================

PROJECT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_DIR / "data" / "raw"

MONGO_URI = "mongodb://127.0.0.1:27017/"
DATABASE_NAME = "olist_ecommerce"

BATCH_SIZE = 1000


# ==========================================
# FUNGSI PEMBERSIHAN DATA
# ==========================================

def clean_value(value):
    if pd.isna(value):
        return None
    return value


def parse_timestamp(value):
    if pd.isna(value):
        return None

    timestamp = pd.to_datetime(value, errors="coerce")

    if pd.isna(timestamp):
        return None

    return timestamp.to_pydatetime()


# ==========================================
# PROSES UTAMA
# ==========================================

def main():

    reviews_file = RAW_DIR / "olist_order_reviews_dataset.csv"
    items_file = RAW_DIR / "olist_order_items_dataset.csv"

    if not reviews_file.exists():
        raise FileNotFoundError(reviews_file)

    if not items_file.exists():
        raise FileNotFoundError(items_file)

    print("Membaca data reviews...")
    reviews_df = pd.read_csv(reviews_file)

    print("Membaca data order items...")
    items_df = pd.read_csv(items_file)

    # ======================================
    # MEMBUAT HUBUNGAN ORDER DAN PRODUCT
    # ======================================

    order_products = (
        items_df.groupby("order_id")["product_id"]
        .apply(lambda values: list(dict.fromkeys(values.dropna())))
        .to_dict()
    )

    print(f"Jumlah review CSV: {len(reviews_df)}")

    # ======================================
    # DEDUPLIKASI
    # ======================================

    before_dedup = len(reviews_df)

    reviews_df = reviews_df.drop_duplicates(
        subset=["review_id", "order_id"],
        keep="first"
    )

    duplicate_count = before_dedup - len(reviews_df)

    print(f"Duplikasi dihapus: {duplicate_count}")

    # ======================================
    # KONEKSI MONGODB
    # ======================================

    client = MongoClient(MONGO_URI)
    db = client[DATABASE_NAME]

    reviews_collection = db["reviews"]

    operations = []
    total_processed = 0
    invalid_count = 0

    try:

        for _, row in reviews_df.iterrows():

            score = clean_value(row["review_score"])

            # Validasi skor review 1 sampai 5
            if score is None or score not in [1, 2, 3, 4, 5]:
                invalid_count += 1
                continue

            review_id = str(row["review_id"])
            order_id = str(row["order_id"])

            product_ids = order_products.get(order_id, [])

            document = {
                "_id": f"{review_id}:{order_id}",
                "order_id": order_id,
                "product_ids": product_ids,
                "score": int(score),
                "title": clean_value(
                    row["review_comment_title"]
                ),
                "message": clean_value(
                    row["review_comment_message"]
                ),
                "created_at": parse_timestamp(
                    row["review_creation_date"]
                ),
                "ingested_at": pd.Timestamp.now().to_pydatetime()
            }

            operations.append(
                UpdateOne(
                    {"_id": document["_id"]},
                    {"$set": {
                        key: value
                        for key, value in document.items()
                        if key != "_id"
                    }},
                    upsert=True
                )
            )

            if len(operations) >= BATCH_SIZE:

                reviews_collection.bulk_write(
                    operations,
                    ordered=False
                )

                total_processed += len(operations)
                operations = []

                print(f"Data diproses: {total_processed}")

        # Memproses sisa data
        if operations:

            reviews_collection.bulk_write(
                operations,
                ordered=False
            )

            total_processed += len(operations)

        # ==================================
        # MEMBUAT INDEX
        # ==================================

        reviews_collection.create_index("order_id")
        reviews_collection.create_index("product_ids")
        reviews_collection.create_index("created_at")
        reviews_collection.create_index("score")

        # ==================================
        # LAPORAN
        # ==================================

        print("\n================================")
        print("IMPORT REVIEWS SELESAI!")
        print(f"Jumlah CSV awal : {before_dedup}")
        print(f"Duplikasi       : {duplicate_count}")
        print(f"Data diproses   : {total_processed}")
        print(f"Skor tidak valid: {invalid_count}")
        print(
            "Total dokumen MongoDB:",
            reviews_collection.count_documents({})
        )
        print("Index reviews berhasil diperiksa/dibuat.")
        print("================================")

    finally:
        client.close()


if __name__ == "__main__":
    main()
