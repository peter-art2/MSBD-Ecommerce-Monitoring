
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
COLLECTION_NAME = "products"

BATCH_SIZE = 1000


# ==========================================
# FUNGSI PEMBERSIHAN NILAI
# ==========================================

def clean_value(value):
    """Mengubah nilai kosong Pandas menjadi None."""
    if pd.isna(value):
        return None
    return value


def clean_number(value):
    """Mengubah angka menjadi integer atau None."""
    value = clean_value(value)

    if value is None:
        return None

    return int(value)


# ==========================================
# MEMBACA DATA CSV
# ==========================================

def main():

    products_file = RAW_DIR / "olist_products_dataset.csv"
    translation_file = RAW_DIR / "product_category_name_translation.csv"

    if not products_file.exists():
        raise FileNotFoundError(products_file)

    if not translation_file.exists():
        raise FileNotFoundError(translation_file)

    print("Membaca data produk...")

    products_df = pd.read_csv(products_file)
    translation_df = pd.read_csv(translation_file)

    # Membuat kamus terjemahan kategori
    category_map = dict(
        zip(
            translation_df["product_category_name"],
            translation_df["product_category_name_english"]
        )
    )

    print(f"Jumlah produk CSV: {len(products_df)}")

    # ======================================
    # KONEKSI MONGODB
    # ======================================

    client = MongoClient(MONGO_URI)

    db = client[DATABASE_NAME]
    collection = db[COLLECTION_NAME]

    # ======================================
    # TRANSFORMASI DAN PEMUATAN
    # ======================================

    operations = []
    total = 0

    try:
        for _, row in products_df.iterrows():

            category_pt = clean_value(
                row["product_category_name"]
            )

            if category_pt is None:
                category_pt = "uncategorized"

            category_en = category_map.get(
                category_pt,
                category_pt
            )

            if category_pt == "uncategorized":
                category_en = "uncategorized"

            document = {
                "_id": str(row["product_id"]),

                "category": {
                    "pt": category_pt,
                    "en": category_en
                },

                "dimensions": {
                    "weight_g": clean_number(
                        row["product_weight_g"]
                    ),
                    "length_cm": clean_number(
                        row["product_length_cm"]
                    ),
                    "height_cm": clean_number(
                        row["product_height_cm"]
                    ),
                    "width_cm": clean_number(
                        row["product_width_cm"]
                    )
                },

                "photos_qty": clean_number(
                    row["product_photos_qty"]
                ),

                "specs": {}
            }

            # Statistik dibuat hanya saat dokumen baru.
            # Data statistik yang sudah ada tidak direset
            # ketika script dijalankan ulang.
            fields = {
                key: value
                for key, value in document.items()
                if key != "_id"
            }

            operation = UpdateOne(
                {"_id": document["_id"]},
                {
                    "$set": fields,
                    "$setOnInsert": {
                        "stats": {
                            "review_count": 0,
                            "rating_sum": 0
                        }
                    }
                },
                upsert=True
            )

            operations.append(operation)

            # Kirim setiap 1000 dokumen
            if len(operations) >= BATCH_SIZE:

                result = collection.bulk_write(
                    operations,
                    ordered=False
                )

                total += len(operations)
                operations = []

                print(f"Data diproses: {total}")

        # Kirim sisa data
        if operations:

            collection.bulk_write(
                operations,
                ordered=False
            )

            total += len(operations)

        # ==================================
        # MEMBUAT INDEX
        # ==================================

        collection.create_index(
            "category.en"
        )

        print("\n================================")
        print("IMPORT PRODUK SELESAI!")
        print(f"Total data CSV : {len(products_df)}")
        print(f"Total diproses : {total}")
        print(f"Total dokumen MongoDB: {collection.count_documents({})}")
        print("Index category.en berhasil diperiksa/dibuat.")
        print("================================")

    finally:
        client.close()


if __name__ == "__main__":
    main()
