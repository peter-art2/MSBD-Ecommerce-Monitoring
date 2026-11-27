"""
Patch satu kali: mengisi ulang products.stats (review_count, rating_sum)
dari koleksi reviews yang sudah ada di MongoDB.

Aman dijalankan berulang kali (idempotent) — setiap run menghitung ulang
dari data reviews aktual dan melakukan set ulang via bulk_write.
"""

from pymongo import MongoClient, UpdateOne
from src.config import MONGO_URI, MONGO_DB
from src.logger import get_logger

logger = get_logger("patch_products_stats", "patch_products_stats.log")


def run_patch() -> dict:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[MONGO_DB]

    logger.info("Menghitung review_count dan rating_sum per product_id dari koleksi reviews...")

    # Aggregasi: unwind product_ids, groupby product_id
    pipeline = [
        {"$unwind": "$product_ids"},
        {
            "$group": {
                "_id": "$product_ids",
                "review_count": {"$sum": 1},
                "rating_sum": {"$sum": "$score"},
            }
        },
    ]
    agg_result = list(db["reviews"].aggregate(pipeline, allowDiskUse=True))
    logger.info("Jumlah product_id unik dengan review: %d", len(agg_result))

    if not agg_result:
        logger.warning("Tidak ada data aggregasi — pastikan koleksi reviews sudah terisi.")
        client.close()
        return {"updated": 0, "total_product_ids": 0}

    # Reset semua products.stats ke 0 dulu (supaya idempotent)
    reset_result = db["products"].update_many(
        {},
        {"$set": {"stats.review_count": 0, "stats.rating_sum": 0}},
    )
    logger.info("Reset stats untuk %d produk.", reset_result.modified_count)

    # Bulk write: set ulang stats untuk setiap product_id yang punya review
    operations = [
        UpdateOne(
            {"_id": r["_id"]},
            {"$set": {
                "stats.review_count": r["review_count"],
                "stats.rating_sum": r["rating_sum"],
            }},
        )
        for r in agg_result
    ]

    BATCH = 1000
    total_updated = 0
    for i in range(0, len(operations), BATCH):
        batch = operations[i : i + BATCH]
        res = db["products"].bulk_write(batch, ordered=False)
        total_updated += res.modified_count

    logger.info("Patch selesai: %d produk diperbarui stats-nya.", total_updated)

    # Verifikasi hasil
    sample = list(db["products"].aggregate([
        {"$match": {"stats.review_count": {"$gt": 0}}},
        {"$group": {
            "_id": None,
            "products_with_reviews": {"$sum": 1},
            "total_review_count": {"$sum": "$stats.review_count"},
            "total_rating_sum": {"$sum": "$stats.rating_sum"},
        }},
    ]))
    if sample:
        s = sample[0]
        avg = round(s["total_rating_sum"] / s["total_review_count"], 4) if s["total_review_count"] else 0
        logger.info(
            "Verifikasi: products_with_reviews=%d, total_review_count=%d, avg_rating=%.4f",
            s["products_with_reviews"], s["total_review_count"], avg,
        )

    client.close()
    return {
        "total_product_ids_with_reviews": len(agg_result),
        "updated_in_products": total_updated,
    }


if __name__ == "__main__":
    result = run_patch()
    print(f"Hasil patch: {result}")
