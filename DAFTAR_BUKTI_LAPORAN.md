# DAFTAR BUKTI LAPORAN PROYEK MSBD

Dokumen ini berisi daftar lengkap screenshot, output terminal, query, diagram, dan tabel yang harus dikumpulkan serta dilampirkan pada laporan akhir (`BAHAN_PENGEMBANGAN_LAPORAN_MSBD.md`).

> **Prasyarat Sebelum Mengambil Bukti:**  
> Pastikan Docker Desktop menyala dan jalankan `docker compose up -d` terlebih dahulu.

---

## 1. Daftar Diagram yang Harus Dibuat (draw.io / Mermaid)

| Kode | Judul Diagram | Penempatan | Keterangan Isi |
|---|---|---|---|
| `Gambar 3.1` | Flowchart Alur Pembuatan Proyek | Bab 3.1.1 | Mulai $\rightarrow$ Docker $\rightarrow$ Batch Load $\rightarrow$ Kafka Replay $\rightarrow$ Validasi DQ (cabang Valid/Invalid) $\rightarrow$ PG & MongoDB $\rightarrow$ Scheduler $\rightarrow$ Dashboard & Backup |
| `Gambar 3.2` | Arsitektur Basis Data Hibrida & Alur Event | Bab 3.1.2 | Kotak Docker (`postgres:16`, `mongo:7.0`, `kafka:3.8.0`), Producer (`historical_ts` + `replay_ts`), Consumer, APScheduler, `logs/*.json`, dan Streamlit |
| `Gambar 3.3` | ERD / Diagram Relasi Tabel PostgreSQL | Bab 3.1.4 | 10 tabel (`customers`, `sellers`, `orders`, `order_items`, `order_payments`, `shipments`, `sales_per_minute`, `rejected_records`, `etl_audit_log`, `kafka_processed_events`) beserta PK, FK, dan relasi 1-to-N / 1-to-1 |
| `Gambar 3.4` | Diagram Struktur Koleksi MongoDB | Bab 3.1.4 | Struktur dokumen `products` (`category`, `dimensions`, `stats`) dan `reviews` (`_id`, `product_ids[]`, `score`) beserta indeks |
| `Gambar 3.5` | Rancangan Tata Letak Dashboard Streamlit | Bab 3.1.5 | Wireframe atau screenshot beranotasi yang menjelaskan Strip Status, Monitoring Event, KPI, 4 Chart Utama, dan Audit Expander |

---

## 2. Daftar Screenshot & Output Terminal yang Harus Diambil

| Kode | Target Bukti | Perintah / Cara Mengambil | Status |
|---|---|---|---|
| `Gambar 4.1` | Output inspeksi dataset mentah | `python src/check_dataset.py` | `[SUDAH ADA OUTPUT TEKS — PERLU SCREENSHOT TERMINAL]` |
| `Gambar 4.2` | Tampilan tabel & jumlah baris PostgreSQL | `docker exec -it msbd-postgres psql -U msbd_user -d olist_ecommerce -c "\dt+"` atau DBeaver/pgAdmin | `[PERLU DIAMBIL]` |
| `Gambar 4.3` | Tampilan koleksi `products` & `reviews` di MongoDB Compass | Buka MongoDB Compass ke `mongodb://127.0.0.1:27017/` $\rightarrow$ `olist_ecommerce` | `[PERLU DIAMBIL]` |
| `Gambar 4.4` | Status Docker & Kafka Topic / Consumer Group | `docker ps` + `docker exec msbd-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` + `kafka-consumer-groups.sh --describe --group olist-etl-consumer` | `[PERLU DIAMBIL]` |
| `Gambar 4.5` | Log eksekusi Producer Replay & Consumer Idempotent | Terminal 1: `python -m src.kafka_consumer`; Terminal 3: `python -m src.kafka_producer --speed 3600 --limit 200 --start-date 2018-01-01` | `[PERLU DIAMBIL]` |
| `Gambar 4.6` | Hasil query `sales_per_minute`, `etl_audit_log`, `rejected_records`, & Scheduler | `python -m src.scheduler --once` + query PG (lihat bagian 3 di bawah) | `[PERLU DIAMBIL]` |
| `Gambar 4.7` | Dashboard Streamlit: Status Layanan, Event Monitoring, & 5 KPI | Buka `http://localhost:8501` saat consumer/producer aktif | `[PERLU DIAMBIL]` |
| `Gambar 4.8` | Dashboard Streamlit: Tren `sales_per_minute` (Revenue/min & Orders/min) | Screenshot tab *Tren Replay per Menit* di browser | `[PERLU DIAMBIL]` |
| `Gambar 4.9` | Dashboard Streamlit: Top 10 Kategori/Produk & Status Pengiriman/Order | Screenshot Row 2 dashboard di browser | `[PERLU DIAMBIL]` |
| `Gambar 4.10` | Dashboard Streamlit: Distribusi Rating 1–5, Top 10 Kategori Rating, & Audit Log | Screenshot Row 3 & Row 4 (expander dibuka) di browser | `[PERLU DIAMBIL]` |
| `Gambar 4.11` | Output Backup ZIP, isi ZIP, & Benchmark Evaluasi | `python -m scripts.backup_zip` dan `python -m scripts.benchmark_eval` | `[PERLU DIAMBIL]` |
| `Gambar 4.12` | Output `pytest -v` & Repositori GitHub Proyek | `pytest -v` dan screenshot halaman GitHub setelah `git push` | `[PERLU DIAMBIL]` |

---

## 3. Daftar Query SQL & MongoDB yang Perlu Dijalankan untuk Bukti

### A. PostgreSQL (`psql` / DBeaver)
```sql
-- 1. Rentang tanggal historis & KPI Total Orders / Revenue
SELECT COUNT(*) AS total_orders, MIN(purchase_ts) AS min_ts, MAX(purchase_ts) AS max_ts FROM orders;
SELECT COALESCE(SUM(price + freight_value), 0) AS total_revenue_brl FROM order_items;

-- 2. Hasil agregasi sales_per_minute
SELECT minute_bucket, order_count, items_sold, revenue FROM sales_per_minute ORDER BY minute_bucket DESC LIMIT 10;

-- 3. Ringkasan rejected_records
SELECT stage, source, reason, COUNT(*) AS total FROM rejected_records GROUP BY 1, 2, 3 ORDER BY total DESC;

-- 4. Sampel 5 baris aman rejected_records
SELECT id, stage, source, record_key, reason FROM rejected_records ORDER BY id ASC LIMIT 5;

-- 5. Riwayat etl_audit_log
SELECT id, stage, source, rows_in, rows_ok, rows_rejected, reason, created_at FROM etl_audit_log ORDER BY id DESC LIMIT 15;
```

### B. MongoDB (`mongosh` / Compass)
```javascript
// 1. Jumlah dokumen & indeks
db.products.countDocuments({});
db.reviews.countDocuments({});
db.products.getIndexes();
db.reviews.getIndexes();

// 2. Sampel 1 dokumen products & reviews
db.products.findOne({"stats.review_count": {$gt: 0}});
db.reviews.findOne({"message": {$ne: null}});

// 3. Distribusi skor ulasan
db.reviews.aggregate([{$group: {_id: "$score", total: {$sum: 1}}}, {$sort: {_id: 1}}]);
```

---

## 4. Item Tambahan yang Masih Perlu Dilengkapi Sebelum Pengumpulan
1. **Push kode ke GitHub:** Commit dan push seluruh perubahan terbaru (`src/`, `dashboard/`, `scripts/`, `tests/`, `sql/`, `README.md`, `Makefile`) agar riwayat Git tidak hanya berisi 1 commit awal (`83f035e`).
2. **Pengujian Restore Live (Opsional tapi sangat disarankan):** Uji restore `olist_postgres_full.sql` ke database sementara (mis. `olist_restore_test`) dan bandingkan jumlah barisnya agar bagian 4.1.9 bisa berstatus `[PASS]` penuh (bukan hanya CRC ZIP).
3. **Nama Asisten Lab & Pembagian Peran Final:** Konfirmasi nama Aslab kelas dan pemetaan 5 peran anggota kelompok.
