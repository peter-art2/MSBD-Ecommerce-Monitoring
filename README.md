# Arsitektur Basis Data Hibrida & ETL untuk E-Commerce Monitoring

Proyek mata kuliah **MSBD (D3 Teknik Informatika)** yang mengimplementasikan arsitektur **Polyglot Persistence** (PostgreSQL 16 + MongoDB 7) dengan **Apache Kafka (KRaft)** sebagai message broker untuk simulasi replay data historis Olist Brazilian E-Commerce, serta dashboard pemantauan **Streamlit + Plotly**.

> **Catatan Penting (Simulasi Real-Time):**
> Data yang digunakan adalah dataset historis Olist (2016–2018, mata uang BRL). Waktu `purchase_ts` dan `created_at` adalah waktu historis transaksi, sedangkan `ingested_at` dan `sales_per_minute.minute_bucket` mencatat **waktu replay simulasi** saat event diputar ulang melalui Kafka.

## Arsitektur Komponen
- **PostgreSQL 16** (`msbd-postgres`, port `5432`): Data relasional & transaksional (`customers`, `sellers`, `orders`, `order_items`, `order_payments`, `shipments`, `sales_per_minute`, `rejected_records`, `etl_audit_log`, `kafka_processed_events`).
- **MongoDB 7** (`msbd-mongodb`, port `27017`): Katalog produk (`products`) dan ulasan pelanggan (`reviews`).
- **Apache Kafka KRaft** (`msbd-kafka`, port `9092`): Event streaming tanpa ZooKeeper dengan topic `olist.orders` dan `olist.reviews`.
- **Kafka Producer Replay** (`src/kafka_producer.py`): Memutar ulang event historis secara kronologis dengan kecepatan `--speed` yang dapat diatur.
- **Kafka Idempotent Consumer** (`src/kafka_consumer.py`): Validasi kualitas data (DQ), upsert idempotent ke PostgreSQL & MongoDB, serta agregasi `sales_per_minute`.
- **Dashboard Streamlit** (`dashboard/app.py`): Visualisasi KPI, tren per menit, top kategori lintas-DB, status pengiriman, distribusi rating, dan audit log.

## Instalasi

```powershell
pip install -r requirements.txt
```

## Menjalankan & Mematikan Layanan Docker (Tanpa Menghapus Volume)

```powershell
# Menyalakan layanan
docker compose up -d

# Mematikan layanan sementara (aman, data tetap tersimpan)
docker compose stop
```

> **Peringatan:** Jangan jalankan `docker compose down -v` karena akan menghapus volume database yang sudah terisi.

## Cara Menjalankan Demo End-to-End

Buka 3 terminal terpisah di root proyek:

1. **Terminal 1 — Jalankan Kafka Idempotent Consumer:**
   ```powershell
   python -m src.kafka_consumer
   ```

2. **Terminal 2 — Jalankan Kafka Replay Producer (contoh: 500 event, kecepatan 3600x):**
   ```powershell
   python -m src.kafka_producer --speed 3600 --limit 500 --start-date 2018-01-01
   ```
   *(Gunakan `--speed 0` jika ingin mengirim burst tanpa jeda waktu).*

3. **Terminal 3 — Jalankan Dashboard Streamlit:**
   ```powershell
   streamlit run dashboard/app.py
   ```
   Buka browser pada URL yang ditampilkan (default: `http://localhost:8501`).

## Rekonsiliasi, Scheduler, Backup & Pengujian

- **APScheduler Rekonsiliasi Berkala (default tiap 60 detik):**
  ```powershell
  python -m src.scheduler --interval 60
  ```
- **Rekonsiliasi Lintas-DB Sekali Jalan:**
  ```powershell
  python -m src.reconcile_audit
  ```
- **Backup Penuh (`pg_dump` + MongoDB JSON + ZIP + DDL `sql/schema_postgres.sql`):**
  ```powershell
  python -m scripts.backup_zip
  ```
- **Benchmark Evaluasi Performa (E2E Throughput & Dashboard Query Latency):**
  ```powershell
  python -m scripts.benchmark_eval
  ```
- **Jalankan Pengujian (`pytest`):**
  ```powershell
  pytest -v
  ```
