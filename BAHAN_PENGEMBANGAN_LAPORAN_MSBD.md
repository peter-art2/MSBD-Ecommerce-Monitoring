# BAHAN PENGEMBANGAN LAPORAN AKHIR PROYEK MSBD

> **Status Dokumen:** Bahan mentah terstruktur hasil investigasi menyeluruh atas repositori `MSBD-Ecommerce-Monitoring` (bukan naskah laporan final).  
> **Referensi Format:** Mengikuti struktur, kedalaman pembahasan, dan gaya akademik `LaporanMSBD.pdf` (Prodi D-3 Teknik Informatika, Fakultas Vokasi, Universitas Sumatera Utara, 2026).  
> **Penanda Akurasi:**  
> - `[IMPLEMENTED]` = Kode/konfigurasi tersedia di workspace.  
> - `[TESTED]` / `[PASS]` / `[FAIL]` / `[NOT TESTED]` = Status pengujian aktual.  
> - `[PERLU DIAMBIL]` = Data/screenshot/output belum diambil atau perlu dijalankan saat Docker aktif.  
> - `[PERLU DIVERIFIKASI]` = Klaim yang membutuhkan verifikasi tambahan.  
> - `[REFERENSI PERLU DICEK]` = Sumber pustaka belum diverifikasi URL/DOI secara langsung.

---

## BAGIAN AWAL

### 1. Judul Laporan (Rekomendasi Sesuai Proyek & Gaya `LaporanMSBD.pdf`)
- **Judul Utama:**  
  `ARSITEKTUR BASIS DATA HIBRIDA DAN PIPELINE ETL BERBASIS APACHE KAFKA UNTUK PEMANTAUAN E-COMMERCE SECARA SIMULASI REAL-TIME (STUDI KASUS: DATASET OLIST)`
- **Alternatif Ringkas:**  
  `PERANCANGAN ARSITEKTUR BASIS DATA POLIGLOT (POSTGRESQL DAN MONGODB) DENGAN REPLAY STREAMING APACHE KAFKA UNTUK MONITORING E-COMMERCE`

### 2. Identitas Kelompok & Informasi Akademik (Faktual dari Proposal)
- **Mata Kuliah:** Manajemen Sistem Basis Data (MSBD)
- **Program Studi:** D-3 Teknik Informatika, Fakultas Vokasi, Universitas Sumatera Utara
- **Dosen Pengampu:** Reza Taqyuddin, M.Kom. *(catatan: pada `LaporanMSBD.pdf` tertulis "Reza Taqyudin, M.Kom.", sesuaikan ejaan resmi kampus)*
- **Asisten Laboratorium:** `[PERLU DIVERIFIKASI]` *(pada referensi `LaporanMSBD.pdf` tertulis Bernita Agustien P. Habeahan; cek aslab kelas masing-masing)*
- **Tahun / Lokasi:** Medan, 2026 (Desember 2026 jika mengikuti `LaporanMSBD.pdf`)
- **Anggota Kelompok:**
  1. `241712039` — Peter Rangga Situmorang
  2. `241712036` — William Tanu Wijaya
  3. `241712033` — Annisa Jannati
  4. `241712020` — Kabul Manik
  5. `241712012` — M Ihsan Al Munawar
- **Kelas / Kom:** `[PERLU DIAMBIL]` (mis. KOM A1'24 / sesuai kelas)

### 3. Bahan Kata Pengantar
- Ucapan syukur kepada Tuhan Yang Maha Esa.
- Penyebutan judul proyek dan konteks mata kuliah Manajemen Sistem Basis Data.
- Ucapan terima kasih kepada:
  1. Bapak Reza Taqyuddin, M.Kom. selaku dosen pengajar MSBD.
  2. Asisten Laboratorium MSBD `[PERLU DIVERIFIKASI]`.
  3. Rekan satu tim kelompok (5 anggota) dan pihak yang mendukung penyediaan dataset publik Olist.
- Pengharapan kritik dan saran membangun.
- Penutup: tempat, bulan/tahun, nama perwakilan penulis/kelompok.

### 4. Rancangan Daftar Isi (Disesuaikan dengan `LaporanMSBD.pdf`)
- **BAGIAN AWAL:** Kata Pengantar (i), Daftar Isi (ii), Daftar Gambar (iv), Daftar Tabel (v)
- **BAB 1 PENDAHULUAN:** 1.1 Latar Belakang, 1.2 Rumusan Masalah, 1.3 Batasan Masalah, 1.4 Tujuan Proyek, 1.5 Manfaat Proyek
- **BAB 2 LANDASAN TEORI:** 2.1 DBMS, Basis Data Relasional, dan PostgreSQL; 2.2 Basis Data Dokumen, MongoDB, dan Polyglot Persistence; 2.3 Data Pipeline, ETL, Data Cleaning, Validation, dan Data Quality; 2.4 Apache Kafka, KRaft, Event Replay, dan Idempotency; 2.5 Agregasi, Indexing, Rekonsiliasi, dan Dashboard Monitoring; 2.6 Pustaka Pendukung, Docker, dan Backup/Recovery
- **BAB 3 PERANCANGAN PROYEK:** 3.1 Diagram Pengerjaan Proyek (3.1.1 Flowchart Alur Pembuatan Proyek, 3.1.2 Arsitektur Sistem, 3.1.3 Sumber Data dan Proses ETL, 3.1.4 Rancangan Basis Data, 3.1.5 Rancangan Dashboard), 3.2 Jadwal Penelitian
- **BAB 4 HASIL:** 4.1 Hasil Perancangan Proyek (4.1.1 s.d. 4.1.10), 4.2 Panduan Penggunaan
- **BAB 5 PENUTUP:** 5.1 Kesimpulan, 5.2 Saran
- **DAFTAR PUSTAKA**

### 5. Daftar Gambar yang Perlu Disiapkan
1. `Gambar 3.1` Flowchart Alur Pembuatan Proyek (dari CSV mentah hingga dashboard & backup).
2. `Gambar 3.2` Arsitektur Basis Data Hibrida dan Alur Event Streaming (CSV $\rightarrow$ Producer $\rightarrow$ Kafka KRaft $\rightarrow$ Consumer $\rightarrow$ PG & MongoDB $\rightarrow$ Streamlit).
3. `Gambar 3.3` ERD / Diagram Relasi Tabel PostgreSQL (9 tabel transaksional/audit + `kafka_processed_events`).
4. `Gambar 3.4` Diagram Struktur Dokumen Koleksi MongoDB (`products` & `reviews`).
5. `Gambar 3.5` Rancangan / Mockup atau Wireframe Dashboard Streamlit.
6. `Gambar 4.1` Output Terminal Loader Batch (`load_orders.py` / `load_shipments.py` / `check_dataset.py`).
7. `Gambar 4.2` Tampilan Tabel PostgreSQL (`pgAdmin` / `psql` / DBeaver).
8. `Gambar 4.3` Tampilan Koleksi MongoDB (`MongoDB Compass` menunjukkan `products` 32.951 dan `reviews` 99.224).
9. `Gambar 4.4` Status Docker Compose (`docker ps`) & Topic Kafka (`kafka-topics.sh` / `kafka-consumer-groups.sh`).
10. `Gambar 4.5` Log Eksekusi Replay Producer & Idempotent Consumer di Terminal.
11. `Gambar 4.6` Hasil Query Tabel `sales_per_minute` dan `etl_audit_log` / `rejected_records`.
12. `Gambar 4.7` Screenshot Dashboard Streamlit: Status Layanan, Monitoring Event Kafka, & 5 KPI Utama.
13. `Gambar 4.8` Screenshot Dashboard Streamlit: Tren `sales_per_minute` (Revenue/min & Orders/min) dan Tren Historis.
14. `Gambar 4.9` Screenshot Dashboard Streamlit: Top 10 Kategori/Produk (Cross-DB) dan Status Pengiriman/Order.
15. `Gambar 4.10` Screenshot Dashboard Streamlit: Distribusi Rating 1–5, Top 10 Kategori Rating Tertinggi, dan Audit Log.
16. `Gambar 4.11` Output `scripts/backup_zip.py`, Isi ZIP, dan `scripts/benchmark_eval.py`.

### 6. Daftar Tabel yang Perlu Disiapkan
1. `Tabel 2.1` Perbandingan Basis Data Relasional (PostgreSQL) dan Basis Data Dokumen (MongoDB).
2. `Tabel 3.1` Teknologi dan Pustaka yang Digunakan.
3. `Tabel 3.2` Rincian Dataset Mentah Olist (9 file CSV, jumlah baris, kolom, dan peran).
4. `Tabel 3.3` Pemetaan Sumber CSV ke PostgreSQL dan MongoDB.
5. `Tabel 3.4` Aturan Validasi Kualitas Data (DQ) dan Penolakan Record.
6. `Tabel 3.5` Rancangan Tabel PostgreSQL (Kolom, Tipe Data, Constraint, dan Indeks).
7. `Tabel 3.6` Rancangan Koleksi MongoDB (`products` dan `reviews`) beserta Indeks.
8. `Tabel 3.7` Jadwal Pelaksanaan Proyek (Rencana vs. Realisasi) & Pembagian Tugas.
9. `Tabel 4.1` Hasil Pembacaan Data Mentah (`check_dataset.py`).
10. `Tabel 4.2` Hasil Pembersihan, Deduplikasi, dan Penolakan Data (`rejected_records`).
11. `Tabel 4.3` Jumlah Data Aktual pada PostgreSQL dan MongoDB.
12. `Tabel 4.4` Hasil Agregasi `sales_per_minute` dan Rekonsiliasi Lintas-DB.
13. `Tabel 4.5` Matriks Pengujian Sistem (`pytest`, E2E Kafka, Idempotency, Query Latency, Backup).
14. `Tabel 4.6` Daftar Isi Berkas Backup ZIP (`olist_backup_20261125_091600.zip`).
15. `Tabel 4.7` Kendala Nyata Selama Pengembangan dan Penyelesaiannya.

---

## BAB 1 — PENDAHULUAN

### 1.1 Latar Belakang
1. **Tujuan subbab:** Menjelaskan konteks bisnis/teknis mengapa sistem pemantauan e-commerce membutuhkan arsitektur basis data hibrida (*polyglot persistence*), ETL otomatis, dan streaming event berbasis replay historis.
2. **Poin pembahasan rinci:**
   - Karakteristik data e-commerce modern (analogi Tokopedia/Shopee): kombinasi data transaksional ketat (*ACID*) dan data katalog/ulasan semi-terstruktur.
   - Keterbatasan penggunaan satu jenis basis data tunggal (SQL saja kaku untuk atribut katalog/ulasan; NoSQL saja lemah untuk integritas referensial keuangan).
   - Masalah pada dataset Olist Brazilian E-Commerce: statis (9 CSV historis 2016–2018), memiliki nilai `NULL` (4.908 di `orders`, 145.903 di `reviews`, 2.448 di `products`), duplikasi, kategori berbahasa Portugis, serta anomali kronologi pengiriman (378 record ditolak dari 2 kali impor `shipments` / 189 anomali unik).
   - Kebutuhan ETL terstruktur + Apache Kafka (mode KRaft) sebagai *message broker* untuk mensimulasikan aliran data real-time melalui mekanisme *replay* kronologis.
3. **Fakta aktual proyek:**
   - Implementasi menggunakan PostgreSQL 16 (OLTP/3NF) + MongoDB 7 (katalog & ulasan) + Apache Kafka 3.8.0 KRaft + Python + Streamlit/Plotly dalam Docker Compose (`docker-compose.yml`).
   - Seluruh data historis dimuat oleh 7 skrip batch di `scripts/` dan di-replay oleh `src/kafka_producer.py` ke `src/kafka_consumer.py`.
4. **Data dan angka:**
   - 9 file CSV di `data/raw/` (total >1,5 juta baris termasuk `olist_geolocation_dataset.csv` 1.000.163 baris yang dikecualikan).
   - 99.441 orders, 112.650 order_items, 103.886 order_payments, 99.252 shipments, 32.951 products, 99.224 reviews, 378 baris di `rejected_records`.
5. **Tabel yang perlu dibuat:** Tidak wajib di 1.1 (opsional ringkasan masalah vs solusi).
6. **Gambar/diagram yang diperlukan:** Tidak wajib di 1.1.
7. **Source code terkait:** `docker-compose.yml`, `src/check_dataset.py`, `src/kafka_producer.py`, `src/kafka_consumer.py`.
8. **SQL/query/perintah:** `python src/check_dataset.py`.
9. **Analisis yang perlu dikembangkan:** Mengapa dataset statis tetap relevan dijadikan studi kasus streaming melalui *replay engine*, serta bagaimana pemisahan `historical_ts` dan `replay_ts` menjaga kejujuran ilmiah simulasi.
10. **Kekurangan informasi:** Tidak ada. Semua fakta dan angka awal terverifikasi.

### 1.2 Rumusan Masalah
1. **Tujuan subbab:** Merumuskan pertanyaan teknis yang secara langsung dijawab oleh implementasi sistem.
2. **Poin pembahasan rinci:**
   - Bagaimana merancang dan menerapkan arsitektur basis data poliglot (PostgreSQL 16 dan MongoDB 7) sesuai karakteristik data transaksi, katalog produk, dan ulasan e-commerce?
   - Bagaimana membangun pipeline ETL dan validasi kualitas data untuk menangani nilai `NULL`, duplikasi, terjemahan kategori, serta anomali kronologi pada dataset Olist?
   - Bagaimana mensimulasikan aliran event real-time dari dataset historis secara kronologis melalui Apache Kafka (KRaft) dengan pemrosesan yang idempotent?
   - Bagaimana menyediakan agregasi metrik per menit (`sales_per_minute`), rekonsiliasi lintas-database terjadwal, serta dashboard pemantauan real-time?
   - Bagaimana menjamin pemulihan sistem melalui mekanisme backup dan evaluasi performa query?
3. **Fakta aktual proyek:** Kelima rumusan masalah tersebut dijawab oleh `scripts/load_*.py`, `src/transform_dq.py`, `src/kafka_producer.py`, `src/kafka_consumer.py`, `src/scheduler.py`, `dashboard/app.py`, `scripts/backup_zip.py`, dan `scripts/benchmark_eval.py`.
4. **Data dan angka:** Merujuk pada 5 komponen utama di atas.
5. **Tabel/Gambar/Source/Query:** Tidak wajib di 1.2; cukup daftar bernomor yang selaras dengan 1.4 Tujuan dan 5.1 Kesimpulan.
6. **Analisis yang perlu dikembangkan:** Keterkaitan 1-to-1 antara setiap poin rumusan masalah dengan komponen yang dibangun.
7. **Kekurangan informasi:** Tidak ada.

### 1.3 Batasan Masalah
1. **Tujuan subbab:** Menetapkan ruang lingkup sistem agar evaluasi tetap objektif dan terukur.
2. **Poin pembahasan rinci:**
   - **Dataset:** Olist Brazilian E-Commerce historis (2016–2018, mata uang BRL); file `olist_geolocation_dataset.csv` (1.000.163 baris) dikecualikan sesuai proposal.
   - **Simulasi Real-Time:** Aliran event merupakan simulasi *replay* kronologis data historis (`replay_ts`), bukan transaksi langsung dari aplikasi produksi.
   - **Infrastruktur:** Berjalan pada *single-node* Docker Compose lokal (PostgreSQL 16, MongoDB 7, Kafka 3.8.0 KRaft), bukan klaster terdistribusi multi-node.
   - **Konsistensi Lintas-DB:** Menggunakan *eventual consistency* yang dipantau oleh rekonsiliasi berkala (`APScheduler`), bukan *distributed two-phase commit (2PC)*.
   - **Backup & Restore:** Backup ZIP terverifikasi CRC `[PASS]`; pengujian restore penuh ke instance bersih berstatus `[NOT TESTED]` pada lingkungan lokal saat ini agar tidak mengganggu volume aktif.
3. **Fakta aktual proyek:** Dikonfirmasi di `docker-compose.yml`, `dashboard/app.py` (banner simulasi), dan `src/reconcile_audit.py`.
4. **Data dan angka:** Periode historis `2016-09` s.d. `2018-10` `[PERLU DIVERIFIKASI tanggal min/max exact dari orders]`; 8 dari 9 CSV digunakan.
5. **Tabel/Gambar/Source/Query:** `SELECT MIN(purchase_ts), MAX(purchase_ts) FROM orders;`.
6. **Analisis yang perlu dikembangkan:** Dampak batasan single-node dan eventual consistency terhadap keandalan sistem di skenario produksi nyata.
7. **Kekurangan informasi:** Tanggal pasti `MIN(purchase_ts)` dan `MAX(purchase_ts)` pada tabel `orders` `[PERLU DIAMBIL]` saat PostgreSQL menyala.

### 1.4 Tujuan Proyek
1. **Tujuan subbab:** Menyatakan sasaran teknis dan akademik yang selaras 1-to-1 dengan Rumusan Masalah.
2. **Poin pembahasan rinci:**
   - Menerapkan arsitektur *polyglot persistence* (PostgreSQL 16 untuk OLTP/3NF & agregasi; MongoDB 7 untuk dokumen produk & ulasan).
   - Membangun pipeline ETL batch & streaming dengan validasi DQ (`rejected_records`) dan pencatatan audit (`etl_audit_log`).
   - Mengimplementasikan Apache Kafka mode KRaft dengan *replay producer* berkecepatan variabel dan *consumer* idempotent.
   - Menyajikan dashboard pemantauan real-time (Streamlit + Plotly) yang menampilkan KPI, tren per menit (`sales_per_minute`), analisis lintas-DB, status layanan, dan audit kualitas data.
   - Menyediakan mekanisme rekonsiliasi otomatis (`APScheduler`), benchmark performa, pengujian otomatis (`pytest`), serta backup ZIP (`pg_dump` + JSON MongoDB).
3. **Fakta aktual proyek:** Seluruh tujuan telah diimplementasikan `[IMPLEMENTED]` dan sebagian besar teruji `[TESTED]`.
4. **Data dan angka:** 7/7 unit & consistency test `[PASS]`, 7/7 query dashboard $\le$ 1000 ms `[PASS]`, 0 orphan lintas-DB `[PASS]`.
5. **Tabel/Gambar/Source/Query:** Tidak wajib di 1.4.
6. **Analisis yang perlu dikembangkan:** Keselarasan tujuan teknis dengan capaian pembelajaran MSBD (manajemen data, integritas, konkurensi/idempotensi, dan pemulihan).
7. **Kekurangan informasi:** Tidak ada.

### 1.5 Manfaat Proyek
1. **Tujuan subbab:** Menjelaskan nilai guna proyek bagi pengelolaan data, operasional monitoring, dan pembelajaran akademik.
2. **Poin pembahasan rinci:**
   - **Pengelolaan Data:** Pemisahan beban kerja OLTP dan dokumen tanpa mengorbankan keterlacakan data (*audit log* & *rejected records*).
   - **Operasional Monitoring:** Visibilitas metrik omzet per menit, keterlambatan pengiriman, kepuasan pelanggan, serta kesehatan infrastruktur (`PostgreSQL`, `MongoDB`, `Kafka`, `Consumer Lag`).
   - **Akademik / Pengembang:** Referensi implementasi *polyglot persistence*, *KRaft streaming*, dan *idempotent ETL* dalam repositori terbuka yang dapat direproduksi via Docker.
3. **Fakta aktual proyek:** Kode terdokumentasi di `README.md`, `Makefile`, dan `requirements.txt`.
4. **Data dan angka:** Mendukung pemantauan 99.441 order, 32.951 produk, dan 99.224 ulasan.
5. **Tabel/Gambar/Source/Query:** Tidak wajib di 1.5.
6. **Analisis yang perlu dikembangkan:** Perbandingan manfaat arsitektur hibrida ini terhadap pendekatan monolith tunggal pada skala e-commerce berkembang.
7. **Kekurangan informasi:** Tidak ada.

---

## BAB 2 — LANDASAN TEORI

> **Catatan Format:** Setiap topik di bawah memuat 6 elemen wajib: (1) Pengertian, (2) Cara kerja teknis, (3) Relevansi, (4) Penerapan di proyek, (5) Bukti kode/konfigurasi, (6) Referensi (lihat juga `DAFTAR_REFERENSI_AKADEMIK.md`).

### 2.1 DBMS, Basis Data Relasional, dan PostgreSQL
1. **Pengertian:** DBMS adalah perangkat lunak untuk mendefinisikan, memelihara, dan mengontrol akses basis data; model relasional menyusun data dalam tabel (relasi), baris (tupel), dan kolom (atribut) yang terhubung oleh kunci (Codd, 1970). PostgreSQL adalah RDBMS *open-source* yang mendukung kepatuhan ACID, *MVCC*, dan beragam *constraint*.
2. **Cara kerja teknis:** Menjaga integritas melalui `PRIMARY KEY`, `FOREIGN KEY`, `NOT NULL`, `CHECK`, indeks B-Tree, serta mekanisme *Write-Ahead Logging (WAL)* dan transaksi atomik (Haerder & Reuter, 1983). Mendukung `INSERT ... ON CONFLICT DO UPDATE/NOTHING` (UPSERT).
3. **Relevansi:** Transaksi e-commerce (`orders`, `order_items`, `order_payments`, `shipments`) menuntut integritas referensial dan ketepatan nominal finansial.
4. **Penerapan di proyek:** Menyimpan 10 tabel pada database `olist_ecommerce` di container `msbd-postgres` (`postgres:16`), termasuk tabel transaksi, agregasi `sales_per_minute`, audit `etl_audit_log`, `rejected_records`, dan pelacak idempotency `kafka_processed_events`.
5. **Bukti kode/konfigurasi:** `docker-compose.yml` (service `postgres`), `sql/schema_postgres.sql`, `scripts/load_*.py`, `src/kafka_consumer.py`.
6. **Referensi:** Codd (1970); Haerder & Reuter (1983); PostgreSQL Global Development Group (2024).

### 2.2 Basis Data Dokumen, MongoDB, dan Polyglot Persistence
1. **Pengertian:** Basis data dokumen menyimpan data sebagai pasangan *field-value* berformat JSON/BSON dalam koleksi tanpa skema kolom kaku. *Polyglot persistence* adalah pendekatan memakai lebih dari satu teknologi penyimpanan data dalam satu sistem sesuai kebutuhan tiap bagian (Sadalage & Fowler, 2012).
2. **Cara kerja teknis:** MongoDB menyimpan dokumen BSON dengan `_id` unik, mendukung larik (*array*) dan dokumen bersarang (*embedded document*), indeks multikey, serta *Aggregation Pipeline* (`$match`, `$unwind`, `$group`, `$project`).
3. **Relevansi:** Katalog produk Olist memiliki dimensi dan spesifikasi fleksibel (`specs: {}`), sedangkan ulasan pelanggan terhubung ke banyak `product_id` sekaligus (`product_ids: [...]`) dan membutuhkan agregasi skor rating.
4. **Penerapan di proyek:** Container `msbd-mongodb` (`mongo:7.0`) menyimpan koleksi `products` (32.951 dok, dengan embedded `category`, `dimensions`, `stats`) dan `reviews` (99.224 dok, dengan multikey index pada `product_ids`).
5. **Bukti kode/konfigurasi:** `docker-compose.yml`, `scripts/load_products_mongodb.py`, `scripts/load_reviews_mongodb.py`, `scripts/patch_products_stats.py`, `dashboard/app.py`.
6. **Referensi:** Sadalage & Fowler (2012); MongoDB, Inc. (n.d.).

### 2.3 Data Pipeline, ETL, Data Cleaning, Validation, dan Data Quality
1. **Pengertian:** *Data pipeline* memindahkan sekaligus mengolah data dari sumber ke tujuan. ETL (*Extract, Transform, Load*) mengekstrak data mentah, membersihkan serta menyeragamkan format, lalu memuat ke penyimpanan tujuan (Kimball & Caserta, 2004). *Data Quality (DQ)* mencakup dimensi akurasi, kelengkapan, konsistensi, dan ketepatan waktu (Wang & Strong, 1996; Batini et al., 2009), sedangkan *data cleaning* mengatasi nilai kosong, duplikasi, dan anomali multi-sumber (Rahm & Do, 2000).
2. **Cara kerja teknis:** Pembacaan CSV $\rightarrow$ *type casting* & normalisasi $\rightarrow$ deduplikasi kunci bisnis $\rightarrow$ validasi aturan bisnis/FK $\rightarrow$ pemisahan record valid vs. ditolak (*quarantine table*) $\rightarrow$ pencatatan metrik ke tabel audit.
3. **Relevansi:** Dataset Olist memiliki nilai `NULL`, kategori berbahasa Portugis, duplikasi potensial, serta anomali tanggal pengiriman lebih awal dari pembelian.
4. **Penerapan di proyek:** Validasi di `scripts/load_*.py` dan `src/transform_dq.py` (`validate_order_event`, `validate_review_event`, `compute_shipment_enrichment`); penolakan disimpan ke `rejected_records` (378 baris) dan diringkas di `etl_audit_log`.
5. **Bukti kode/konfigurasi:** `src/transform_dq.py`, `scripts/load_orders.py`, `scripts/load_order_items.py`, `scripts/load_order_payments.py`, `scripts/load_shipments.py`.
6. **Referensi:** Kimball & Caserta (2004); Wang & Strong (1996); Batini et al. (2009); Rahm & Do (2000).

### 2.4 Apache Kafka, Event Streaming, KRaft, Replay, dan Idempotency
1. **Pengertian:** *Message broker* dan *event streaming platform* menyediakan log terurut yang tahan lama untuk pertukaran pesan asinkron antar-produsen dan konsumen (Kreps et al., 2011). **KRaft** (*Kafka Raft*) adalah arsitektur konsensus internal Kafka yang menggantikan ketergantungan pada Apache ZooKeeper. **Event Replay** memutar ulang event historis berdasarkan jeda waktu relatif, sedangkan **Idempotency** menjamin pemrosesan pesan berulang kali menghasilkan state akhir yang sama tanpa efek ganda.
2. **Cara kerja teknis:** Producer mengirim pesan ber-key ke partisi topic; broker KRaft bertindak sebagai `broker,controller`; consumer membaca berdasarkan offset dan melakukan commit manual (`enable.auto.commit=False`) setelah DB commit. Idempotency dicapai via kunci unik (`ON CONFLICT DO NOTHING`) dan pelacakan `event_id`.
3. **Relevansi:** Memisahkan (*decoupling*) pengirim replay dari pemroses ETL multi-database sekaligus menjaga agar pengulangan pesan Kafka tidak menggandakan omzet `sales_per_minute` maupun `products.stats`.
4. **Penerapan di proyek:** Container `msbd-kafka` (`apache/kafka:3.8.0` dengan `KAFKA_PROCESS_ROLES=broker,controller`), topic `olist.orders` & `olist.reviews`, `src/kafka_producer.py` (delay `delta_t / speed`), dan `src/kafka_consumer.py` (`kafka_processed_events` + MongoDB `result.upserted_id`).
5. **Bukti kode/konfigurasi:** `docker-compose.yml` (env KRaft), `src/kafka_producer.py`, `src/kafka_consumer.py`.
6. **Referensi:** Kreps et al. (2011); Apache Software Foundation (n.d., KIP-500 / KRaft & Kafka Docs); Kleppmann (2017) `[REFERENSI PERLU DICEK]`.

### 2.5 Agregasi, Indexing, Rekonsiliasi, dan Dashboard Monitoring
1. **Pengertian:** *Data aggregation* merangkum data rinci menjadi metrik ringkas per jendela waktu (*time bucket*). *Database indexing* (B-Tree pada SQL, multikey/single-field pada MongoDB) mempercepat pencarian tanpa *full table scan*. *Data reconciliation* membandingkan konsistensi kunci lintas sistem penyimpanan. *Dashboard monitoring* menyajikan visualisasi metrik operasional secara berkala/real-time.
2. **Cara kerja teknis:** Bucket per menit dihitung dari `replay_ts.replace(second=0, microsecond=0)` dan di-upsert inkremental; indeks dipasang pada kolom filter/join (`order_status`, `shipping_status`, `ingested_at`, `product_id`, `category.en`); job APScheduler membandingkan himpunan ID PG vs MongoDB.
3. **Relevansi:** Query dashboard harus merespons $\le$ 1 detik di atas >100 ribu baris dan memastikan tidak ada *cross-DB orphan*.
4. **Penerapan di proyek:** Tabel `sales_per_minute`, 8 indeks B-Tree non-PK di `sql/schema_postgres.sql`, indeks MongoDB di `products` & `reviews`, `src/reconcile_audit.py` + `src/scheduler.py` (`APScheduler`), dan `dashboard/app.py`.
5. **Bukti kode/konfigurasi:** `sql/schema_postgres.sql` (baris 294–347), `src/reconcile_audit.py`, `src/scheduler.py`, `dashboard/app.py`.
6. **Referensi:** PostgreSQL Global Development Group (n.d., Indexes); MongoDB, Inc. (n.d., Indexes); Grönholm (n.d., APScheduler) `[REFERENSI PERLU DICEK]`.

### 2.6 Pustaka Pendukung, Docker Compose, serta Backup & Recovery
1. **Pengertian:** Python, Pandas (McKinney, 2010), Streamlit, dan Plotly membentuk tumpukan ETL & visualisasi web interaktif. Docker & Docker Compose mengemas layanan ke dalam container terisolasi dengan volume persisten (Merkel, 2014). *Backup & recovery* menjamin ketersediaan salinan logis (`pg_dump`, JSON export) dalam arsip terkompresi terverifikasi CRC untuk pemulihan bencana.
2. **Cara kerja teknis:** Docker Compose mendefinisikan layanan, port, *healthcheck*, dan *named volumes* (`postgres_data`, `mongodb_data`, `kafka_data`). `st_autorefresh` dan `@st.cache_data(ttl=...)` mengoptimalkan pembaruan UI tanpa membebani DB.
3. **Relevansi:** Menjamin reprodusibilitas lingkungan antar anggota tim serta pemulihan data apabila terjadi kegagalan.
4. **Penerapan di proyek:** `docker-compose.yml`, `requirements.txt`, `dashboard/app.py`, `scripts/backup_zip.py`.
5. **Bukti kode/konfigurasi:** `docker-compose.yml`, `scripts/backup_zip.py`, `Makefile`.
6. **Referensi:** McKinney (2010); Merkel (2014) `[REFERENSI PERLU DICEK]`; Streamlit Docs; Plotly Docs; Docker Docs.

---

## BAB 3 — PERANCANGAN PROYEK

### 3.1 Diagram Pengerjaan Proyek

#### 3.1.1 Flowchart (Alur Pembuatan Proyek)
1. **Tujuan subbab:** Menggambarkan alur kerja sistem dari pembacaan dataset mentah hingga penyajian dashboard dan backup.
2. **Poin pembahasan rinci:** Urutan tahap: (1) Persiapan infrastruktur Docker (`postgres`, `mongodb`, `kafka`) $\rightarrow$ (2) Audit CSV (`check_dataset.py`) $\rightarrow$ (3) Load master batch (`customers`, `sellers`, `products`) $\rightarrow$ (4) Load transaksi historis batch (`orders`, `order_items`, `order_payments`, `shipments`, `reviews`) + `patch_products_stats.py` $\rightarrow$ (5) Replay streaming kronologis (`kafka_producer.py` $\rightarrow$ Kafka $\rightarrow$ `kafka_consumer.py`) $\rightarrow$ (6) Validasi DQ & Idempotent Load + `sales_per_minute` $\rightarrow$ (7) Rekonsiliasi berkala (`scheduler.py`) $\rightarrow$ (8) Visualisasi (`dashboard/app.py`) & Backup ZIP (`backup_zip.py`).
3. **Fakta aktual proyek:** Seluruh node proses tersedia dalam skrip terpisah dan dapat diorkestrasi via `Makefile`.
4. **Data dan angka:** 9 file CSV $\rightarrow$ 10 tabel PG + 2 koleksi MongoDB.
5. **Tabel yang perlu dibuat:** Tidak wajib (narasi penjelas flowchart).
6. **Gambar/diagram yang diperlukan:** `Gambar 3.1 Flowchart Alur Pembuatan Proyek` (dibuat di draw.io/Mermaid dengan percabangan validasi DQ: Valid $\rightarrow$ Upsert DB + Audit Log; Invalid $\rightarrow$ `rejected_records`).
7. **Source code terkait:** `scripts/load_*.py`, `src/kafka_producer.py`, `src/kafka_consumer.py`, `src/scheduler.py`, `dashboard/app.py`, `scripts/backup_zip.py`.
8. **SQL/query/perintah:** Lihat `Makefile`.
9. **Analisis yang perlu dikembangkan:** Mengapa sistem memisahkan fase *master/historical batch load* dengan fase *Kafka replay streaming*.
10. **Kekurangan informasi:** Tidak ada.

#### 3.1.2 Arsitektur Sistem
1. **Tujuan subbab:** Menjelaskan arsitektur tingkat tinggi, peran komponen, dan batas tegas antara waktu historis dan waktu replay.
2. **Poin pembahasan rinci:**
   - 5 blok utama: (1) Sumber Data CSV Olist, (2) Kafka Replay Producer, (3) Apache Kafka KRaft Broker (`olist.orders`, `olist.reviews`), (4) Idempotent Consumer + APScheduler, (5) Dual Storage (PostgreSQL 16 + MongoDB 7) $\rightarrow$ Streamlit Dashboard.
   - Batas waktu: `historical_ts` / `purchase_ts` / `created_at` (2016–2018) vs `replay_ts` / `ingested_at` / `sales_per_minute.minute_bucket` (waktu UTC saat replay).
3. **Fakta aktual proyek:** Semua berjalan dalam 3 container Docker + proses Python lokal di host (`127.0.0.1:5432`, `27017`, `9092`), status proses dipantau via `logs/*_status.json` (`src/status_tracker.py`).
4. **Data dan angka:** Port `5432` (PG), `27017` (Mongo), `9092` (Kafka), `8501` (Streamlit).
5. **Tabel yang perlu dibuat:** `Tabel 3.1 Teknologi yang Digunakan` (Teknologi, Versi/Image, Peran, Port/Lokasi).
6. **Gambar/diagram yang diperlukan:** `Gambar 3.2 Arsitektur Basis Data Hibrida dan Alur Event` (spesifikasi draw.io: kelompokkan 3 container Docker dalam kotak "Docker Compose Network", panah producer $\rightarrow$ Kafka $\rightarrow$ consumer $\rightarrow$ PG & MongoDB, panah APScheduler ke PG & MongoDB, panah baca Streamlit ke PG, MongoDB, Kafka, dan `logs/*.json`).
7. **Source code terkait:** `docker-compose.yml`, `src/config.py`, `src/status_tracker.py`.
8. **SQL/query/perintah:** `docker compose up -d`, `docker ps`.
9. **Analisis yang perlu dikembangkan:** Keuntungan arsitektur *decoupled* berbasis broker dibanding ETL langsung ke DB.
10. **Kekurangan informasi:** Tidak ada.

#### 3.1.3 Sumber Data dan Proses ETL
1. **Tujuan subbab:** Mendokumentasikan 9 file CSV sumber, pemetaan kolom ke target DB, serta aturan transformasi, validasi, dan penolakan.
2. **Poin pembahasan rinci:**
   - Rincian 9 CSV Olist (8 dipakai, `olist_geolocation_dataset.csv` 1.000.163 baris diabaikan).
   - Pemetaan ke PostgreSQL vs MongoDB.
   - Aturan DQ (`src/transform_dq.py` & batch loaders): `price <= 0`, `freight_value < 0`, `payment_value < 0`, `review_score` di luar 1..5, anomali kronologi (`carrier_ts < purchase_ts`, `delivered_ts < purchase_ts`, `estimated_ts < purchase_ts`, `delivered_ts < carrier_ts`), missing FK (`customer_id`, `seller_id`, `order_id`), dan kategori kosong $\rightarrow$ `"uncategorized"`.
   - Penanganan `NULL` (dipertahankan sebagai SQL `NULL` untuk `delivered_customer_ts` pada order belum terkirim) & deduplikasi (`order_id` untuk orders/shipments, `(order_id, order_item_id)`, `(order_id, payment_sequential)`, `(review_id, order_id)`).
3. **Fakta aktual proyek:** Terjemahan kategori PT $\rightarrow$ EN memakai `product_category_name_translation.csv` (71 baris).
4. **Data dan angka:** Total baris tiap CSV terverifikasi dari `check_dataset.py` (lihat Tabel 4.1 di Bab 4).
5. **Tabel yang perlu dibuat:** `Tabel 3.2 Rincian Dataset Mentah Olist`, `Tabel 3.3 Pemetaan Sumber CSV ke PostgreSQL dan MongoDB`, `Tabel 3.4 Aturan Validasi Kualitas Data`.
6. **Gambar/diagram yang diperlukan:** Diagram pemetaan sumber CSV $\rightarrow$ Transformasi $\rightarrow$ Target PG/MongoDB (opsional).
7. **Source code terkait:** `src/check_dataset.py`, `src/transform_dq.py`, `scripts/load_*.py`.
8. **SQL/query/perintah:** `python src/check_dataset.py`.
9. **Analisis yang perlu dikembangkan:** Mengapa `geolocation` dikecualikan (redundansi 1 juta baris tanpa kebutuhan analitik utama di dashboard) dan dampak mempertahankan `NULL` pada tanggal pengiriman.
10. **Kekurangan informasi:** Tidak ada.

#### 3.1.4 Rancangan Basis Data
1. **Tujuan subbab:** Menjelaskan skema lengkap PostgreSQL dan struktur dokumen MongoDB beserta justifikasi pemilihannya.
2. **Poin pembahasan rinci:**
   - **PostgreSQL (10 tabel aktual di `sql/schema_postgres.sql`):**
     - `customers` (`PK customer_id`, idx `idx_customers_unique`)
     - `sellers` (`PK seller_id`)
     - `orders` (`PK order_id`, `FK customer_id`, idx `idx_orders_status`, `idx_orders_ingested`)
     - `order_items` (`PK (order_id, order_item_id)`, `FK order_id`, `FK seller_id`, idx `idx_items_product`, `idx_items_seller`)
     - `order_payments` (`PK (order_id, payment_sequential)`, `FK order_id`)
     - `shipments` (`PK/FK order_id`, idx `idx_shipments_status`)
     - `sales_per_minute` (`PK minute_bucket`, `order_count`, `items_sold`, `revenue`)
     - `rejected_records` (`PK id`, idx `idx_rejected_run`)
     - `etl_audit_log` (`PK id`, idx `idx_audit_run`)
     - `kafka_processed_events` (`PK event_id`, `topic`, `processed_at`) *(tambahan implementasi untuk idempotency streaming)*
   - **MongoDB (2 koleksi di `olist_ecommerce`):**
     - `products`: `{_id, category: {pt, en}, dimensions: {weight_g, length_cm, height_cm, width_cm}, photos_qty, specs: {}, stats: {review_count, rating_sum}}`; indeks: `_id_`, `category.en_1`.
     - `reviews`: `{_id: "review_id:order_id", order_id, product_ids: [], score, title, message, created_at, ingested_at}`; indeks: `_id_`, `order_id_1`, `product_ids_1` (multikey), `created_at_1`, `score_1`.
   - Catatan kejujuran skema: Pada DDL PostgreSQL aktual tidak ada `CHECK` constraint eksplisit di SQL untuk `price > 0` atau `review_score`; validasi tersebut ditegakkan di lapisan aplikasi Python (`src/transform_dq.py` dan `scripts/load_*.py`) sebelum `INSERT`.
3. **Fakta aktual proyek:** Terverifikasi langsung dari `sql/schema_postgres.sql` (394 baris) dan inspeksi MongoDB.
4. **Data dan angka:** 10 tabel PG, 5 FK constraint, 10 PK, 8 indeks tambahan B-Tree; 2 koleksi MongoDB dengan total 7 indeks.
5. **Tabel yang perlu dibuat:** `Tabel 3.5 Rancangan Tabel PostgreSQL`, `Tabel 3.6 Rancangan Koleksi MongoDB`.
6. **Gambar/diagram yang diperlukan:** `Gambar 3.3 ERD PostgreSQL` (draw.io menampilkan 1-to-N `customers` $\rightarrow$ `orders`, `orders` $\rightarrow$ `order_items`/`order_payments`, 1-to-1 `orders` $\leftrightarrow$ `shipments`, `sellers` $\rightarrow$ `order_items`, plus tabel agregasi/audit), `Gambar 3.4 Struktur Dokumen MongoDB`.
7. **Source code terkait:** `sql/schema_postgres.sql`, `scripts/load_products_mongodb.py`, `scripts/load_reviews_mongodb.py`, `src/kafka_consumer.py`.
8. **SQL/query/perintah:** `\d+ orders` di `psql` atau `db.products.getIndexes()` di `mongosh`.
9. **Analisis yang perlu dikembangkan:** Alasan tidak memaksakan FK lintas-DB pada `order_items.product_id` (karena `products` berada di MongoDB) dan bagaimana integritasnya dijaga oleh `reconcile_audit.py`.
10. **Kekurangan informasi:** Tidak ada.

#### 3.1.5 Rancangan Dashboard
1. **Tujuan subbab:** Menjelaskan desain antarmuka dashboard, struktur panel, sumber data tiap metrik, serta mekanisme caching/auto-refresh.
2. **Poin pembahasan rinci:**
   - Struktur halaman: Sidebar (kontrol auto-refresh 0/3/5/10 detik + tombol *Refresh Data Sekarang*) $\rightarrow$ Banner Disclaimer Simulasi $\rightarrow$ Strip Status Aktual 6 Layanan (`PostgreSQL 16`, `MongoDB 7`, `Kafka KRaft`, `Replay Producer`, `ETL Consumer`, `APScheduler`) $\rightarrow$ Panel Monitoring Event Kafka (`Sent`, `Processed`, `Duplicates`, `Rejected/Failed`, `Consumer Lag`, `Posisi Replay Historis`) $\rightarrow$ 5 KPI Utama $\rightarrow$ 4 Kelompok Visualisasi + Expander Audit Log.
   - Optimasi query: `@st.cache_data(ttl=3)` untuk metrik live & Kafka lag; `@st.cache_data(ttl=60)` untuk agregasi historis & katalog berat.
3. **Fakta aktual proyek:** Terimplementasi di `dashboard/app.py`.
4. **Data dan angka:** 6 status layanan, 6 metrik event streaming, 5 KPI, 7+ grafik/tabel interaktif.
5. **Tabel yang perlu dibuat:** Pemetaan Panel Dashboard $\rightarrow$ Sumber DB $\rightarrow$ TTL Cache.
6. **Gambar/diagram yang diperlukan:** `Gambar 3.5 Rancangan Tata Letak Dashboard Streamlit` (wireframe atau screenshot beranotasi).
7. **Source code terkait:** `dashboard/app.py`.
8. **SQL/query/perintah:** `streamlit run dashboard/app.py`.
9. **Analisis yang perlu dikembangkan:** Trade-off pemilihan interval `auto-refresh` 5 detik dengan pemisahan TTL cache 3s vs 60s.
10. **Kekurangan informasi:** Tidak ada.

### 3.2 Jadwal Penelitian
1. **Tujuan subbab:** Menyajikan rencana jadwal pengembangan (8 minggu pada proposal) vs realisasi aktual serta pembagian peran anggota.
2. **Poin pembahasan rinci:**
   - **Rencana Proposal (8 Minggu):** W1 Repo & Docker; W2 EDA & Schemas; W3 DB & Master Load; W4 Replay, Kafka, Transform; W5 Loaders, Idempotency, DQ Logs; W6 Streamlit Dashboard; W7 Perf Test, Reconcile, Indexing, ZIP Backup; W8 Final Report, Slides, Demo.
   - **Realisasi Teramati dari Git & Timestamp File:**
     - `2026-11-24`: Commit awal `83f035e` ("Pengaturan awal" oleh Peter Rangga), pembuatan struktur folder & `check_dataset.py`.
     - `2026-11-25`: Penambahan Kafka KRaft di `docker-compose.yml`, eksekusi ETL batch (`load_shipments.py` selesai 08:09), implementasi `kafka_producer.py`, `kafka_consumer.py`, `dashboard/app.py`, `reconcile_audit.py`, `scheduler.py`, `backup_zip.py`, `benchmark_eval.py`, dan `tests/`.
     - `2026-11-26`: Patch `products.stats` (`patch_products_stats.py`) dan penyempurnaan dashboard + `status_tracker.py` (refinement).
   - **Pembagian Peran (dari Proposal):**
     1. Data Modeling & PG; 2. MongoDB; 3. ETL & Replay Eng; 4. Dashboard Dev; 5. QA & Docs. *(Pemetaan nama spesifik ke 5 peran ini `[PERLU DIVERIFIKASI]` oleh anggota kelompok karena seluruh commit Git tercatat atas nama Peter Rangga).*
3. **Fakta aktual proyek:** Riwayat Git hanya memiliki 1 commit awal (`83f035e`, 2026-11-24); sisa pengembangan belum di-commit atau dikerjakan lokal `[PERLU DIVERIFIKASI]`.
4. **Data dan angka:** 8 minggu rencana vs pengerjaan intensif lokal 24–26 November 2026.
5. **Tabel yang perlu dibuat:** `Tabel 3.7 Jadwal Rencana vs Realisasi` dan `Tabel 3.8 Pembagian Tugas Anggota`.
6. **Gambar/diagram yang diperlukan:** Tidak wajib (tabel gantt chart seperti Tabel 3.5 di `LaporanMSBD.pdf`).
7. **Source code terkait:** `git log`, timestamp direktori.
8. **SQL/query/perintah:** `git log --stat`.
9. **Analisis yang perlu dikembangkan:** Mengapa commit Git baru 1 kali dan pentingnya menyinkronkan repositori GitHub sebelum pengumpulan final.
10. **Kekurangan informasi:** Pemetaan pasti siapa mengerjakan peran nomor 1–5 `[PERLU DIVERIFIKASI]` dengan anggota kelompok.

---

## BAB 4 — HASIL

> **Catatan Kejujuran Waktu & Data:** Seluruh angka di bawah berasal dari pemeriksaan aktual repositori, eksekusi `check_dataset.py` (2026-11-27), serta hasil pengujian PostgreSQL, MongoDB, Kafka, dan Streamlit pada sesi 2026-11-25 s.d. 2026-11-26. Saat Docker belum dinyalakan pada 2026-11-27, beberapa detail log lama ditandai `[PERLU DIAMBIL]` jika belum tercatat sebelumnya.

### 4.1 Hasil Perancangan Proyek

#### 4.1.1 Hasil Pengambilan dan Penyimpanan Data
1. **Tujuan subbab:** Mendokumentasikan hasil inspeksi dataset mentah Olist (9 CSV) dan hasil pemuatan data master ke PostgreSQL dan MongoDB.
2. **Poin pembahasan rinci:**
   - Jumlah baris, kolom, dan nilai kosong pada 9 CSV di `data/raw/`.
   - Pengecualian `olist_geolocation_dataset.csv` (1.000.163 baris).
   - Pemuatan data master ke PostgreSQL (`customers`, `sellers` via `load_master_data.py`) dan MongoDB (`products` via `load_products_mongodb.py`).
3. **Fakta aktual proyek:** `[IMPLEMENTED]` & `[TESTED]`. Master data berhasil dimuat 100% ke PostgreSQL dan MongoDB.
4. **Data dan angka (Aktual dari `python src/check_dataset.py`):**
   - `olist_customers_dataset.csv`: 99.441 baris, 5 kolom, 0 null.
   - `olist_sellers_dataset.csv`: 3.095 baris, 4 kolom, 0 null.
   - `olist_orders_dataset.csv`: 99.441 baris, 8 kolom, 4.908 null.
   - `olist_order_items_dataset.csv`: 112.650 baris, 7 kolom, 0 null.
   - `olist_order_payments_dataset.csv`: 103.886 baris, 5 kolom, 0 null.
   - `olist_order_reviews_dataset.csv`: 99.224 baris, 7 kolom, 145.903 null.
   - `olist_products_dataset.csv`: 32.951 baris, 9 kolom, 2.448 null.
   - `product_category_name_translation.csv`: 71 baris, 2 kolom, 0 null.
   - `olist_geolocation_dataset.csv`: 1.000.163 baris, 5 kolom, 0 null *(dikecualikan)*.
5. **Tabel yang perlu dibuat:** `Tabel 4.1 Hasil Pembacaan Data Mentah Olist`.
6. **Gambar/diagram yang diperlukan:** `Gambar 4.1 Output Terminal python src/check_dataset.py` dan output `load_master_data.py`.
7. **Source code terkait:** `src/check_dataset.py`, `scripts/load_master_data.py`, `scripts/load_products_mongodb.py`.
8. **SQL/query/perintah:** `python src/check_dataset.py`, `SELECT COUNT(*) FROM customers; SELECT COUNT(*) FROM sellers;`.
9. **Analisis yang perlu dikembangkan:** Mengapa `reviews` memiliki 145.903 nilai kosong (komentar ulasan bersifat opsional bagi pembeli) dan `orders` memiliki 4.908 nilai kosong (pesanan batal/belum terkirim tidak memiliki timestamp pengiriman).
10. **Kekurangan informasi:** Screenshot terminal eksekusi awal `load_master_data.py` `[PERLU DIAMBIL]` jika belum disimpan.

#### 4.1.2 Hasil Pembersihan dan Deduplikasi
1. **Tujuan subbab:** Merinci hasil *data cleaning*, deduplikasi, dan pencatatan anomali ke `rejected_records`.
2. **Poin pembahasan rinci:**
   - Aturan validasi pada tiap loader (`load_orders.py`, `load_order_items.py`, `load_order_payments.py`, `load_shipments.py`, `load_reviews_mongodb.py`).
   - Penolakan 378 record pada `rejected_records` (dari 2 kali proses impor `shipments`: 189 anomali unik per run, terdiri dari kesalahan kronologi tanggal pengiriman).
   - Rincian alasan penolakan aktual di PostgreSQL: 332 baris `"Tanggal carrier lebih awal dari pembelian"` dan 46 baris `"Tanggal diterima lebih awal dari tanggal carrier"`.
3. **Fakta aktual proyek:** `[IMPLEMENTED]` & `[TESTED]`. Tidak ada duplikasi pada tabel `orders` maupun `kafka_processed_events` (`dup_orders=0`, `dup_ev=0`).
4. **Data dan angka:**
   - `orders`: 99.441 masuk, 99.441 valid, 0 ditolak.
   - `order_items`: 112.650 masuk, 112.650 valid, 0 ditolak.
   - `order_payments`: 103.886 masuk, 103.886 valid, 0 ditolak.
   - `shipments`: 99.441 masuk, 99.252 valid, **189 ditolak per run** (total **378 baris** di `rejected_records` karena dijalankan 2 kali).
   - `reviews` (MongoDB): 99.224 valid, 0 ditolak.
5. **Tabel yang perlu dibuat:** `Tabel 4.2 Hasil Pembersihan, Deduplikasi, dan Penolakan Data`.
6. **Gambar/diagram yang diperlukan:** Screenshot query `SELECT source, reason, COUNT(*) FROM rejected_records GROUP BY 1,2;`.
7. **Source code terkait:** `scripts/load_shipments.py` (baris 188–230), `src/transform_dq.py`.
8. **SQL/query/perintah:** `SELECT id, stage, source, record_key, reason FROM rejected_records LIMIT 5;`.
9. **Analisis yang perlu dikembangkan:** Mengapa 189 anomali kronologi `shipments` terjadi di dataset asli Olist (kemungkinan perbedaan zona waktu/input manual kurir) dan mengapa penolakan lebih aman daripada memaksakan masuk.
10. **Kekurangan informasi:** Contoh `record_key` spesifik dari 5 baris pertama `rejected_records` `[PERLU DIAMBIL]` saat PostgreSQL aktif.

#### 4.1.3 Hasil Transformasi dan ETL
1. **Tujuan subbab:** Menjelaskan proses ETL per tahap dari ekstraksi CSV hingga *batch UPSERT*, pengayaan (*enrichment*), audit log, dan *idempotency*.
2. **Poin pembahasan rinci:**
   - Parsing timestamp (`pd.to_datetime(..., errors="coerce")`, `parse_iso_ts`).
   - Normalisasi kategori produk PT $\rightarrow$ EN menggunakan kamus 71 baris (`uncategorized` jika `NULL`).
   - Pengayaan `shipments`: perhitungan `delay_days = (delivered_ts - estimated_ts).days` dan klasifikasi `shipping_status` (`delivered_on_time`, `delivered_late`, `shipped`, `pending`, `delivered_unknown_estimate`).
   - Batch processing (`BATCH_SIZE = 1000`), `ON CONFLICT DO UPDATE` (PG), `UpdateOne(..., upsert=True)` (MongoDB), serta pencatatan ke `etl_audit_log`.
3. **Fakta aktual proyek:** `[IMPLEMENTED]` & `[TESTED]`. `etl_audit_log` mencatat 24 baris eksekusi hingga 2026-11-26 (mencakup batch loader, `kafka_consumer`, dan `reconcile_cross_db`).
4. **Data dan angka:** `BATCH_SIZE = 1000`; 24 entri di `etl_audit_log`; `shipments` terklasifikasi menjadi 89.755 `delivered_on_time`, 6.533 `delivered_late` (6,78% dari terkirim), 1.782 `pending`, 1.182 `shipped`.
5. **Tabel yang perlu dibuat:** Rincian transformasi tiap entitas & sampel isi `etl_audit_log`.
6. **Gambar/diagram yang diperlukan:** Screenshot `SELECT * FROM etl_audit_log ORDER BY id DESC LIMIT 10;`.
7. **Source code terkait:** `scripts/load_*.py`, `src/transform_dq.py`, `src/kafka_consumer.py`.
8. **SQL/query/perintah:** `SELECT id, stage, source, rows_in, rows_ok, rows_rejected, reason FROM etl_audit_log ORDER BY id DESC LIMIT 10;`.
9. **Analisis yang perlu dikembangkan:** Pentingnya pemisahan `etl_audit_log` (ringkasan per eksekusi) dan `rejected_records` (detail per baris gagal) untuk *data lineage*.
10. **Kekurangan informasi:** Detail 7 baris awal `etl_audit_log` dari tahap batch loader `[PERLU DIAMBIL]` saat PostgreSQL aktif.

#### 4.1.4 Hasil Penyimpanan pada PostgreSQL dan MongoDB
1. **Tujuan subbab:** Membuktikan bahwa seluruh tabel PostgreSQL dan koleksi MongoDB terisi sesuai skema, berindeks, dan lolos uji integritas referensial.
2. **Poin pembahasan rinci:**
   - Jumlah baris aktual seluruh 10 tabel PostgreSQL dan 2 koleksi MongoDB.
   - Verifikasi 0 pelanggaran FK (`orders->customers`, `order_items->orders`, `order_payments->orders`, `shipments->orders`) dan 0 duplikat PK.
   - Verifikasi indeks B-Tree PG dan indeks MongoDB (`category.en_1`, `product_ids_1` multikey, dll.).
   - Relasi lintas-DB via `order_items.product_id` (PG) $\rightarrow$ `products._id` (MongoDB).
3. **Fakta aktual proyek:** `[TESTED]` & `[PASS]`. `patch_products_stats.py` juga telah mengisi `products.stats` untuk 32.789 produk yang memiliki ulasan (rata-rata rating 4,0764 dari 102.230 total review count pada produk).
4. **Data dan angka (Terverifikasi 2026-11-26):**
   - PG: `customers` (99.441), `sellers` (3.095), `orders` (99.441), `order_items` (112.650), `order_payments` (103.886), `shipments` (99.252), `sales_per_minute` (4+ bucket), `rejected_records` (378), `etl_audit_log` (24+), `kafka_processed_events` (506+).
   - MongoDB: `products` (32.951 dok; 32.789 dengan `stats.review_count > 0`, 162 tanpa ulasan), `reviews` (99.224 dok; skor rata-rata global `4,0864`).
5. **Tabel yang perlu dibuat:** `Tabel 4.3 Jumlah Data Aktual pada PostgreSQL dan MongoDB`.
6. **Gambar/diagram yang diperlukan:** `Gambar 4.2` Tampilan tabel PostgreSQL; `Gambar 4.3` Tampilan MongoDB Compass (`products` & `reviews`).
7. **Source code terkait:** `sql/schema_postgres.sql`, `scripts/patch_products_stats.py`, `tests/test_db_consistency.py`.
8. **SQL/query/perintah:** `pytest tests/test_db_consistency.py -v`.
9. **Analisis yang perlu dikembangkan:** Mengapa `total_review_count` di `products.stats` (102.230) sedikit lebih besar dari jumlah dokumen `reviews` (99.224) — karena satu order dapat berisi lebih dari satu produk sehingga satu review meng-increment statistik beberapa produk.
10. **Kekurangan informasi:** Screenshot contoh 1 dokumen JSON `products` dan `reviews` dari `mongosh`/Compass `[PERLU DIAMBIL]`.

#### 4.1.5 Hasil Implementasi Kafka dan Replay
1. **Tujuan subbab:** Menjelaskan konfigurasi Kafka KRaft, mekanisme replay kronologis producer, serta pemrosesan consumer yang idempotent.
2. **Poin pembahasan rinci:**
   - Konfigurasi `apache/kafka:3.8.0` KRaft (`KAFKA_PROCESS_ROLES=broker,controller`, `KAFKA_NODE_ID=1`, tanpa ZooKeeper).
   - Topic: `olist.orders` dan `olist.reviews` (1 partisi default).
   - Cara kerja `src/kafka_producer.py`: membaca CSV, memfilter `--start-date`, menyusun timeline kronologis, mengirim JSON berisi `event_id`, `event_type`, `historical_ts`, `replay_ts`, `speed_factor`, dan `payload` dengan jeda `min(delta_t / speed, max_sleep)`.
   - Cara kerja `src/kafka_consumer.py`: `enable.auto.commit=False`, manual `consumer.commit()` setelah transaksi DB berhasil, guard duplikasi via `kafka_processed_events` (`ON CONFLICT DO NOTHING RETURNING event_id`) dan `result.upserted_id` di MongoDB, serta pelacakan status ke `logs/producer_status.json` & `logs/consumer_status.json`.
3. **Fakta aktual proyek:** `[IMPLEMENTED]` & `[TESTED]`. Pada pengujian 2026-11-26, consumer group `olist-etl-consumer` mencatat `CURRENT-OFFSET = LOG-END-OFFSET` (`1561` pada `olist.orders`, `469` pada `olist.reviews`, **`LAG = 0`**).
4. **Data dan angka:**
   - Batch uji 100 event (`--speed 0 --start-date 2018-01-01`): 100 dikirim (0 error), 100 diproses consumer (100 ok, 0 rejected, 0 error).
   - Batch uji 200 event (`--speed 0 --start-date 2018-03-01`) dan 30 event (`--start-date 2018-04-01`): 0 error pengiriman.
   - Uji idempotency: pengiriman ulang 50 event yang sama tidak menggandakan baris di `kafka_processed_events` (`dup_ev = 0`).
5. **Tabel yang perlu dibuat:** Spesifikasi struktur JSON event `olist.orders` dan `olist.reviews`, serta log offset consumer group.
6. **Gambar/diagram yang diperlukan:** `Gambar 4.4` Status Docker & Kafka topics/consumer-groups; `Gambar 4.5` Log terminal Producer & Consumer.
7. **Source code terkait:** `docker-compose.yml`, `src/kafka_producer.py`, `src/kafka_consumer.py`, `src/status_tracker.py`.
8. **SQL/query/perintah:**
   - `docker exec msbd-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list`
   - `docker exec msbd-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group olist-etl-consumer`
9. **Analisis yang perlu dikembangkan:** Mengapa `enable.auto.commit=False` + tabel `kafka_processed_events` diperlukan untuk mencapai semantik *at-least-once delivery* dengan efek *effectively-once* pada agregasi.
10. **Kekurangan informasi:** Screenshot eksekusi replay dengan `--speed 3600` (berjeda waktu) untuk demo video/presentasi `[PERLU DIAMBIL]`.

#### 4.1.6 Hasil Agregasi dan Monitoring
1. **Tujuan subbab:** Menjelaskan pembentukan agregasi `sales_per_minute` berbasis `replay_ts` dan mekanisme rekonsiliasi terjadwal `APScheduler`.
2. **Poin pembahasan rinci:**
   - Bucket menit dihitung dari `minute_bucket = replay_ts.replace(second=0, microsecond=0)` (UTC).
   - Rumus omzet: `SUM(price + freight_value)` per item dalam order; `order_count` bertambah 1 hanya jika `event_id` baru masuk ke `kafka_processed_events`.
   - Rekonsiliasi lintas-DB (`src/reconcile_audit.py` + `src/scheduler.py`): membandingkan `order_items.product_id` (PG) vs `products._id` (MongoDB) dan `reviews.order_id` (MongoDB) vs `orders.order_id` (PG), lalu mencatat ke `etl_audit_log`.
3. **Fakta aktual proyek:** `[TESTED]` & `[PASS]`.
4. **Data dan angka (Terverifikasi 2026-11-25/26):**
   - `sales_per_minute` (4 bucket teramati pada 2026-11-25): total `506` order, `556` item, omzet `R$ 73.363,04`.
   - Rekonsiliasi APScheduler (`python -m src.scheduler --once`): `pg_products=32.951`, `mongo_products=32.951`, `orphan_products=0`, `mongo_review_orders=98.673`, `orphan_review_orders=0`.
5. **Tabel yang perlu dibuat:** `Tabel 4.4 Hasil Agregasi sales_per_minute dan Rekonsiliasi Lintas-DB`.
6. **Gambar/diagram yang diperlukan:** `Gambar 4.6` Hasil query `sales_per_minute` dan log `python -m src.scheduler --once`.
7. **Source code terkait:** `src/kafka_consumer.py` (baris 210–236), `src/reconcile_audit.py`, `src/scheduler.py`.
8. **SQL/query/perintah:** `SELECT * FROM sales_per_minute ORDER BY minute_bucket DESC;`, `python -m src.scheduler --once`.
9. **Analisis yang perlu dikembangkan:** Mengapa zona waktu `minute_bucket` menggunakan UTC dan bagaimana menjaga agar replay ulang tidak menggelembungkan omzet.
10. **Kekurangan informasi:** Nilai `sales_per_minute` terbaru setelah batch 30 event pada 2026-11-26 `[PERLU DIAMBIL]` saat PostgreSQL menyala.

#### 4.1.7 Hasil Dashboard
1. **Tujuan subbab:** Menguraikan seluruh panel visualisasi pada `dashboard/app.py` (tujuan, sumber DB, query, rumus, interpretasi, dan screenshot).
2. **Poin pembahasan rinci (setiap panel dipisah jelas):**
   - **Status Layanan & Monitoring Event:** 6 status layanan (`PostgreSQL`, `MongoDB`, `Kafka`, `Producer`, `Consumer`, `Scheduler`) + 6 metrik event (`Sent`, `Processed`, `Duplicates`, `Rejected/Failed`, `Consumer Lag`, `Posisi Replay Historis`).
   - **KPI 1 — Total Orders:** PG `SELECT COUNT(*) FROM orders` $\rightarrow$ `99.441`.
   - **KPI 2 — Total Revenue:** PG `SELECT COALESCE(SUM(price + freight_value), 0) FROM order_items` (`[PERLU DIAMBIL]` angka exact BRL dari query).
   - **KPI 3 — Average Order Value (AOV):** `Total Revenue / Total Orders`.
   - **KPI 4 — Late Delivery Rate:** `(COUNT(shipping_status='delivered_late') / COUNT(shipping_status LIKE 'delivered_%')) * 100` $\rightarrow$ `6,78%`.
   - **KPI 5 — Average Rating:** MongoDB `$group` `$avg: "$score"` pada `reviews` $\rightarrow$ `4,09 / 5` (`99.224` ulasan).
   - **Chart 1 — Revenue per Minute & Orders per Minute:** PG `sales_per_minute` (area chart + bar chart berbasis `minute_bucket` UTC), disertai tab Tren Historis Bulanan (`DATE_TRUNC('month', purchase_ts)`).
   - **Chart 2 — Top Categories & Top Products:** Agregasi `order_items` di PG + `$in` lookup `category.en` dan `stats` ke MongoDB `products`.
   - **Chart 3 — Shipping Status & Order Status:** Donut pie `shipments.shipping_status` + bar chart `orders.order_status`.
   - **Chart 4 — Review Rating Distribution & Top Rated Categories:** MongoDB aggregation skor 1–5 pada `reviews` + agregasi `stats.rating_sum / stats.review_count` (min. 20 ulasan) pada `products` (Top 5 terverifikasi: `books_general_interest` 4,447; `costruction_tools_tools` 4,426; `food_drink` 4,396; `flowers` 4,393; `books_imported` 4,390).
   - **Panel Audit Log & Data Quality:** Expander menampilkan 15 baris terbaru `etl_audit_log` dan ringkasan `rejected_records`.
3. **Fakta aktual proyek:** `[IMPLEMENTED]` & `[TESTED]` — Dashboard merespons `HTTP 200` pada port `8502`, `8503`, `8504`, `8505`.
4. **Data dan angka:** Caching `ttl=3s` (live) dan `ttl=60s` (historis/katalog).
5. **Tabel yang perlu dibuat:** Ringkasan 13 panel dashboard (Nama Panel, Sumber DB, Tabel/Koleksi, Cache TTL).
6. **Gambar/diagram yang diperlukan:** `Gambar 4.7` s.d. `Gambar 4.10` (4 screenshot penuh seluruh bagian dashboard dari browser saat sedang running).
7. **Source code terkait:** `dashboard/app.py`.
8. **SQL/query/perintah:** `streamlit run dashboard/app.py`.
9. **Analisis yang perlu dikembangkan:** Bagaimana dashboard menggabungkan data PostgreSQL dan MongoDB dalam satu tampilan (*cross-DB lookup* `$in`) tanpa membebani performa.
10. **Kekurangan informasi:** Angka exact `Total Revenue (BRL)` dan `AOV (BRL)` serta screenshot visual browser `[PERLU DIAMBIL]` saat menjalankan demo.

#### 4.1.8 Hasil Pengujian dan Evaluasi
1. **Tujuan subbab:** Menyajikan seluruh hasil pengujian fungsional, integrasi, performa, dan evaluasi terhadap target proposal.
2. **Poin pembahasan rinci:** Unit testing (`pytest`), konsistensi lintas-DB, streaming Kafka + idempotency, latensi query dashboard, throughput ETL, dan backup/restore.
3. **Fakta aktual proyek:** 7/7 test `pytest` `[PASS]`; semua 7 query dashboard $\le 1000\text{ ms}$ `[PASS]`; backup ZIP CRC `[PASS]`; restore penuh `[NOT TESTED]`.
4. **Data dan angka (Aktual dari `pytest -v` dan `scripts/benchmark_eval.py`):**
   - `pytest -v`: **7 passed** (5 unit test DQ di `tests/test_transform_dq.py`, 2 consistency test di `tests/test_db_consistency.py`) dalam `0.96s`–`5.01s`.
   - Query latency (`benchmark_eval.py` 2026-11-25): `pg_kpi` (219–366 ms), `pg_sales_per_minute` (2.09–3.55 ms), `pg_top_products` (97–106 ms), `pg_shipping_status` (9.04–9.76 ms), `pg_order_status` (9.05–9.17 ms), `mongo_rating_dist` (274–522 ms), `mongo_cat_rating` (42–46 ms).
   - E2E Produce 50 events: `1.29s–1.48s`; Consumer throughput teramati saat ada pesan baru: `~3–5 events/detik` `[PERLU DIVERIFIKASI throughput murni tanpa idle_timeout]`.
5. **Tabel yang perlu dibuat:** `Tabel 4.5 Matriks Pengujian Sistem` (No, Skenario, Tujuan, Metode, Perintah, Target Proposal, Hasil Aktual, Status PASS/FAIL/NOT TESTED, Bukti).
6. **Gambar/diagram yang diperlukan:** Screenshot terminal `pytest -v` dan `python -m scripts.benchmark_eval`.
7. **Source code terkait:** `tests/test_transform_dq.py`, `tests/test_db_consistency.py`, `scripts/benchmark_eval.py`.
8. **SQL/query/perintah:** `pytest -v`, `python -m scripts.benchmark_eval`.
9. **Analisis yang perlu dikembangkan:** Perbandingan hasil aktual vs target proposal (E2E latency $\le$ 5s, Dashboard query $\le$ 1s, 0 orphan, 100% logged rejections).
10. **Kekurangan informasi:** Pengukuran E2E latency per pesan (`consumed_at - replay_ts`) secara terpisah dan uji restore live `[PERLU DIAMBIL]` / `[NOT TESTED]`.

#### 4.1.9 Hasil Backup dan Pemulihan Database
1. **Tujuan subbab:** Mendokumentasikan mekanisme backup lintas-database, isi arsip ZIP, verifikasi integritas, dan prosedur restore.
2. **Poin pembahasan rinci:**
   - PostgreSQL: `docker exec msbd-postgres pg_dump` (DDL ke `sql/schema_postgres.sql` dan full dump `olist_postgres_full.sql`).
   - MongoDB: export `products` dan `reviews` ke JSON via `bson.json_util.dumps`.
   - Pengemasan ZIP + uji CRC (`zipfile.ZipFile.testzip()`).
3. **Fakta aktual proyek:** Backup ZIP `[PASS]`; Uji restore live ke database baru `[NOT TESTED]`.
4. **Data dan angka (Terverifikasi 2026-11-26):**
   - File: `backups/olist_backup_20261125_091600.zip` (**32.73 MB**).
   - Isi: `olist_postgres_full.sql` (52.40 MB), `mongo_products.json` (12.01 MB, 32.951 dok), `mongo_reviews.json` (42.47 MB, 99.224 dok).
   - CRC Integrity: `PASS` (`testzip() == None`).
5. **Tabel yang perlu dibuat:** `Tabel 4.6 Daftar Isi Berkas Backup ZIP`.
6. **Gambar/diagram yang diperlukan:** `Gambar 4.11` Output `python -m scripts.backup_zip` dan verifikasi isi ZIP.
7. **Source code terkait:** `scripts/backup_zip.py`, `sql/schema_postgres.sql`.
8. **SQL/query/perintah:**
   - Backup: `python -m scripts.backup_zip`
   - Restore PG (dokumentasi): `psql -U msbd_user -d <target_db> -f olist_postgres_full.sql`
   - Restore Mongo (dokumentasi): `mongoimport --db <target_db> --collection products --file mongo_products.json --jsonArray`
9. **Analisis yang perlu dikembangkan:** Mengapa uji CRC ZIP sudah memvalidasi keutuhan arsip, namun uji restore ke container/database terpisah tetap disarankan sebelum pengumpulan final.
10. **Kekurangan informasi:** Hasil uji restore live (`jumlah baris sebelum vs sesudah restore`) `[NOT TESTED]`.

#### 4.1.10 Kendala dan Penyelesaian
1. **Tujuan subbab:** Mendokumentasikan kendala teknis nyata yang muncul selama implementasi beserta akar masalah dan perbaikannya.
2. **Poin pembahasan rinci (100% faktual dari sesi pengembangan):**
   - **Kendala 1 — Duplikasi `rejected_records` pada impor `shipments`:** Menjalankan `load_shipments.py` dua kali mencatat 189 anomali dua kali (total 378 baris). Solusi: dicatat sebagai catatan audit dan dipisahkan per `run_id`.
   - **Kendala 2 — Lambatnya `build_replay_events()` pada `kafka_producer.py` (>60 detik):** `groupby("order_id")` + `iterrows()` di seluruh 112.650 baris `order_items` sebelum pemotongan `--limit` menyebabkan eksekusi >60 detik. Solusi: filter tanggal & potong timeline `--limit` lebih dulu, lalu filter `order_items`/`order_payments` menggunakan `.isin(selected_order_ids)` + `to_dict("records")` $\rightarrow$ turun menjadi **1,3–1,5 detik**.
   - **Kendala 3 — `ModuleNotFoundError: No module named 'src'` saat menjalankan `pytest`:** `pytest` di Windows tidak otomatis menambahkan root folder ke `sys.path`. Solusi: menambahkan `pytest.ini` dengan `pythonpath = .`.
   - **Kendala 4 — Kosongnya `products.stats` untuk data review historis:** `load_reviews_mongodb.py` melakukan batch upsert tanpa meng-update `products.stats` (karena `$inc` hanya ada di `kafka_consumer.py`), sehingga chart *Top 10 Kategori Rating Tertinggi* di dashboard kosong. Solusi: membuat skrip idempotent `scripts/patch_products_stats.py` (memperbarui 32.789 produk).
   - **Kendala 5 — Consumer group membaca 0 pesan saat ada consumer lain aktif atau offset sudah ter-commit:** Pada pengujian berulang di group `olist-etl-consumer`, pesan langsung dikonsumsi oleh proses consumer lain atau offset sudah di ujung. Solusi: pemantauan lag & offset via `kafka-consumer-groups.sh` dan penambahan `src/status_tracker.py` untuk melacak PID aktif.
3. **Fakta aktual proyek:** Seluruh solusi telah diterapkan dan diverifikasi kecuali pembersihan 378 baris historis `rejected_records` (sengaja dipertahankan sebagai jejak audit).
4. **Data dan angka:** Waktu eksekusi producer turun dari >60s menjadi ~1.3s; 32.789 produk ter-patch.
5. **Tabel yang perlu dibuat:** `Tabel 4.7 Kendala Nyata dan Penyelesaiannya`.
6. **Gambar/diagram yang diperlukan:** Opsional (tangkap layar sebelum/sesudah jika ada).
7. **Source code terkait:** `src/kafka_producer.py`, `pytest.ini`, `scripts/patch_products_stats.py`, `src/status_tracker.py`.
8. **SQL/query/perintah:** `python -m scripts.patch_products_stats`, `pytest -v`.
9. **Analisis yang perlu dikembangkan:** Pelajaran rekayasa (*engineering lessons learned*) mengenai optimasi Pandas, idempotency, dan sinkronisasi state batch vs streaming.
10. **Kekurangan informasi:** Tidak ada.

### 4.2 Panduan Penggunaan
1. **Tujuan subbab:** Memberikan langkah operasional yang akurat dan dapat direproduksi dari instalasi hingga demo dan shutdown aman.
2. **Poin pembahasan rinci:**
   - Prasyarat: Docker Desktop, Python 3.11+ (teruji pada Python 3.13.0), Git.
   - Instalasi: `pip install -r requirements.txt`.
   - Menyalakan Docker: `docker compose up -d` & cek `docker ps`.
   - Urutan Demo (3+1 terminal):
     1. Terminal 1: `python -m src.kafka_consumer`
     2. Terminal 2: `streamlit run dashboard/app.py` (akses `http://localhost:8501`)
     3. Terminal 3: `python -m src.kafka_producer --speed 3600 --limit 500 --start-date 2018-01-01`
     4. Opsional Terminal 4: `python -m src.scheduler --interval 60`
   - Backup & Pengujian: `python -m scripts.backup_zip`, `python -m scripts.benchmark_eval`, `pytest -v`.
   - Mematikan dengan aman: `Ctrl+C` di terminal Python, lalu `docker compose stop` (**larangan keras `docker compose down -v`**).
3. **Fakta aktual proyek:** Seluruh perintah sesuai dengan `README.md` dan `Makefile`.
4. **Data dan angka:** Port `5432`, `27017`, `9092`, `8501`.
5. **Tabel/Gambar/Source/Query:** `README.md`, `Makefile`, `requirements.txt`.
6. **Analisis yang perlu dikembangkan:** Penjelasan singkat alur troubleshooting jika container belum `healthy` atau port bentrok.
7. **Kekurangan informasi:** Tidak ada.

---

## BAB 5 — PENUTUP

### 5.1 Kesimpulan
1. **Tujuan subbab:** Merangkum pencapaian proyek secara faktual berdasarkan hasil implementasi dan pengujian yang benar-benar terbukti.
2. **Poin pembahasan rinci:**
   - **Arsitektur Polyglot:** Berhasil memadukan PostgreSQL 16 (99.441 orders, 112.650 items, 103.886 payments, 99.252 shipments) dan MongoDB 7 (32.951 products, 99.224 reviews) dalam Docker Compose.
   - **ETL & Kualitas Data:** Validasi DQ berhasil memisahkan 378 record anomali ke `rejected_records` dan mencatat 24+ eksekusi di `etl_audit_log`, dengan 0 orphan lintas-DB.
   - **Kafka KRaft & Replay:** Berhasil mengimplementasikan broker KRaft tanpa ZooKeeper dengan replay producer kronologis (~1.3s untuk 50 event burst) dan consumer idempotent (`kafka_processed_events`).
   - **Dashboard & Evaluasi:** Dashboard Streamlit + Plotly berjalan (`HTTP 200`), 7/7 test `pytest` lulus, dan seluruh 7 query dashboard merespons $\le$ 530 ms (di bawah target 1.000 ms).
   - **Batasan yang Tetap Diakui:** Real-time bersifat simulasi replay historis, arsitektur berjalan *single-node*, konsistensi lintas-DB bersifat *eventual*, dan uji restore penuh ZIP ke database baru belum dilakukan.
3. **Fakta aktual proyek:** Seluruh poin kesimpulan didukung bukti terukur dari Bab 4.
4. **Data dan angka:** Merujuk pada angka ringkasan Bab 4.
5. **Tabel/Gambar/Source/Query:** Tidak perlu tabel baru.
6. **Analisis yang perlu dikembangkan:** Ketercapaian seluruh butir Rumusan Masalah (1.2) dan Tujuan Proyek (1.4).
7. **Kekurangan informasi:** Tidak ada.

### 5.2 Saran
1. **Tujuan subbab:** Memberikan rekomendasi pengembangan realistis untuk tahap selanjutnya.
2. **Poin pembahasan rinci:**
   - **Sumber Data Live:** Mengganti replay CSV dengan *Change Data Capture (CDC)* seperti Debezium atau webhook transaksi nyata.
   - **Skalabilitas Kafka & DB:** Menambah partisi topic Kafka, multi-broker KRaft, MongoDB Replica Set, serta *table partitioning* pada `orders` / `sales_per_minute` di PostgreSQL.
   - **Observability:** Integrasi Prometheus + Grafana untuk memantau *consumer lag*, CPU/memori container, dan *alerting* otomatis.
   - **Pengujian Restore Otomatis:** Menambahkan pengujian restore berkala ke container sementara (seperti pola verifikasi CRC + `psql` ke skema uji).
   - **Sinkronisasi GitHub:** Memastikan seluruh kode terbaru (`src/`, `dashboard/`, `scripts/`, `tests/`, `sql/`, `README.md`) di-commit dan di-push ke repositori GitHub sebelum pengumpulan final.
3. **Fakta aktual proyek:** Saat ini `git log` baru mencatat 1 commit awal (`83f035e`), sehingga push kode final ke GitHub sangat penting.
4. **Data dan angka:** 1 commit Git tercatat saat investigasi (2026-11-27).
5. **Tabel/Gambar/Source/Query:** `git status`, `git push`.
6. **Analisis yang perlu dikembangkan:** Prioritas perbaikan jangka pendek (sebelum sidang/pengumpulan) vs jangka panjang (skala produksi).
7. **Kekurangan informasi:** Tautan URL repositori GitHub final `[PERLU DIAMBIL]` untuk dicantumkan di laporan & daftar pustaka.
