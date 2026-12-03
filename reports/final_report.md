# 1. Pendahuluan

## 1.1 Latar Belakang

Data transaksi e-commerce datang dalam volume besar dan sering kotor: ada transaksi yang dibatalkan, pelanggan tanpa identitas, baris yang terduplikasi, biaya non-produk yang bercampur dengan penjualan, dan nilai ekstrem. Insight yang diambil langsung dari data mentah seperti ini mudah menyesatkan. Karena itu proyek ini membangun **Data Processing Workflow end-to-end**: data diambil dari sumber publik, divalidasi terhadap kontrak data, dibersihkan dan ditransformasikan, disimpan dalam model dimensional, diorkestrasi secara terjadwal, diuji, dan dipantau. Hasilnya adalah dataset analitik yang dapat dipertanggungjawabkan untuk segmentasi pelanggan.

Kelompok berperan sebagai *Data Engineer* sekaligus *Data Scientist*. Penilaian tidak hanya ditujukan pada model, tetapi juga pada keandalan, kualitas, dan keterlacakan workflow yang menghasilkannya.

## 1.2 Rumusan Masalah dan Pertanyaan Analitik

Perusahaan yang diteliti adalah wholesaler online barang hadiah (*gift-ware*) di Inggris dengan sekitar 5.900 pelanggan terdaftar. Tanpa segmentasi, perusahaan memperlakukan semua pelanggan sama. Akibatnya anggaran pemasaran tidak efisien dan pelanggan bernilai tinggi yang mulai pasif tidak terdeteksi. Pertanyaan analitik yang dijawab:

1. **Q1 – Tren:** bagaimana pendapatan bersih bulanan berkembang, seberapa kuat pola musimannya, dan berapa tingkat pembatalan?
2. **Q2 – Penggerak pendapatan:** negara dan produk apa yang paling berkontribusi?
3. **Q3 – Pola waktu:** kapan (hari dan jam) pendapatan terjadi?
4. **Q4 – Segmentasi (keluaran analitik utama):** kelompok pelanggan apa yang terbentuk berdasarkan *Recency, Frequency, Monetary* (RFM), seberapa besar kontribusi tiap kelompok, dan tindakan apa yang direkomendasikan?

## 1.3 Tujuan

Tujuan teknisnya adalah membangun pipeline yang (a) modular dan dapat dijalankan ulang tanpa duplikasi, (b) menolak atau mengarantina data tidak valid dengan alasan yang tercatat, (c) diorkestrasi dengan DAG Airflow, (d) teruji otomatis dan dipantau, serta (e) dapat di-deploy ulang dengan Docker Compose dan CI/CD. Tujuan analitiknya adalah menjawab Q1–Q4 dengan hasil yang dapat ditelusuri ke run pipeline tertentu.

# 2. Dataset

## 2.1 Sumber Data

| Atribut | Dataset utama | Data pengayaan |
|---|---|---|
| Nama | Online Retail II | Kurs referensi harian GBP→USD dan GBP→EUR |
| Tautan | [kaggle.com/datasets/mashlyn/online-retail-ii-uci](https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci) (mirror dari [UCI ML Repository #502](https://archive.ics.uci.edu/dataset/502/online+retail+ii)) | [api.frankfurter.dev/v1](https://api.frankfurter.dev/v1) |
| Pemilik / penerbit | Daqing Chen, London South Bank University; dipublikasikan UCI Machine Learning Repository | European Central Bank (data kurs); Frankfurter (API open-source) |
| Lisensi | CC BY 4.0 (boleh dibagikan dengan atribusi) | Data referensi ECB bebas digunakan dengan atribusi; API gratis tanpa kunci |
| Tanggal akses | 2026-12-03 (SHA-256 `32569a66f3842a82…`) | 2026-12-03 |
| Versi / periode | `online_retail_II.csv` (94,9 MB); invoice 01-12-2009 s.d. 09-12-2011 | Hari kerja 30-10-2009 s.d. 30-12-2011 |
| Unit observasi | Satu baris invoice (produk × invoice) | Satu kurs per hari kerja per mata uang |
| Ukuran | 1.067.371 baris × 8 kolom | 1.118 baris |

Kolom sumber: `Invoice` (6 digit; awalan `C` = pembatalan, `A` = penyesuaian piutang), `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `Price` (GBP), `Customer ID`, `Country`. Dataset utama sepenuhnya berasal dari sumber publik. Data buatan sendiri hanya dipakai sebagai *fixture* kecil di unit test, tidak pernah sebagai dataset proyek.

## 2.2 Profil Kualitas Data Awal

Profiling pada data mentah menemukan: 243.007 baris (22,8%) tanpa `Customer ID`, 4.382 baris tanpa deskripsi, sekitar 34 ribu baris duplikat persis (dua sheet UCI tumpang tindih pada Desember 2010 dan sebagian baris terekam ganda), 6.207 baris berharga 0, 5 baris berharga negatif, 6 invoice berawalan `A`, 3.457 baris kuantitas negatif tanpa invoice pembatalan (penyesuaian stok), lebih dari 60 kode non-produk (`POST`, `DOT`, `M`, `BANK CHARGES`, `AMAZONFEE`, …), nama negara tidak baku (`EIRE`, `RSA`, `USA`, `Unspecified`), dan nilai ekstrem (kuantitas 80.995 yang langsung dibatalkan, harga manual £38.970).

## 2.3 Keterbatasan Dataset

- Pelanggan didominasi pembeli grosir (*wholesaler*), sehingga hasil tidak mewakili konsumen ritel.
- Sekitar 13,6% pendapatan berasal dari transaksi tanpa ID pelanggan. Transaksi ini tidak bisa disegmentasi.
- 85,5% pendapatan berasal dari Inggris, sehingga analisis per negara bertumpu pada sedikit pelanggan (contoh: Irlandia hanya 3 pelanggan).
- Desember 2011 hanya berisi data sampai tanggal 9 (bulan parsial).
- Tidak ada data biaya/margin, demografi, atau kampanye pemasaran, sehingga "nilai" pelanggan diukur dengan pendapatan, bukan laba.
- Konversi mata uang memakai kurs referensi ECB, bukan kurs yang benar-benar dikenakan ke pelanggan.

\pagebreak

# 3. Arsitektur dan Desain Sistem

## 3.1 Diagram Arsitektur dan Aliran Data

![Gambar 1. Arsitektur dan aliran data pipeline](../docs/architecture.png)

Pipeline menerapkan pola berlapis (*medallion*): **landing** (file asli + manifest) → **raw** (Parquet, dipartisi per `invoice_month`, nilai sumber apa adanya + kolom lineage) → **validated** / **quarantine** → **staging** (bersih, diperkaya kurs) → **DuckDB** (skema `staging`, `dw` star schema, `mart`, `audit`). Di atas warehouse berjalan modul analitik (EDA dan segmentasi) serta monitoring.

## 3.2 Evaluasi Pilihan Arsitektur

| Keputusan | Alternatif | Alasan |
|---|---|---|
| Batch inkremental per bulan invoice | Streaming (Kafka / Spark Streaming) | Sumber berupa file yang dipublikasikan berkala, dan keputusan segmentasi cukup diperbarui harian. Streaming menambah kompleksitas tanpa nilai bisnis. |
| Lapisan Parquet | Memuat CSV langsung ke database | Setiap lapisan dapat diperiksa dan diputar ulang. Raw menyimpan nilai asli untuk audit, quarantine menyimpan baris yang ditolak beserta alasannya. Parquet kolumnar dan terkompresi (CSV 95 MB menjadi sekitar 15 MB di layer raw). |
| DuckDB | PostgreSQL, data warehouse cloud | Satu juta baris mudah ditangani engine kolumnar *embedded*, tanpa server yang harus dioperasikan. DuckDB membaca Parquet secara native dan SQL-nya setara DWH server. |
| Apache Airflow | cron, Prefect, Dagster | Standar industri; menyediakan retry/backoff, callback kegagalan, UI, jadwal, dan trigger manual dengan parameter. |
| Kontrak data YAML + validator sendiri | Great Expectations | Mudah dibaca, diversikan di Git, ringan, dan aturannya diuji dengan unit test. |
| Pengayaan kurs via API publik | Kurs statis | Memenuhi kebutuhan ingestion API (paging, rate limit, retry) dan memberi nilai analitik (pendapatan dalam USD/EUR). |

## 3.3 Teknologi

Python 3.12, pandas, PyArrow/Parquet, DuckDB, scikit-learn, matplotlib, Apache Airflow 2.10 (LocalExecutor, metadata PostgreSQL 16), Docker Compose, GitHub Actions, pytest, ruff, Kaggle API, dan Frankfurter REST API.

# 4. Implementasi Pipeline

## 4.1 Data Ingestion

**Dataset utama (Kaggle).** Modul `src/ingestion/retail_source.py` mengunduh file melalui Kaggle API. Jika kredensial tidak tersedia, modul otomatis beralih ke arsip resmi UCI (fallback). Untuk setiap unduhan ditulis manifest berisi URL, penerbit, lisensi, ukuran, SHA-256, dan waktu unduh. Jika file dan manifest sudah ada, unduhan dilewati (idempoten). Jika SHA-256 berubah, artinya sumber diperbarui, dan pipeline melakukan *full re-ingestion*. File dipecah per bulan invoice dan ditulis sebagai partisi Parquet `raw/online_retail/invoice_month=YYYY-MM/` dengan kolom lineage `_batch_id`, `_source_file`, `_source_sha256`, `_ingested_at`, dan `_source_row`.

**Incremental loading dengan watermark.** Disimpan dua watermark: `ingested_until` (bulan terakhir di layer raw) dan `loaded_until` (bulan terakhir yang berhasil dimuat ke warehouse). Ingestion hanya menulis bulan setelah `ingested_until`, sedangkan tahap hilir hanya memproses bulan *pending* (setelah `loaded_until`). Demonstrasi: run pertama `--until 2010-12` memuat 13 bulan, run kedua hanya memuat 12 bulan tahun 2011, dan run ketiga tidak memuat apa pun (20,0 detik).

**API kurs (Frankfurter).** Modul `src/ingestion/fx_api.py` memenuhi seluruh persyaratan ingestion API:

- *Pagination*: rentang tanggal dipecah per tahun kalender (3 halaman).
- *Rate limit*: jeda minimum antar-request di sisi klien, dan header `Retry-After` dihormati pada HTTP 429.
- *Timeout* pada setiap request (default 20 detik).
- *Retry dengan exponential backoff + jitter* pada error jaringan, 429, dan 5xx (maksimal 5 percobaan). Error 4xx lain tidak di-retry.
- *Incremental*: watermark `last_date`. Upsert pada kunci alami (tanggal, mata uang) membuat tumpang tindih antar-halaman tidak menghasilkan duplikasi.
- *Kegagalan jaringan*: jika API mati tetapi cache tersedia, pipeline tetap berjalan dengan kurs tersimpan dan mengirim alert WARNING. Jika cache tidak ada, task gagal dan alert ERROR dikirim.

## 4.2 Kontrak Data dan Validasi

Kontrak di `config/data_contract.yml` mendefinisikan skema (nama kolom sumber dan target, tipe, kolom wajib), aturan nilai (regex, rentang, *not null*, ekspresi lintas kolom), severity (`reject` atau `warn`), dan *quality gate* per batch (reject rate ≤ 5% dan minimal 100 baris). Validator (`src/validation/contract.py`) bekerja dalam lima langkah:

1. Memeriksa skema. Kolom yang hilang (*schema drift*) menghasilkan `SchemaContractError` dan batch dihentikan.
2. Mengonversi tipe. Nilai yang tidak dapat di-parse menghasilkan aturan otomatis `type_<kolom>`.
3. Menerapkan aturan `required_<kolom>` dan aturan bisnis.
4. Memindahkan baris yang melanggar aturan `reject` ke **quarantine** beserta kolom `_reject_reasons` (semua aturan yang dilanggar) dan `_run_id`. Pelanggaran aturan `warn` dicatat di `_dq_warnings`, dan barisnya tetap dipertahankan.
5. Mencatat hasil per aturan per bulan ke `audit.dq_results`. Hasil ini disimpan sebelum gate dievaluasi, sehingga batch yang gagal tetap bisa diperiksa.

| Aturan | Severity | Baris gagal | % dari raw |
|---|---|---|---|
| `customer_id_present` | warn | 243.007 | 22,767% |
| `price_positive` | reject | 6.207 | 0,582% |
| `stock_code_format` | warn | 6.093 | 0,571% |
| `description_present` | warn | 4.382 | 0,411% |
| `negative_qty_is_cancellation` | reject | 3.457 | 0,324% |
| `invoice_format` | reject | 6 | 0,001% |
| `price_non_negative` | reject | 5 | 0,000% |
| `cancellation_has_negative_qty` | reject | 1 | 0,000% |
| `customer_id_range` | warn | 0 | 0,000% |
| `invoice_date_range` | reject | 0 | 0,000% |
| `quantity_non_zero` | reject | 0 | 0,000% |
| `quantity_range` | reject | 0 | 0,000% |
| `type_*`, `required_*` (dari skema) | reject | 0 | 0,000% |

Total **6.209 baris (0,58%) dikarantina**. Reject rate bulanan tertinggi adalah 1,81% (2010-02), jauh di bawah ambang gate 5%.

![Gambar 2. Alasan karantina (satu baris dapat melanggar beberapa aturan)](figures/dq_quarantine_reasons.png)

## 4.3 Cleaning dan Transformasi

Modul `src/transformation/clean.py` mengubah data *validated* menjadi *staging*:

1. **Duplikasi**: baris yang identik pada 8 kolom bisnis dihapus. Sebanyak 34.147 baris dibuang.
2. **Standardisasi**: spasi dirapikan, kode produk dan deskripsi dijadikan huruf besar, dan nama negara diseragamkan (`EIRE`→Ireland, `RSA`→South Africa, `USA`→United States, `Korea`→South Korea, `Unspecified`→Unknown).
3. **Tipe data**: tipe ditetapkan oleh kontrak. `Customer ID` "13085.0" menjadi integer 13085.
4. **Flag, bukan penghapusan**: `is_cancellation` (19.103 baris retur), `is_non_product` (5.763 baris ongkos kirim, biaya, voucher, dan penyesuaian manual), `is_outlier` (96 baris dengan \|kuantitas\| > 5.000 atau harga > £5.000), dan `has_customer`.
5. **Missing value**: pelanggan tanpa ID dipetakan ke pelanggan "guest" (`customer_key = 0`, 229.200 baris). Deskripsi yang kosong diganti dengan deskripsi paling sering untuk stock code tersebut di dimensi produk.
6. **Join dan agregasi**: dilakukan *as-of join* dengan kurs ECB pada tanggal invoice (akhir pekan dan hari libur memakai kurs hari kerja terakhir) untuk menghasilkan `amount_usd` dan `amount_eur`. Cakupan kurs 100% dan diverifikasi oleh pengecekan `fx_coverage`. Agregasi bulanan, per negara, dan per produk dilakukan di layer mart.

### Dampak Keputusan Cleaning terhadap Analisis

| Tahap | Baris | Pendapatan bersih (£) | Δ pendapatan vs raw | Pelanggan |
|---|---|---|---|---|
| Raw (as downloaded) | 1.067.371 | 19.287.251 | 0,0% | 5.942 |
| After validation + de-duplication | 1.027.015 | 19.002.774 | -1,5% | 5.939 |
| Excluding service lines (postage, fees) | 1.021.252 | 18.927.421 | -1,9% | 5.875 |
| Excluding extreme outliers | 1.021.216 | 18.881.092 | -2,1% | 5.875 |
| Identified customers only (segmentation input) | 794.127 | 16.312.286 | -15,4% | 5.875 |

Interpretasi:

- Menghapus duplikasi dan baris tidak valid menurunkan pendapatan sekitar 1,5% (dari £19,29 juta). Tanpa langkah ini, pendapatan dan frekuensi pembelian pelanggan, khususnya pada Desember 2010, akan dilebih-lebihkan.
- Retur **tidak dibuang** tetapi di-*netting* ke nilai monetary. Jika retur dibuang, pelanggan yang banyak mengembalikan barang akan terlihat lebih bernilai daripada kenyataannya.
- Baris jasa (`POST`, `M`, `BANK CHARGES`, …) dikeluarkan dari analisis produk dan pelanggan karena bukan penjualan barang. Ongkos kirim, misalnya, akan mendistorsi "produk terlaris".
- Outlier ekstrem hanya 96 baris, tetapi bernilai sekitar £46 ribu dan sebagian besar berpasangan dengan pembatalannya (misalnya 80.995 unit yang langsung dibatalkan). Membuangnya bersama pasangannya menjaga net revenue tetap konsisten dan mencegah satu transaksi salah input mendominasi pusat cluster.
- Segmentasi hanya dapat memakai pelanggan ber-ID: 16,31 juta GBP dari 18,88 juta GBP pendapatan bersih. Pendapatan guest (13,6%) tetap dihitung dalam analisis tren (Q1–Q3).

## 4.4 Penyimpanan dan Pemodelan Data

Analytical storage menggunakan DuckDB (`data/warehouse/retail.duckdb`) dengan **star schema** dengan grain satu baris invoice:

![Gambar 3. Star schema](../docs/star_schema.png)

| Tabel | Baris | Keterangan |
|---|---|---|
| `dw.fact_sales` | 1.027.015 | ukuran: quantity, unit price, amount GBP/USD/EUR, kurs; flag; lineage (`sales_line_id` = file:baris sumber, `_batch_id`) |
| `dw.dim_date` | 761 | kalender 2009-12-01 s.d. 2011-12-31 (tahun, kuartal, bulan, hari, minggu, akhir pekan) |
| `dw.dim_customer` | 5.940 | termasuk baris guest (key 0); negara asal, pembelian pertama/terakhir |
| `dw.dim_product` | 4.759 | stock code, deskripsi paling sering, tipe (merchandise/service) |
| `dw.dim_country` | 43 | nama baku, region, domestik/ekspor |

Dimensi menggunakan **SCD tipe 1** dengan *surrogate key* yang stabil: kunci alami baru mendapat `max(key)+n`, sedangkan atribut ditimpa. Fact dimuat dengan pola **delete + insert per bulan**, sehingga menjalankan ulang bulan yang sama tidak pernah menggandakan data. Mart yang dibangun ulang setiap run adalah `mart.monthly_sales`, `mart.country_sales`, `mart.product_sales`, `mart.customer_segments`, dan `mart.segment_summary`. Skema `audit` menyimpan `task_runs`, `dq_results`, dan `layer_counts` untuk monitoring dan lineage.

## 4.5 Orkestrasi Workflow (Airflow)

![Gambar 4. DAG online_retail_pipeline](../docs/dag_graph.png)

DAG `online_retail_pipeline` (`dags/online_retail_pipeline.py`) terdiri dari 12 task terpisah. Task `prepare` (opsional *full refresh*) berjalan lebih dulu, lalu `ingest_retail` dan `ingest_fx` berjalan **paralel**, diikuti `validate` → `transform` → `load_warehouse` → `warehouse_checks` → `build_marts` → `segmentation` → `eda_report` → `health_report` → `end`. Konfigurasi DAG:

- **Terjadwal**: `schedule="0 2 * * *"` (setiap hari pukul 02.00 UTC), `catchup=False`, dan `max_active_runs=1`. Run tanpa data baru hanya menjadi no-op yang murah.
- **Manual**: tombol *Trigger DAG w/ config* di UI, atau `airflow dags trigger online_retail_pipeline --conf '{"until_month": "2010-12"}'`. Parameter yang tersedia: `until_month`, `full_refresh`, `force_download`. Tanpa Airflow, pipeline dapat dijalankan dengan `python -m src.pipeline run`.
- **Keandalan**: `retries=2` dengan *exponential backoff*, `execution_timeout` 30 menit, serta `on_retry_callback` dan `on_failure_callback` yang mengirim alert.
- **Idempoten**: setiap task aman dijalankan ulang (overwrite partisi atomik, delete+insert, upsert, `CREATE OR REPLACE`). Watermark `loaded_until` hanya bergerak setelah load berhasil. DuckDB hanya mengizinkan satu penulis, sehingga koneksi menunggu *file lock* dengan backoff agar task paralel tidak saling menggagalkan.

**Bukti eksekusi.** Perintah `airflow dags test online_retail_pipeline` menghasilkan status SUCCESS untuk ke-12 task dan `DagRun Finished … state=success` (log lengkap di `reports/airflow_dags_test.log`). Selain itu pipeline telah dijalankan 8 kali (incremental, re-run, demo kegagalan, dan pemulihan) dan seluruhnya tercatat di `audit.task_runs`.

```
INFO - Marking task as SUCCESS. dag_id=online_retail_pipeline, task_id=ingest_retail ...
INFO - Marking task as SUCCESS. dag_id=online_retail_pipeline, task_id=validate ...
INFO - Marking task as SUCCESS. dag_id=online_retail_pipeline, task_id=load_warehouse ...
INFO - Marking task as SUCCESS. dag_id=online_retail_pipeline, task_id=segmentation ...
INFO - Marking task as SUCCESS. dag_id=online_retail_pipeline, task_id=health_report ...
INFO - DagRun Finished: dag_id=online_retail_pipeline, ... state=success, run_type=manual
```

\pagebreak

# 5. Testing, Lineage, Monitoring, dan Alerting

## 5.1 Pengujian Otomatis

| Kelompok | File | Isi pengujian |
|---|---|---|
| Unit – kontrak data | `tests/unit/test_contract.py` | setiap aturan reject menghasilkan alasan yang benar; aturan warn tidak menolak baris; schema drift menimbulkan error; quality gate (reject rate dan batch kecil) |
| Unit – transformasi | `tests/unit/test_transform.py` | dedup, standardisasi negara/teks, flag, as-of join kurs akhir pekan, error jika kurs hilang |
| Unit – API | `tests/unit/test_fx_api.py` | retry + backoff, Retry-After 429, menyerah setelah N kali, 4xx tidak di-retry, paginasi, watermark inkremental, fallback cache + alert |
| Unit – ingestion | `tests/unit/test_ingestion_retail.py` | watermark inkremental, re-ingestion tanpa duplikasi, kolom lineage |
| Unit – monitoring | `tests/unit/test_monitoring.py` | deteksi anomali volume, rekonsiliasi layer, alert ke file + webhook |
| Data quality | `tests/data_quality/test_pipeline_quality.py` | menjalankan pipeline nyata pada sampel (2 run inkremental + 1 re-run), lalu menguji 12 pengecekan warehouse, nilai tidak valid tidak masuk fact, setiap baris karantina punya alasan, rekonsiliasi layer, idempotensi, keterlacakan segmen ke run_id |
| DAG | `tests/dags/test_dag_integrity.py` | DAG ter-import tanpa error, daftar task, dependensi, satu root/leaf, retry dan callback terpasang |

**Hasil: 67 tes lulus** (`pytest`, sekitar 40 detik) dan `ruff check` bersih. Pengujian data quality juga dijalankan di dalam pipeline sebagai task `warehouse_checks` setelah setiap load:

| Pengecekan pasca-load | Pelanggaran |
|---|---|
| `fact_pk_unique` | 0 |
| `fk_customer` | 0 |
| `fk_product` | 0 |
| `fk_country` | 0 |
| `fk_date` | 0 |
| `amount_consistency` | 0 |
| `fx_coverage` | 0 |
| `staging_fact_reconciliation` | 0 |
| `no_month_gaps` | 0 |
| `dim_product_unique_code` | 0 |
| `dim_customer_unique_id` | 0 |
| `cancellation_sign` | 0 |

## 5.2 Lineage dan Keterlacakan

Setiap baris fact dapat dilacak ke baris sumbernya melalui `sales_line_id` (file:nomor baris) dan ke run yang memuatnya melalui `_batch_id`. Setiap baris karantina menyimpan `_reject_reasons` dan `_run_id`. Tabel `audit.layer_counts` mencatat jumlah baris per bulan di setiap layer, sehingga terbukti **raw = validated + quarantine**, **staging = validated − duplikat**, dan **fact = staging** untuk ke-25 bulan. Hasil segmentasi menyimpan `run_id`, `model_version` (rfm-kmeans-1.0), dan `snapshot_date`.

## 5.3 Monitoring

Task `health_report` (`src/monitoring/health.py`) menghasilkan `reports/pipeline_health.md` dan `.json` yang memuat: status setiap run dan task beserta durasinya, daftar kegagalan, pass rate setiap aturan DQ, rekonsiliasi antar-layer per bulan, *freshness* (jam sejak load terakhir, SLA 26 jam), dan **deteksi anomali volume**. Bulan dianggap anomali jika jumlah barisnya < 0,3× atau > 3× median 6 bulan sebelumnya. Ambang ini toleran terhadap puncak musiman November (sekitar 2×), tetapi menangkap load yang terpotong atau terduplikasi. Versi awal detektor (z-score MAD) menghasilkan *false positive* pada November 2010, dan temuan ini menjadi dasar perbaikan tersebut. Status kesehatan pipeline terakhir: **HEALTHY**.

## 5.4 Alerting

Semua step dibungkus dekorator `@tracked`. Jika step gagal, kegagalan dicatat di `audit.task_runs` dan alert **ERROR** dikirim ke `logs/alerts.jsonl` (JSON lines), log error, dan webhook opsional (`ALERT_WEBHOOK_URL`, format kompatibel Slack/Discord/Teams). Callback Airflow mengirim alert saat retry dan saat gagal. Masalah non-fatal (API kurs mati tetapi cache ada, atau anomali kesehatan) dikirim sebagai **WARNING**.

## 5.5 Demonstrasi Skenario Kegagalan dan Pemulihan

Skenario aman (`scripts/demo_failure.py`, log di `reports/failure_demo.log`): sistem hulu mengirim batch November 2011 dengan **perubahan skema**, yaitu kolom `Price` hilang.

```
STEP 0  warehouse before: 1,027,015 fact rows
STEP 1  inject schema drift: drop column 'Price' from raw partition 2011-11
STEP 2  run the pipeline -> must fail in 'validate'
ERROR [pipeline.alerting] ALERT ERROR: Pipeline task 'validate' failed
        SchemaContractError: missing columns ['Price']
STEP 3  audit.task_runs: ('validate', 'failed', "SchemaContractError: ...")
        fact rows after failed run: 1,027,015 (unchanged: True); loaded_until=2011-10
STEP 4  recovery: python -m src.pipeline reingest 2011-11  +  re-run
        fact rows after recovery: 1,027,015 (identical to before: True)
DEMO OK: failure detected, alerted, isolated and recovered idempotently
```

Deteksi terjadi di batas kontrak data, sebelum data menyentuh warehouse. Karena `loaded_until` tidak bergerak, warehouse tetap konsisten. Pemulihan cukup dengan memundurkan watermark dan menjalankan ulang: bulan tersebut di-ingest ulang dari landing (overwrite) dan dimuat ulang (delete+insert), dengan jumlah baris akhir **identik**. Skenario kegagalan API (timeout, 5xx, 429) didemonstrasikan dan diuji di `test_fx_api.py`. Di Airflow, kegagalan juga memicu retry otomatis dengan backoff dan alert callback.

# 6. CI/CD dan Deployment

**Repository Git** memuat seluruh kode, konfigurasi, SQL, tes, dokumentasi, sampel data, dan laporan. Data turunan dan file `.env` di-*ignore*.

**Pipeline CI** (`.github/workflows/ci.yml`, GitHub Actions) berjalan pada setiap push dan pull request:

1. `lint-and-test`: `ruff check .`, lalu `pytest tests/unit tests/data_quality`. Pipeline end-to-end dijalankan *offline* pada sampel yang di-commit, dan hasil JUnit diunggah sebagai artifact.
2. `dag-tests`: instalasi Airflow 2.10.2 dengan *constraints* resmi, `airflow db migrate`, lalu `pytest tests/dags`.
3. `docker-build`: validasi `docker compose config`, build image, lalu *smoke test* yang menjalankan seluruh pipeline pada sampel di dalam container.
4. `publish` (hanya branch `main`): image diberi tag SHA commit dan `latest`, lalu di-push ke GitHub Container Registry. Autentikasi memakai `GITHUB_TOKEN` bawaan, jadi tidak ada secret di repository.

**Deployment reproducible.** `Dockerfile` (basis `apache/airflow:2.10.2-python3.12` + dependensi pipeline dengan constraints Airflow) dan `docker-compose.yml` (PostgreSQL 16, `airflow-init`, webserver :8080, scheduler, serta service `pipeline` untuk run tanpa Airflow). Konfigurasi diambil dari `.env`, dan `.env.example` hanya berisi placeholder (kredensial Kaggle, password, webhook). Image telah di-build secara lokal, dan smoke test pipeline penuh di dalam container lulus 10/10 task (`reports/docker_smoke_test.log`). Smoke test ini sempat menemukan bug nyata: DuckDB 1.1 di image Airflow tidak mendukung `(a, b) IN (subquery)`. Query diganti dengan JOIN sehingga kompatibel dengan DuckDB 1.x maupun 2.x. Ini contoh konkret mengapa langkah `docker-build` disertakan di CI.

**Alur perubahan kode:** developer membuat branch → commit → push / pull request → CI menjalankan lint, unit test, DQ test, DAG test, build image, dan smoke test → review dan merge ke `main` → CI mem-publish image ke GHCR → di server: `git pull && docker compose pull && docker compose up -d` → scheduler Airflow memuat DAG terbaru → run terjadwal berikutnya memakai kode baru. Karena semua task idempoten, deployment ulang tidak memerlukan pembersihan data.

\pagebreak

# 7. Analisis Sains Data

Semua angka di bab ini dihitung dari tabel `mart.*` dan `dw.*` hasil pipeline (run `manual__2026-12-03T00_00_00_00_00`).

## 7.1 Q1 – Tren Pendapatan dan Pembatalan

![Gambar 5. Pendapatan bersih bulanan](figures/eda_monthly_revenue.png)

Total pendapatan bersih barang dagangan (setelah retur) adalah **£18,88 juta** (≈ US$29,81 juta) dari **39.511 order**. Pola musiman sangat kuat: pendapatan naik sejak September dan memuncak di November (£1,38 juta pada 2010 dan £1,43 juta pada 2011, pertumbuhan 3,6% YoY). September–November menyumbang 39% pendapatan 2011. Ini konsisten dengan model bisnis gift-ware yang memasok toko untuk musim Natal. Penurunan di Desember 2011 adalah artefak bulan parsial, bukan penurunan permintaan. Implikasinya, kapasitas gudang, stok, dan kampanye harus dipersiapkan sejak Agustus.

![Gambar 6. Porsi invoice yang merupakan pembatalan](figures/eda_cancellation_rate.png)

Rata-rata 15,9% invoice per bulan adalah pembatalan. Nilai uangnya kecil (1–6% pendapatan kotor per bulan, 2,4% secara keseluruhan), tetapi frekuensinya tinggi, sehingga proses order dan retur merupakan area perbaikan operasional.

## 7.2 Q2 – Negara dan Produk

![Gambar 7. Negara ekspor teratas](figures/eda_top_countries.png)

Inggris menyumbang 85,5% pendapatan. Pasar ekspor terbesar adalah Ireland, Netherlands, Germany, France. Irlandia menghasilkan sekitar £603 ribu dari hanya 3 pelanggan, sehingga konsentrasi risikonya sangat tinggi. Data mencakup 43 negara.

![Gambar 8. Produk teratas](figures/eda_top_products.png)

Produk dengan pendapatan tertinggi adalah Regency Cakestand 3 Tier, White Hanging Heart T-Light Holder, Jumbo Bag Red Retrospot. Produk dekorasi dan pesta mendominasi.

## 7.3 Q3 – Pola Waktu dan Nilai Order

![Gambar 9. Pendapatan per hari dan jam](figures/eda_weekday_hour.png)

Transaksi terjadi Minggu–Jumat, umumnya pukul 07.00–20.00, dengan puncak pukul 12.00. Pada hari Sabtu hampir tidak ada transaksi (hanya sekitar 400 baris dalam dua tahun). Pola ini khas pelanggan B2B: jadwal email marketing dan dukungan pelanggan sebaiknya mengikuti jam kerja, terutama menjelang siang.

![Gambar 10. Distribusi nilai order](figures/eda_order_value.png)

Nilai order median adalah £301 dengan distribusi *right-skewed* (log-normal), sehingga monetary perlu ditransformasi logaritma sebelum clustering.

\pagebreak

## 7.4 Q4 – Segmentasi Pelanggan RFM + K-Means (Keluaran Analitik Utama)

**Metode.** Untuk setiap pelanggan ber-ID (hanya baris barang dagangan, non-outlier, dan retur di-netting) dihitung tiga besaran. *Recency* adalah jumlah hari dari pembelian terakhir sampai tanggal snapshot 2011-12-10. *Frequency* adalah jumlah invoice non-pembatalan. *Monetary* adalah pendapatan bersih. Sebanyak 43 pelanggan dengan nilai bersih ≤ 0 (hanya retur) dikeluarkan, sehingga **5.832 pelanggan** dianalisis. Ketiga fitur ditransformasi `log1p` (mengurangi skew) lalu distandardisasi (bobot setara). K-Means (`n_init=20`, `random_state=42`) diuji untuk k = 2…8.

![Gambar 11. Pemilihan jumlah cluster](figures/seg_k_selection.png)

| k | Inertia | Silhouette | Davies-Bouldin |
|---|---|---|---|
| 2 | 8.514 | 0,438 | 0,873 |
| 3 | 6.283 | 0,346 | 1,035 |
| 4 | 4.854 | 0,364 | 0,930 |
| 5 | 4.033 | 0,346 | 0,947 |
| 6 | 3.510 | 0,335 | 0,964 |
| 7 | 3.146 | 0,312 | 0,984 |
| 8 | 2.862 | 0,295 | 1,000 |

**Pemilihan k.** Silhouette tertinggi ada di k = 2, tetapi dua kelompok ("bagus" dan "kurang bagus") tidak cukup untuk ditindaklanjuti. Dengan batasan bisnis minimal 4 segmen, k = **4** memiliki silhouette tertinggi dan Davies-Bouldin terendah di antara k ≥ 4, dan posisinya juga berada di "siku" kurva inertia.

**Evaluasi model.** Silhouette 0,364 dan Davies-Bouldin 0,930 menunjukkan struktur cluster yang wajar untuk data perilaku pelanggan yang bersifat kontinu (tidak ada batas alami yang tajam). Stabilitas diuji dengan 10 sampel bootstrap: rata-rata **Adjusted Rand Index 0,950** terhadap model referensi, artinya segmen hampir tidak berubah jika data di-resample, sehingga hasilnya stabil dan dapat dipertanggungjawabkan. Sebagai pembanding *rule-based*, skor kuintil RFM klasik juga disimpan di `mart.customer_segments.rfm_score`.

**Penamaan segmen.** Cluster dengan peringkat gabungan RFM terbaik dinamai *Champions*. Cluster lain dinamai berdasarkan dua pertanyaan: apakah median recency-nya di bawah median keseluruhan (pembelian baru-baru ini), dan apakah median frequency-nya di atas median keseluruhan (sering membeli).

| Segmen | Pelanggan | % pelanggan | Recency median (hari) | Frequency median | Monetary median (£) | % pendapatan |
|---|---|---|---|---|---|---|
| Champions | 1.186 | 20,3% | 17 | 13,0 | 4.826 | 73,6% |
| At Risk | 1.440 | 24,7% | 184 | 4,0 | 1.432 | 16,3% |
| New / Promising | 1.255 | 21,5% | 24 | 3,0 | 706 | 6,3% |
| Lost / Hibernating | 1.951 | 33,5% | 402 | 1,0 | 266 | 3,7% |

![Gambar 12. Segmen dalam ruang RFM](figures/seg_scatter.png)

![Gambar 13. Ukuran segmen vs kontribusi pendapatan](figures/seg_share.png)

**Insight utama.**

- **Champions** (1.186 pelanggan, 20%) menghasilkan **74% pendapatan**. Transaksi terakhir mereka rata-rata (median) 17 hari sebelum snapshot, dengan median 13 order dan £4.826 per pelanggan. Ketergantungan pada kelompok ini sangat tinggi (prinsip Pareto).
- **At Risk** (1.440 pelanggan, 25%) dulunya cukup sering membeli (median 4 order, £1.432), tetapi sudah median 184 hari tidak bertransaksi. Nilai historisnya £2,66 juta (16%), sehingga kelompok ini adalah target *win-back* paling bernilai.
- **New / Promising** (1.255 pelanggan, 22%) membeli baru-baru ini (median 24 hari) tetapi baru median 3 order, sehingga merupakan kandidat untuk dijadikan pelanggan loyal.
- **Lost / Hibernating** (1.951 pelanggan, 33%) umumnya hanya sekali membeli dan sudah lebih dari setahun tidak kembali, dengan kontribusi pendapatan 4%.

## 7.5 Rekomendasi Bisnis per Segmen

| Segmen | Tujuan | Tindakan yang direkomendasikan | KPI |
|---|---|---|---|
| Champions | Retensi dan perluasan | Account manager khusus, akses awal katalog musim Natal (Agustus), harga grosir bertingkat, program referral | Retensi 12 bulan, pendapatan per pelanggan |
| At Risk | Win-back | Kampanye reaktivasi personal (produk yang dulu dibeli), voucher berbatas waktu, survei alasan berhenti | % pelanggan yang kembali bertransaksi dalam 90 hari |
| New / Promising | Pembelian ke-2 dan ke-3 | Onboarding email, rekomendasi produk pelengkap, insentif order kedua, minimum order lebih rendah | Tingkat pembelian ulang, waktu ke order kedua |
| Lost / Hibernating | Efisiensi biaya | Hanya kampanye massal berbiaya rendah (newsletter musiman); jangan alokasikan diskon besar | Biaya per reaktivasi |

Selain itu, dashboard segmen dapat diperbarui setiap hari oleh DAG. Pelanggan yang berpindah dari Champions ke At Risk dapat menjadi pemicu alert untuk tim penjualan.

## 7.6 Keterlacakan Hasil Analitik

Tabel `mart.customer_segments` menyimpan `run_id`, `model_version`, `snapshot_date`, dan `scored_at`. Model disimpan di `data/models/rfm_kmeans.joblib`, dan metrik di `reports/segmentation_metrics.json`. Melalui `run_id`, hasil dapat ditelusuri ke `audit.task_runs` (kapan dan dengan metrik apa), ke `audit.dq_results` (kualitas data input), dan melalui `dw.fact_sales._batch_id` / `sales_line_id` sampai ke baris file sumber dengan SHA-256 yang tercatat di manifest. Laporan ini pun disusun otomatis oleh `scripts/build_report.py` dari output pipeline, bukan dari angka yang diketik manual.

\pagebreak

# 8. Evaluasi Performa

## 8.1 Performa Pipeline

Durasi per task (detik) pada dua run inkremental pertama dengan data penuh, diukur dari `audit.task_runs` (laptop 4 core, RAM 10 GB):

| Task | Run 1: s.d. 2010-12 (567.942 baris) | Run 2: 2011 (499.429 baris) |
|---|---|---|
| ingest_retail | 9,2 | 9,2 |
| ingest_fx | 1,2 | 0,0 |
| validate | 7,2 | 6,8 |
| transform | 6,4 | 7,2 |
| load_warehouse | 2,8 | 4,8 |
| warehouse_checks | 0,3 | 0,4 |
| build_marts | 0,3 | 0,6 |
| segmentation | 9,0 | 7,8 |
| eda_report | 2,9 | 1,8 |
| health_report | 0,1 | 0,1 |
| **Total** | **39,3** | **38,7** |

Throughput end-to-end sekitar **13.688 baris/detik**, termasuk analitik. Re-run tanpa data baru selesai dalam 20,0 detik. Tahap terberat adalah ingestion (membaca CSV 95 MB sebagai teks) dan segmentasi (7 model K-Means + 10 bootstrap). Optimasi yang diterapkan:

- Partisi bulanan: hanya bulan baru yang diproses.
- Pembentukan string alasan karantina secara vektor (bukan `apply` per baris).
- Parquet kolumnar dengan kompresi.
- Load ke DuckDB langsung dari Parquet (`read_parquet`) tanpa melewati pandas.
- Silhouette dihitung pada sampel 5.000 titik.

## 8.2 Kualitas Data dan Model

Seluruh 12 pengecekan warehouse lulus (0 gagal). Rekonsiliasi layer seimbang di 25/25 bulan. Model segmentasi menghasilkan silhouette 0,364, DBI 0,930, dan ARI bootstrap 0,950.

# 9. Keterbatasan

1. **Data**: dataset historis (2009–2011) yang tidak diperbarui, sehingga "incremental loading" didemonstrasikan dengan memotong periode (`--until`). Pada sumber yang aktif, mekanisme yang sama berjalan apa adanya. Sebanyak 22,8% baris tanpa ID pelanggan tidak bisa disegmentasi, dan tidak ada data margin.
2. **Segmentasi**: K-Means mengasumsikan cluster berbentuk bulat dengan ukuran setara. Silhouette sekitar 0,36 berarti batas antar-segmen bersifat gradasi, bukan pemisahan tegas. Segmen merupakan potret pada tanggal snapshot dan belum memprediksi perilaku masa depan.
3. **Infrastruktur**: DuckDB hanya mendukung satu penulis, sehingga untuk banyak pipeline konkuren diperlukan PostgreSQL atau DWH cloud. Validator buatan sendiri belum memiliki profiling otomatis seperti Great Expectations. Bukti eksekusi Airflow diperoleh dari `airflow dags test` pada instalasi lokal. Image Docker sudah di-build dan lulus smoke test, tetapi stack Docker Compose lengkap (webserver dan scheduler) belum dijalankan di server produksi.
4. **Kurs**: konversi USD/EUR memakai kurs referensi ECB, bukan kurs transaksi aktual.

# 10. Rekomendasi Pengembangan

1. Menambahkan model **prediktif**: probabilitas churn 90 hari (klasifikasi) atau *Customer Lifetime Value* (BG/NBD + Gamma-Gamma) dengan fitur dari warehouse yang sama, lalu memantau *drift* segmen antar-run.
2. Mengganti validator dengan Great Expectations atau Soda untuk profiling dan *data docs* otomatis, serta menambahkan OpenLineage di Airflow untuk lineage visual.
3. Memindahkan warehouse ke PostgreSQL atau BigQuery dan transformasi SQL ke dbt (model inkremental, dokumentasi, dan tes deklaratif).
4. Monitoring berbasis metrik (Prometheus + Grafana) dan alert ke kanal tim, dengan SLA per task.
5. Bagi bisnis: menjalankan kampanye win-back untuk segmen At Risk sebagai A/B test, lalu mengukur dampaknya dengan pipeline yang sama.

# 11. Kesimpulan

Proyek ini membangun pipeline end-to-end yang andal untuk dataset publik nyata (Online Retail II, 1.067.371 baris dari Kaggle/UCI, ditambah kurs ECB dari API publik). Rangkaiannya mencakup ingestion inkremental dengan watermark dan penanganan API yang tangguh, kontrak data yang mengarantina 6.209 baris beserta alasannya, transformasi yang dampaknya terukur, star schema di DuckDB, orkestrasi Airflow yang idempoten, 67 tes otomatis, monitoring dan alerting, demonstrasi kegagalan dengan pemulihan tanpa duplikasi, serta CI/CD dan Docker Compose. Analisis menunjukkan bisnis yang sangat musiman dan terkonsentrasi di Inggris. Segmentasi RFM + K-Means (k = 4, stabil dengan ARI 0,950) mengidentifikasi bahwa 20% pelanggan (Champions) menghasilkan 74% pendapatan, sementara segmen At Risk menyimpan £2,66 juta nilai historis yang layak diprioritaskan untuk kampanye win-back. Seluruh hasil dapat ditelusuri ke run pipeline, kualitas data input, dan baris sumbernya.

# Lampiran A. Cara Menjalankan

```
# lokal
pip install -r requirements-dev.txt
python -m src.pipeline run                 # pipeline lengkap (inkremental)
python -m src.pipeline run --until 2010-12 # demo inkremental
python scripts/demo_failure.py             # demo kegagalan & pemulihan
pytest && ruff check .                     # tes & lint
python scripts/build_report.py             # bangun ulang laporan ini

# Docker + Airflow
cp .env.example .env && docker compose up -d --build
# UI: http://localhost:8080  -> DAG online_retail_pipeline (terjadwal 02:00 UTC / Trigger manual)
```

# Lampiran B. Struktur Repository

```
dags/online_retail_pipeline.py      DAG Airflow
src/common/                         config, logging, alerting, audit, state (watermark), db, io
src/ingestion/                      retail_source.py (Kaggle/UCI), fx_api.py (API)
src/validation/                     contract.py (kontrak data), run.py (validasi+karantina)
src/transformation/clean.py         cleaning & transformasi
src/modeling/warehouse.py           star schema, post-load checks, marts
src/analytics/                      eda.py, segmentation.py
src/monitoring/health.py            health report
config/data_contract.yml            kontrak data
sql/                                DDL audit, star schema, marts
tests/{unit,data_quality,dags}      pengujian
scripts/                            demo_failure, make_sample, draw_diagrams, build_report
docs/                               architecture.md, data_dictionary.md, diagram
reports/                            laporan, figur, health report, log bukti
data/sample/                        sampel data yang dapat dibagikan (CC BY 4.0)
.github/workflows/ci.yml            CI/CD    Dockerfile, docker-compose.yml, .env.example
```
