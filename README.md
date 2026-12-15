# Online Retail II — End-to-End Data Processing Workflow

Final Project Praktikum *Data Processing Workflow*: pipeline data end-to-end dari dataset publik
(Kaggle / UCI) hingga **segmentasi pelanggan RFM + K-Means**, diorkestrasi dengan **Apache Airflow**,
disimpan di **DuckDB (star schema)**, lapisan mart dibangun & diuji dengan **dbt**, dengan data contract, karantina, pengujian otomatis, monitoring/alerting,
CI/CD (GitHub Actions) dan deployment Docker Compose.

> Laporan lengkap: [`reports/Laporan_Akhir.pdf`](reports/Laporan_Akhir.pdf) (versi markdown: [`reports/final_report.md`](reports/final_report.md))

## 1. Masalah
Sebuah wholesaler online hadiah di Inggris memiliki >1 juta baris transaksi 2009–2011. Pertanyaan bisnis:

1. Bagaimana tren pendapatan bulanan, musiman, dan tingkat pembatalan?
2. Negara dan produk apa yang menjadi penggerak pendapatan?
3. **Kelompok pelanggan apa yang ada, seberapa bernilai, dan bagaimana masing-masing harus ditangani?** (keluaran analitik utama: segmentasi RFM + K-Means)

## 2. Dataset
| | |
|---|---|
| Utama | **Online Retail II**, Kaggle [`mashlyn/online-retail-ii-uci`](https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci), mirror dari [UCI ML Repository #502](https://archive.ics.uci.edu/dataset/502/online+retail+ii) |
| Penerbit / lisensi | Daqing Chen (London South Bank University) / UCI, **CC BY 4.0** |
| Periode / unit | 2009-12-01 s.d. 2011-12-09 / satu baris invoice (produk × invoice), 1.067.371 baris |
| Pengayaan | Kurs harian GBP→USD/EUR dari **Frankfurter API** (data European Central Bank) |
| Diakses | 2026-12-03 (SHA-256 dicatat di manifest) |

Dokumentasi lengkap sumber, skema, aturan kualitas, dan keterbatasan: [`docs/data_dictionary.md`](docs/data_dictionary.md).
Sampel yang boleh dibagikan (±2%, 21.454 baris): [`data/sample/`](data/sample).

## 3. Arsitektur
![arsitektur](docs/architecture.png)

`landing → raw (Parquet, partisi bulan) → validated | quarantine → staging → DuckDB (staging, dw star schema, mart, audit) → analitik & monitoring`

Detail dan alasan pemilihan arsitektur: [`docs/architecture.md`](docs/architecture.md). Star schema: [`docs/star_schema.png`](docs/star_schema.png).

## 4. Teknologi
Python 3.12 · pandas · PyArrow/Parquet · DuckDB · dbt (dbt-duckdb) · scikit-learn · matplotlib · Apache Airflow 2.10 · PostgreSQL (metadata Airflow) ·
Docker Compose · GitHub Actions · pytest · ruff · Kaggle API · Frankfurter REST API.

## 5. Struktur repository
```
├── dags/online_retail_pipeline.py     # DAG Airflow
├── src/
│   ├── common/        # config, logging, alerting, audit (@tracked), watermark state, DuckDB, IO Parquet
│   ├── ingestion/     # retail_source.py (Kaggle/UCI), fx_api.py (API: paging, retry, backoff, rate limit)
│   ├── validation/    # contract.py (data contract), run.py (validasi + karantina + DQ results)
│   ├── transformation/clean.py        # dedup, standardisasi, flag, outlier, join kurs
│   ├── modeling/warehouse.py          # load star schema, post-load checks
│   ├── modeling/dbt_runner.py         # build_marts: menjalankan `dbt build`, hasil tes -> audit.dq_results
│   ├── analytics/     # eda.py, segmentation.py (RFM + K-Means), style.py
│   ├── monitoring/health.py           # health report: freshness, volume, rekonsiliasi
│   └── pipeline.py    # CLI + definisi step (dipakai Airflow & CLI)
├── config/data_contract.yml          # kontrak data
├── sql/                               # DDL audit, star schema
├── dbt/                               # proyek dbt: source dw.*, view dw.v_sales, mart.*, tes generic & singular
├── tests/{unit,data_quality,dags}/    # 69 tes
├── scripts/                           # demo_failure.py, make_sample.py, draw_diagrams.py, build_report.py
├── docs/  reports/  data/sample/
├── Dockerfile  docker-compose.yml  .env.example  .github/workflows/ci.yml
```

## 6. Instalasi & menjalankan

### a) Lokal (tanpa Docker)
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
# kredensial Kaggle: ~/.kaggle/kaggle.json atau env KAGGLE_USERNAME/KAGGLE_KEY
# (tanpa kredensial -> otomatis fallback ke arsip UCI)

python -m src.pipeline run                    # pipeline lengkap (inkremental)
python -m src.pipeline run --until 2010-12    # demo inkremental: muat s.d. Des 2010 dulu
python -m src.pipeline run                    # ... lalu sisanya (hanya bulan baru)
python -m src.pipeline run --full-refresh     # bangun ulang semua layer
python -m src.pipeline step segmentation      # satu step saja
python -m src.pipeline status                 # lihat watermark
python -m src.pipeline reingest 2011-11       # pemulihan: proses ulang bulan >= 2011-11

# offline (pakai sampel):
RETAIL_LOCAL_FILE=data/sample/online_retail_sample.csv FX_LOCAL_FILE=data/sample/fx_rates_gbp.csv \
DATA_DIR=/tmp/demo REPORTS_DIR=/tmp/demo/reports python -m src.pipeline run
```

### b) Docker Compose + Airflow
```bash
cp .env.example .env            # isi KAGGLE_USERNAME/KAGGLE_KEY, password; jangan di-commit
docker compose up -d --build    # postgres + airflow-init + webserver + scheduler
# buka http://localhost:8080 -> unpause DAG "online_retail_pipeline"
#   terjadwal : setiap hari 02:00 UTC (schedule "0 2 * * *")
#   manual    : tombol Trigger DAG (opsional config {"until_month": "2010-12"} / {"full_refresh": true})
docker compose exec airflow-scheduler airflow dags trigger online_retail_pipeline
docker compose run --rm pipeline               # pipeline tanpa Airflow
```

### c) dbt (lapisan mart)
```bash
python -m src.pipeline step build_marts        # dbt build lewat pipeline (hasil tes dicatat di audit)
cd dbt && dbt build --profiles-dir .           # atau langsung: model + 44 tes
cd dbt && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .   # dokumentasi & lineage graph
```
Star schema dimuat inkremental oleh Python (surrogate key, SCD-1) dan dideklarasikan di dbt sebagai *source*;
`dw.v_sales` dan `mart.monthly_sales / country_sales / product_sales` adalah model dbt. Tes yang gagal menghentikan
model hilirnya dan membuat task `build_marts` gagal.

### d) Tes & lint
```bash
ruff check .
pytest                      # unit + data quality (pipeline e2e pada sampel) + integritas DAG
python scripts/demo_failure.py   # demonstrasi kegagalan & pemulihan
```

## 7. Hasil utama
| Metrik | Nilai |
|---|---|
| Baris mentah → fact | 1.067.371 → 1.027.015 (6.209 dikarantina = 0,58%; 34.147 duplikat dihapus) |
| Pengecekan warehouse | 12/12 lulus; rekonsiliasi antar-layer 25/25 bulan seimbang |
| Pendapatan bersih (barang dagangan) | £18,88 juta (≈ US$29,8 juta); 39.511 order; puncak Nov 2011 |
| Segmentasi | k = 4 (silhouette 0,366; Davies-Bouldin 0,930; stabilitas bootstrap ARI 0,937) |
| Champions | 20% pelanggan menghasilkan 74% pendapatan |
| Tes | 69 tes pytest lulus + 44 tes dbt; ruff bersih |
| Eksekusi Airflow | `airflow dags test` → semua 12 task SUCCESS ([log](reports/airflow_dags_test.log)) |

Detail: [`reports/final_report.md`](reports/final_report.md), kesehatan pipeline: [`reports/pipeline_health.md`](reports/pipeline_health.md),
demo kegagalan: [`reports/failure_demo.log`](reports/failure_demo.log).

## 8. Alur CI/CD
`git push` / pull request → GitHub Actions:
1. **lint-and-test**: `ruff check` + `dbt parse` + `pytest tests/unit tests/data_quality` (pipeline end-to-end pada sampel termasuk `dbt build`, offline)
2. **dag-tests**: instal Airflow 2.10.2 (constraints resmi) → `pytest tests/dags`
3. **docker-build**: validasi `docker compose config`, build image, smoke test pipeline di dalam container
4. **publish** (hanya `main`): push image ke GHCR (`ghcr.io/<owner>/<repo>:<sha>` & `:latest`) → server melakukan `docker compose pull && docker compose up -d`.

Tidak ada secret di repository: kredensial di `.env` (git-ignored), `.env.example` hanya berisi placeholder; GHCR memakai `GITHUB_TOKEN` bawaan Actions.
