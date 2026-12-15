# KATA PENGANTAR

Puji syukur penulis panjatkan kepada Tuhan Yang Maha Esa karena atas rahmat-Nya laporan akhir Praktikum Data Processing Workflow yang berjudul "Pipeline Data End-to-End untuk Segmentasi Pelanggan E-Commerce" ini dapat diselesaikan.

Laporan ini disusun untuk memenuhi tugas akhir mata kuliah Praktikum Data Processing Workflow. Di dalamnya dijelaskan proses pembangunan pipeline data mulai dari pengambilan data mentah, validasi, pembersihan, transformasi, penyimpanan ke data warehouse, orkestrasi menggunakan Apache Airflow, pengujian, pemantauan, hingga analisis segmentasi pelanggan dari data hasil pipeline tersebut.

Penulis mengucapkan terima kasih kepada dosen pengampu mata kuliah Praktikum Data Processing Workflow atas bimbingan dan materi yang diberikan selama perkuliahan. Penulis menyadari bahwa laporan ini masih memiliki kekurangan, sehingga kritik dan saran yang membangun sangat diharapkan.

> Surabaya, 3 Desember 2026

> Penulis

# BAB I PENDAHULUAN

## 1.1 Latar Belakang

Perusahaan saat ini menghasilkan data dari berbagai sumber dengan format dan kecepatan yang berbeda. Sebelum dapat dipakai untuk analisis, data tersebut harus dikumpulkan, diperiksa kualitasnya, dibersihkan, ditransformasikan, dan disimpan dalam bentuk yang mudah dianalisis. Proses ini juga perlu berjalan secara terjadwal dan tetap dapat dipercaya ketika terjadi kegagalan.

Data transaksi penjualan online merupakan contoh data yang membutuhkan proses tersebut. Pada data mentah biasanya terdapat transaksi yang dibatalkan, pelanggan tanpa identitas, baris yang tercatat dua kali, biaya ongkos kirim yang bercampur dengan penjualan barang, serta nilai yang sangat ekstrem. Apabila data seperti ini langsung dianalisis, hasilnya dapat menyesatkan.

Pada praktikum ini penulis berperan sebagai data engineer sekaligus data scientist. Penulis membangun pipeline data dari hulu ke hilir menggunakan dataset publik Online Retail II yang tersedia di Kaggle dan UCI Machine Learning Repository. Data hasil pipeline kemudian digunakan untuk melakukan segmentasi pelanggan dengan metode RFM (Recency, Frequency, Monetary) dan algoritma K-Means.

## 1.2 Rumusan Masalah

Berdasarkan latar belakang tersebut, rumusan masalah dalam praktikum ini adalah sebagai berikut.

1. Bagaimana merancang dan membangun pipeline data yang dapat dijalankan ulang tanpa menghasilkan duplikasi, menolak data yang tidak valid, dan dapat diorkestrasi secara terjadwal?
2. Bagaimana tren pendapatan bulanan, pola musiman, dan tingkat pembatalan transaksi pada dataset Online Retail II?
3. Negara dan produk apa yang paling berkontribusi terhadap pendapatan, serta kapan transaksi paling banyak terjadi?
4. Kelompok pelanggan apa saja yang terbentuk berdasarkan nilai RFM, berapa kontribusi pendapatan masing-masing kelompok, dan tindakan apa yang sesuai untuk setiap kelompok?

## 1.3 Tujuan

Tujuan dari praktikum ini adalah:

1. Membangun pipeline data end-to-end yang meliputi ingestion, validasi, transformasi, penyimpanan analitik, dan orkestrasi.
2. Menerapkan kontrak data dan pengujian otomatis untuk menjaga kualitas data.
3. Menerapkan pemantauan, notifikasi kegagalan, serta CI/CD dan deployment yang dapat direproduksi.
4. Menghasilkan analisis eksploratif dan segmentasi pelanggan yang dapat ditelusuri kembali ke data hasil pipeline.

## 1.4 Batasan Masalah

Batasan masalah dalam praktikum ini adalah:

1. Dataset utama yang digunakan adalah Online Retail II periode 1 Desember 2009 sampai 9 Desember 2011.
2. Data pendukung berupa kurs harian GBP terhadap USD dan EUR yang diambil dari Frankfurter API.
3. Pipeline dijalankan dalam mode batch, tidak menggunakan streaming.
4. Penyimpanan analitik menggunakan DuckDB, dan orkestrasi menggunakan Apache Airflow 2.10.
5. Segmentasi hanya dilakukan untuk pelanggan yang memiliki Customer ID.

## 1.5 Manfaat

Hasil praktikum ini diharapkan dapat memberikan gambaran penerapan alur kerja pemrosesan data yang lengkap, mulai dari data mentah sampai menjadi informasi yang dapat digunakan untuk pengambilan keputusan. Bagi pihak bisnis, hasil segmentasi dapat dijadikan dasar dalam menentukan strategi pemasaran yang berbeda untuk setiap kelompok pelanggan.

# BAB II DASAR TEORI

## 2.1 Data Processing Workflow dan ETL

Data processing workflow adalah rangkaian tahapan yang mengubah data mentah menjadi data yang siap dianalisis. Salah satu pola yang umum digunakan adalah ETL (Extract, Transform, Load), yaitu mengambil data dari sumber, mengubahnya sesuai kebutuhan, lalu memuatnya ke penyimpanan tujuan. Pada praktiknya data sering disimpan secara bertingkat, misalnya lapisan data mentah (raw), lapisan data yang sudah divalidasi, dan lapisan data siap analisis. Dengan cara ini setiap tahap dapat diperiksa dan diulang apabila terjadi kesalahan.

Dua sifat penting yang harus dimiliki pipeline adalah idempotent dan incremental. Idempotent berarti pipeline yang dijalankan berulang kali dengan input yang sama akan memberikan hasil yang sama tanpa duplikasi. Incremental berarti pipeline hanya memproses data baru, biasanya dengan bantuan penanda posisi terakhir yang disebut watermark.

## 2.2 Kualitas Data dan Kontrak Data

Kualitas data menggambarkan sejauh mana data sesuai dengan kebutuhan penggunaannya, misalnya dari sisi kelengkapan, kebenaran tipe, konsistensi, dan keunikan. Kontrak data (data contract) adalah kesepakatan tertulis tentang struktur dan aturan data, seperti nama kolom, tipe data, kolom wajib, rentang nilai, dan aturan bisnis. Data yang tidak memenuhi kontrak dapat ditolak atau dipindahkan ke area karantina (quarantine) beserta alasan penolakannya, sehingga tidak masuk ke penyimpanan analitik.

## 2.3 Data Warehouse dan Star Schema

Data warehouse adalah penyimpanan data yang dirancang untuk keperluan analisis. Menurut Kimball dan Ross (2013), model dimensional memisahkan data menjadi tabel fakta yang berisi ukuran atau angka transaksi, dan tabel dimensi yang berisi konteks seperti waktu, pelanggan, dan produk. Star schema adalah bentuk model dimensional dengan satu tabel fakta di tengah yang terhubung langsung ke beberapa tabel dimensi. Pada praktikum ini digunakan DuckDB, yaitu basis data analitik berorientasi kolom yang berjalan secara embedded (Raasveldt dan Mühleisen, 2019).

## 2.4 Apache Airflow

Apache Airflow adalah platform untuk menyusun, menjadwalkan, dan memantau alur kerja. Alur kerja ditulis dalam bentuk DAG (Directed Acyclic Graph), yaitu kumpulan task yang memiliki urutan ketergantungan dan tidak membentuk siklus. Airflow menyediakan fitur penjadwalan, eksekusi manual, pengulangan otomatis (retry), dan callback ketika task gagal.

## 2.5 CI/CD dan Docker

Continuous Integration (CI) adalah praktik menjalankan pemeriksaan kode secara otomatis, seperti linting dan pengujian, setiap kali ada perubahan kode. Continuous Delivery/Deployment (CD) melanjutkan proses tersebut sampai aplikasi siap atau langsung dipasang di lingkungan tujuan. Docker digunakan untuk membungkus aplikasi beserta seluruh dependensinya ke dalam image, sedangkan Docker Compose digunakan untuk menjalankan beberapa layanan sekaligus dengan konfigurasi yang sama di setiap komputer.

## 2.6 Analisis RFM

RFM adalah metode untuk menilai pelanggan berdasarkan perilaku transaksinya (Hughes, 1994). Recency menyatakan berapa lama sejak pelanggan terakhir berbelanja, Frequency menyatakan berapa kali pelanggan berbelanja, dan Monetary menyatakan total nilai belanja pelanggan. Chen dkk. (2012) menggunakan RFM yang dikombinasikan dengan K-Means untuk melakukan segmentasi pelanggan pada data toko online yang sama dengan dataset praktikum ini.

## 2.7 Algoritma K-Means dan Evaluasinya

K-Means adalah algoritma pengelompokan yang membagi data ke dalam k cluster dengan cara meminimalkan jumlah kuadrat jarak setiap data ke pusat cluster-nya (MacQueen, 1967). Jumlah cluster ditentukan sebelum proses dimulai, sehingga diperlukan ukuran evaluasi untuk memilih nilai k. Ukuran yang digunakan pada praktikum ini adalah:

1. Inertia, yaitu jumlah kuadrat jarak data ke pusat cluster. Nilai ini dipakai pada metode elbow.
2. Silhouette coefficient, dengan rentang -1 sampai 1. Semakin besar nilainya, semakin baik pemisahan antar-cluster (Rousseeuw, 1987).
3. Davies-Bouldin Index, yaitu perbandingan antara sebaran di dalam cluster dan jarak antar-cluster. Semakin kecil nilainya, semakin baik (Davies dan Bouldin, 1979).
4. Adjusted Rand Index (ARI), digunakan untuk mengukur kemiripan dua hasil pengelompokan (Hubert dan Arabie, 1985). Pada praktikum ini ARI dipakai untuk menguji kestabilan cluster terhadap sampel bootstrap.

## 2.8 Analytics Engineering dan dbt

Analytics engineering adalah praktik mengelola transformasi data analitik dengan cara kerja rekayasa perangkat lunak, yaitu kode yang tersimpan di repository, modular, teruji, dan terdokumentasi. Salah satu alat yang banyak digunakan adalah dbt (data build tool). Dengan dbt, setiap tabel atau view analitik ditulis sebagai sebuah model berupa query SELECT. Model dapat merujuk model lain dengan fungsi ref() dan merujuk tabel di luar dbt dengan fungsi source(), sehingga dbt dapat menyusun urutan eksekusi secara otomatis dalam bentuk DAG. dbt juga menyediakan pengujian data, yaitu generic test seperti unique, not_null, relationships, dan accepted_values yang ditulis di file YAML, serta singular test berupa query yang dianggap gagal jika mengembalikan baris (dbt Labs, 2025). Perintah dbt build menjalankan model dan pengujian sesuai urutan ketergantungan, dan model yang bergantung pada pengujian yang gagal tidak akan dibangun.

# BAB III METODOLOGI DAN PERANCANGAN

## 3.1 Dataset

Dataset utama yang digunakan adalah Online Retail II. Dataset ini berisi transaksi sebuah perusahaan grosir online di Inggris yang menjual barang hadiah dan dekorasi. Sebagian besar pelanggannya adalah pedagang grosir. Data diunduh dari Kaggle dan merupakan salinan dari UCI Machine Learning Repository. Sebagai data pendukung digunakan kurs harian dari Frankfurter API yang bersumber dari European Central Bank. Rincian kedua sumber data ditunjukkan pada Tabel 3.1.

Tabel 3.1 Sumber data yang digunakan

| Atribut | Dataset utama | Data pendukung |
|---|---|---|
| Nama | Online Retail II | Kurs harian GBP ke USD dan EUR |
| Tautan | [kaggle.com/datasets/mashlyn/online-retail-ii-uci](https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci), salinan dari [archive.ics.uci.edu/dataset/502](https://archive.ics.uci.edu/dataset/502/online+retail+ii) | [api.frankfurter.dev](https://api.frankfurter.dev) |
| Pemilik / penerbit | Daqing Chen, London South Bank University, dipublikasikan oleh UCI Machine Learning Repository | European Central Bank (data kurs), Frankfurter (API) |
| Lisensi | CC BY 4.0 | Bebas digunakan dengan mencantumkan sumber |
| Tanggal akses | 2026-12-03 | 2026-12-03 |
| Periode data | 1 Desember 2009 sampai 9 Desember 2011 | 30 Oktober 2009 sampai 30 Desember 2011 |
| Unit observasi | Satu baris barang dalam satu invoice | Satu kurs per hari kerja per mata uang |
| Ukuran | 1.067.371 baris, 8 kolom, 94,9 MB | 1.118 baris |

Kolom pada dataset utama terdiri dari Invoice, StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, dan Country. Nomor invoice yang diawali huruf C menandakan pembatalan, sedangkan awalan A menandakan penyesuaian piutang. Untuk memastikan file yang diproses tidak berubah, pipeline mencatat nilai hash SHA-256 file, yaitu 32569a66f3842a82.

Gambar 3.1 menunjukkan sepuluh baris pertama file mentah yang menjadi input pipeline. Dari potongan ini sudah terlihat beberapa hal yang perlu ditangani pada tahap transformasi. Customer ID tersimpan sebagai bilangan desimal (13085.0), beberapa deskripsi memiliki spasi di awal atau akhir teks (" WHITE CHERRY LIGHTS", "CAT BOWL "), dan sebagian deskripsi mengandung tanda kutip atau koma sehingga diapit tanda kutip ganda. Setiap baris mewakili satu barang dalam satu invoice, sehingga satu invoice dapat terdiri dari banyak baris.

![Gambar 3.1 Sepuluh baris pertama file mentah (input)](figures/screen_input_raw_csv.png)

Input kedua adalah respons JSON dari Frankfurter API. Gambar 3.2 menunjukkan contoh permintaan untuk tanggal 1 sampai 4 November 2011 dengan mata uang dasar GBP. Setiap tanggal berisi kurs 1 GBP terhadap USD dan EUR. Kurs hanya tersedia pada hari kerja, sehingga transaksi pada akhir pekan menggunakan kurs hari kerja terakhir sebelumnya.

![Gambar 3.2 Respons Frankfurter API untuk kurs GBP ke USD dan EUR (input)](figures/screen_input_fx_api.png)

## 3.2 Profil Awal dan Keterbatasan Data

Sebelum pipeline dibangun, penulis melakukan profiling terhadap data mentah. Hasilnya menunjukkan beberapa masalah kualitas data sebagai berikut.

1. Sebanyak 243.007 baris (22,8%) tidak memiliki Customer ID dan 4.382 baris tidak memiliki deskripsi produk.
2. Terdapat sekitar 34 ribu baris duplikat. Sebagian besar berasal dari dua sheet pada file asli UCI yang periodenya tumpang tindih pada Desember 2010.
3. Terdapat 6.207 baris dengan harga 0, 5 baris dengan harga negatif, dan 6 invoice berawalan A.
4. Terdapat 3.457 baris dengan jumlah barang negatif yang bukan invoice pembatalan. Baris ini merupakan penyesuaian stok.
5. Terdapat lebih dari 60 kode yang bukan produk, misalnya POST (ongkos kirim), DOT, M (manual), dan BANK CHARGES.
6. Penulisan nama negara belum seragam, misalnya EIRE, RSA, USA, dan Unspecified.
7. Terdapat nilai ekstrem, misalnya pembelian 80.995 unit yang langsung dibatalkan.

Selain masalah tersebut, dataset ini memiliki beberapa keterbatasan. Sebagian besar pelanggan adalah pedagang grosir, sehingga hasil analisis tidak menggambarkan konsumen ritel. Sebanyak 85,5% pendapatan berasal dari Inggris, dan beberapa negara hanya diwakili oleh sedikit pelanggan. Data bulan Desember 2011 hanya sampai tanggal 9. Dataset juga tidak memiliki data biaya, margin, maupun demografi pelanggan, sehingga nilai pelanggan diukur dari pendapatan, bukan dari keuntungan.

## 3.3 Arsitektur Sistem

Arsitektur sistem yang dibangun ditunjukkan pada Gambar 3.3. Data dari Kaggle dan Frankfurter API diambil oleh modul ingestion, lalu disimpan secara bertingkat. Lapisan landing berisi file asli. Lapisan raw berisi data dalam format Parquet yang dipartisi per bulan invoice. Data kemudian divalidasi; data yang valid masuk ke lapisan validated, sedangkan data yang tidak valid masuk ke lapisan quarantine. Setelah melalui transformasi, data disimpan di lapisan staging lalu dimuat ke DuckDB. Di atas DuckDB dijalankan modul analitik dan monitoring. Seluruh proses diatur oleh Apache Airflow, sedangkan GitHub Actions dan Docker Compose digunakan untuk CI/CD dan deployment.

![Gambar 3.3 Arsitektur dan aliran data pipeline](../docs/architecture.png)

## 3.4 Pertimbangan Pemilihan Arsitektur

Pemilihan arsitektur didasarkan pada karakteristik data dan kebutuhan analisis. Perbandingan dengan alternatif yang dipertimbangkan dapat dilihat pada Tabel 3.2.

Tabel 3.2 Pertimbangan pemilihan arsitektur

| Keputusan | Alternatif | Alasan |
|---|---|---|
| Batch per bulan | Streaming | Sumber data berupa file yang diperbarui berkala dan analisis segmentasi cukup diperbarui harian, sehingga streaming tidak diperlukan. |
| Penyimpanan bertingkat dalam Parquet | Langsung memuat CSV ke database | Setiap lapisan dapat diperiksa dan diulang. Parquet juga lebih kecil; file CSV 95 MB menjadi sekitar 15 MB. |
| DuckDB | PostgreSQL | Ukuran data sekitar satu juta baris cukup ditangani DuckDB tanpa perlu menjalankan server database terpisah. |
| Apache Airflow | Cron | Airflow menyediakan retry, callback, antarmuka web, serta eksekusi manual dengan parameter. |
| Kontrak data dalam YAML | Great Expectations | Lebih ringan, mudah dibaca, dan aturannya dapat diuji dengan unit test. |

## 3.5 Perangkat yang Digunakan

Perangkat lunak dan pustaka yang digunakan dalam praktikum ini ditunjukkan pada Tabel 3.3.

Tabel 3.3 Perangkat lunak yang digunakan

| Perangkat | Versi | Kegunaan |
|---|---|---|
| Python | 3.12 | Bahasa pemrograman utama |
| pandas, PyArrow | 3.0 / 23.0 | Pengolahan data dan format Parquet |
| DuckDB | 2.0 | Penyimpanan analitik (data warehouse) |
| scikit-learn | 1.6 | Algoritma K-Means dan evaluasi cluster |
| matplotlib | 3.11 | Visualisasi data |
| dbt-core, dbt-duckdb | 1.12 / 1.11 | Transformasi SQL dan pengujian lapisan mart (analytics engineering) |
| Apache Airflow | 2.10.2 | Orkestrasi pipeline |
| PostgreSQL | 16 | Basis data metadata Airflow (Docker) |
| Docker, Docker Compose | 29.8 / 2.40 | Deployment |
| GitHub Actions | - | Continuous Integration |
| pytest, ruff | 9.0 / 0.17 | Pengujian dan linting |

## 3.6 Tahapan Pengerjaan

Tahapan pengerjaan praktikum adalah sebagai berikut.

1. Memilih dataset dan merumuskan pertanyaan analitik.
2. Melakukan profiling data mentah untuk mengetahui masalah kualitas data.
3. Merancang arsitektur, kontrak data, dan star schema.
4. Mengimplementasikan modul ingestion, validasi, transformasi, pemuatan ke warehouse, dan model dbt untuk lapisan mart.
5. Menyusun DAG Airflow, pengujian otomatis, monitoring, dan alerting.
6. Menyiapkan CI/CD dan Docker Compose.
7. Melakukan analisis eksploratif dan segmentasi pelanggan.
8. Mengevaluasi hasil dan menyusun laporan.

# BAB IV IMPLEMENTASI DAN PEMBAHASAN

## 4.1 Data Ingestion

Modul ingestion untuk dataset utama terdapat pada file src/ingestion/retail_source.py. Modul ini mengunduh dataset menggunakan Kaggle API. Apabila kredensial Kaggle tidak tersedia, modul akan mengunduh dari arsip resmi UCI sebagai cadangan. Setiap file yang diunduh dicatat dalam sebuah manifest yang berisi URL sumber, penerbit, lisensi, ukuran file, nilai SHA-256, dan waktu unduh. Jika file dan manifest sudah ada, proses unduh dilewati. Jika nilai SHA-256 berubah, berarti sumber data diperbarui, dan pipeline akan memproses ulang seluruh data.

File CSV kemudian dipecah berdasarkan bulan invoice dan disimpan dalam format Parquet di folder raw/online_retail/invoice_month=YYYY-MM. Pada lapisan ini nilai data disimpan apa adanya sebagai teks, ditambah kolom keterlacakan (lineage) berupa ID run, nama file sumber, nilai hash, waktu ingestion, dan nomor baris pada file sumber.

Untuk incremental loading, pipeline menyimpan dua watermark. Watermark ingested_until menyimpan bulan terakhir yang sudah masuk ke lapisan raw, sedangkan loaded_until menyimpan bulan terakhir yang sudah berhasil dimuat ke warehouse. Tahap setelah ingestion hanya memproses bulan yang berada di antara kedua watermark tersebut. Pada pengujian, run pertama dibatasi sampai Desember 2010 sehingga memuat 13 bulan. Run kedua hanya memuat 12 bulan pada tahun 2011. Run ketiga tidak memuat data baru dan selesai dalam 42,3 detik.

Modul ingestion untuk data kurs terdapat pada file src/ingestion/fx_api.py. Modul ini memenuhi kebutuhan pengambilan data dari API sebagai berikut.

1. Pagination: rentang tanggal dibagi per tahun, sehingga terdapat tiga kali permintaan.
2. Rate limit: terdapat jeda minimum antar-permintaan, dan header Retry-After diikuti apabila server mengembalikan status 429.
3. Timeout: setiap permintaan memiliki batas waktu 20 detik.
4. Retry dan backoff: permintaan yang gagal karena gangguan jaringan, status 429, atau status 5xx diulang maksimal lima kali dengan jeda yang semakin lama (exponential backoff).
5. Incremental loading: tanggal terakhir yang sudah diambil disimpan sebagai watermark. Data baru digabung berdasarkan tanggal dan mata uang sehingga tidak terjadi duplikasi.
6. Kegagalan jaringan: jika API tidak dapat diakses tetapi data kurs sebelumnya tersedia, pipeline tetap berjalan menggunakan data tersebut dan mengirim peringatan. Jika data sebelumnya tidak tersedia, task dinyatakan gagal.

## 4.2 Kontrak Data dan Validasi

Kontrak data disimpan pada file config/data_contract.yml. Kontrak ini mendefinisikan nama kolom, tipe data, kolom wajib, aturan nilai, tingkat aturan, dan batas kualitas per batch. Aturan bertingkat reject menyebabkan baris dipindahkan ke quarantine. Aturan bertingkat warn hanya dicatat, sedangkan barisnya tetap diproses. Satu batch bulanan dinyatakan gagal apabila lebih dari 5% barisnya ditolak atau jumlah barisnya kurang dari 100.

Proses validasi dilakukan dalam beberapa langkah. Pertama, pipeline memeriksa apakah semua kolom yang disepakati tersedia. Jika ada kolom yang hilang, batch langsung dihentikan karena terjadi perubahan skema (schema drift). Kedua, setiap kolom dikonversi ke tipe data yang sesuai. Nilai yang tidak dapat dikonversi dianggap melanggar aturan tipe. Ketiga, aturan kolom wajib dan aturan bisnis diterapkan. Baris yang melanggar disimpan di folder quarantine bersama daftar aturan yang dilanggar. Terakhir, hasil setiap aturan dicatat di tabel audit.dq_results. Hasil pemeriksaan tiap aturan pada seluruh data ditunjukkan pada Tabel 4.1.

Tabel 4.1 Hasil pemeriksaan aturan kontrak data

| Aturan | Tingkat | Baris gagal | Persentase |
|---|---|---|---|
| customer_id_present | warn | 243.007 | 22,767% |
| price_positive | reject | 6.207 | 0,582% |
| stock_code_format | warn | 6.093 | 0,571% |
| description_present | warn | 4.382 | 0,411% |
| negative_qty_is_cancellation | reject | 3.457 | 0,324% |
| invoice_format | reject | 6 | 0,001% |
| price_non_negative | reject | 5 | 0,000% |
| cancellation_has_negative_qty | reject | 1 | 0,000% |
| customer_id_range | warn | 0 | 0,000% |
| invoice_date_range | reject | 0 | 0,000% |
| quantity_non_zero | reject | 0 | 0,000% |
| quantity_range | reject | 0 | 0,000% |
| type_* dan required_* (dari skema) | reject | 0 | 0,000% |

Secara keseluruhan terdapat 6.209 baris (0,58%) yang dikarantina. Persentase penolakan bulanan tertinggi adalah 1,81% (2010-02), masih jauh di bawah batas 5%. Penyebab terbanyak adalah harga bernilai 0, yang umumnya merupakan penyesuaian stok atau barang rusak, sebagaimana terlihat pada Gambar 4.1.

![Gambar 4.1 Jumlah baris yang dikarantina per aturan](figures/dq_quarantine_reasons.png)

## 4.3 Pembersihan dan Transformasi Data

Proses pembersihan dan transformasi terdapat pada file src/transformation/clean.py. Langkah-langkah yang dilakukan adalah sebagai berikut.

1. Menghapus baris yang identik pada delapan kolom data. Sebanyak 34.147 baris duplikat dihapus.
2. Menyeragamkan teks, yaitu menghapus spasi berlebih, mengubah kode produk dan deskripsi menjadi huruf kapital, serta menyeragamkan nama negara. Contohnya EIRE menjadi Ireland, RSA menjadi South Africa, dan USA menjadi United States.
3. Menetapkan tipe data sesuai kontrak. Misalnya Customer ID "13085.0" diubah menjadi bilangan bulat 13085.
4. Menambahkan penanda (flag) sebagai pengganti penghapusan data. Penanda tersebut adalah is_cancellation untuk 19.103 baris pembatalan, is_non_product untuk 5.763 baris jasa seperti ongkos kirim dan biaya bank, serta is_outlier untuk 96 baris dengan jumlah barang lebih dari 5.000 atau harga lebih dari £5.000.
5. Menangani nilai kosong. Transaksi tanpa Customer ID dihubungkan ke pelanggan "guest" dengan customer_key 0, yaitu sebanyak 229.200 baris. Deskripsi yang kosong diisi dengan deskripsi yang paling sering muncul untuk kode produk yang sama.
6. Menggabungkan data transaksi dengan kurs berdasarkan tanggal invoice. Untuk hari libur dan akhir pekan digunakan kurs hari kerja terakhir. Hasilnya adalah nilai penjualan dalam USD dan EUR.

Setiap keputusan pembersihan memengaruhi hasil analisis. Pengaruh tersebut diukur dengan membandingkan jumlah baris, pendapatan bersih, dan jumlah pelanggan pada setiap tahap, seperti terlihat pada Tabel 4.2.

Tabel 4.2 Pengaruh tahapan pembersihan terhadap data

| Tahap | Jumlah baris | Pendapatan bersih (£) | Perubahan terhadap data mentah | Pelanggan |
|---|---|---|---|---|
| Data mentah (hasil unduhan) | 1.067.371 | 19.287.251 | 0,0% | 5.942 |
| Setelah validasi dan penghapusan duplikat | 1.027.015 | 19.002.774 | -1,5% | 5.939 |
| Tanpa baris jasa (ongkos kirim, biaya) | 1.021.252 | 18.927.421 | -1,9% | 5.875 |
| Tanpa outlier ekstrem | 1.021.216 | 18.881.092 | -2,1% | 5.875 |
| Hanya pelanggan ber-ID (input segmentasi) | 794.127 | 16.312.286 | -15,4% | 5.875 |

Validasi dan penghapusan duplikat menurunkan pendapatan sekitar 1,5% dari £19,29 juta. Tanpa langkah ini, pendapatan dan frekuensi belanja pelanggan akan terhitung lebih besar, terutama pada Desember 2010. Transaksi pembatalan tidak dihapus, melainkan dikurangkan dari nilai belanja pelanggan. Jika pembatalan dihapus, pelanggan yang sering mengembalikan barang akan terlihat lebih bernilai daripada yang sebenarnya.

Baris jasa dikeluarkan dari analisis produk dan pelanggan karena bukan penjualan barang. Outlier ekstrem hanya berjumlah 96 baris, tetapi nilainya sekitar £46 ribu dan sebagian besar berpasangan dengan transaksi pembatalannya. Dengan mengeluarkan outlier, satu transaksi yang salah input tidak akan menggeser pusat cluster. Untuk segmentasi hanya digunakan pelanggan yang memiliki ID, dengan total pendapatan £16,31 juta dari £18,88 juta. Pendapatan pelanggan guest tetap digunakan pada analisis tren.

## 4.4 Pemodelan Data

Data hasil transformasi disimpan di DuckDB dengan model star schema. Grain atau tingkat detail tabel fakta adalah satu baris barang dalam satu invoice. Struktur star schema ditunjukkan pada Gambar 4.2, sedangkan jumlah baris setiap tabel ditunjukkan pada Tabel 4.3.

![Gambar 4.2 Star schema data warehouse](../docs/star_schema.png)

Tabel 4.3 Tabel pada data warehouse

| Tabel | Jumlah baris | Keterangan |
|---|---|---|
| fact_sales | 1.027.015 | Jumlah barang, harga, nilai penjualan dalam GBP, USD, dan EUR, penanda transaksi, serta kolom lineage |
| dim_date | 761 | Kalender 1 Desember 2009 sampai 31 Desember 2011 |
| dim_customer | 5.940 | Data pelanggan, termasuk pelanggan guest |
| dim_product | 4.759 | Kode produk, deskripsi, dan jenis (barang atau jasa) |
| dim_country | 43 | Nama negara, wilayah, dan status domestik |

Tabel dimensi menggunakan Slowly Changing Dimension tipe 1. Kunci baru diberi nomor lanjutan dari kunci terbesar, sedangkan atribut lama diperbarui dengan nilai terbaru. Tabel fakta dimuat dengan cara menghapus data bulan yang diproses lalu memasukkannya kembali. Dengan cara ini, menjalankan ulang bulan yang sama tidak akan menggandakan data. Skema audit menyimpan catatan eksekusi task, hasil pemeriksaan kualitas, dan jumlah baris pada setiap lapisan.

Gambar 4.3 menunjukkan isi tabel dw.fact_sales hasil pipeline untuk delapan baris pertama. Baris-baris ini berasal dari invoice 489434 yang sama dengan baris pertama file mentah pada Gambar 3.1, sehingga data dapat ditelusuri dari input sampai output. Nilai amount_gbp merupakan hasil perkalian quantity dan unit_price_gbp, misalnya 12 × £6,95 = £83,40. Nilai amount_usd dihitung menggunakan kurs pada tanggal transaksi, sedangkan kolom is_cancel dan invoice_month merupakan penanda dan kunci partisi yang ditambahkan pada tahap transformasi.

![Gambar 4.3 Contoh isi tabel dw.fact_sales di DuckDB (output)](figures/screen_output_fact_sales.png)

Lapisan analitik di atas star schema dibangun menggunakan dbt. Proyek dbt terdapat pada folder dbt/ dan menggunakan adapter dbt-duckdb, sehingga dbt menulis ke file DuckDB yang sama dengan pipeline. Pembagian tugasnya adalah sebagai berikut: pemuatan star schema yang bersifat inkremental dan menggunakan surrogate key tetap ditangani Python, sedangkan seluruh transformasi SQL untuk analisis ditangani dbt. Struktur proyek dbt adalah sebagai berikut.

```
dbt/
  dbt_project.yml                  konfigurasi proyek
  profiles.yml                     koneksi ke DuckDB
  models/sources.yml               star schema + tes
  models/intermediate/v_sales.sql  view fakta + dimensi
  models/marts/monthly_sales.sql   KPI bulanan
  models/marts/country_sales.sql   penjualan per negara
  models/marts/product_sales.sql   penjualan per produk
  models/*/schema.yml              dokumentasi + tes
  macros/analysable.sql            filter bersama
  tests/generic/value_between.sql  tes rentang nilai
  tests/assert_*.sql               tes rekonsiliasi
```

Model dbt menghasilkan 4 objek, yaitu view dw.v_sales dan tabel mart.monthly_sales, mart.country_sales, serta mart.product_sales. Setiap model merujuk sumbernya melalui source() dan ref(), sehingga dbt menyusun urutan eksekusinya sendiri. Kondisi filter yang dipakai bersama, yaitu hanya barang dagangan dan bukan outlier, ditulis sekali dalam bentuk macro. Pada run terakhir dbt menjalankan 44 pengujian dengan 0 kegagalan. Pengujian tersebut meliputi kunci unik dan tidak kosong, relasi foreign key antara fakta dan dimensi, nilai yang diperbolehkan pada product_type, rentang nilai cancellation_rate antara 0 dan 1, serta dua singular test. Singular test pertama memastikan total pendapatan ketiga mart sama dengan total pendapatan pada tabel fakta, sedangkan yang kedua memastikan setiap bulan pada tabel fakta muncul di mart bulanan. Tabel hasil segmentasi (mart.customer_segments) tetap dibuat oleh modul Python karena berisi hasil model K-Means.

Bagian akhir output perintah dbt build ditunjukkan pada Gambar 4.4. Seluruh 48 node, yaitu 4 model dan 44 pengujian, berstatus PASS. Kedua singular test, yaitu rekonsiliasi total pendapatan mart dengan tabel fakta dan kelengkapan bulan pada mart bulanan, juga berhasil sehingga isi mart konsisten dengan tabel fakta.

![Gambar 4.4 Output perintah dbt build (bagian akhir)](figures/screen_output_dbt_build.png)

Contoh hasil mart.monthly_sales untuk dua belas bulan terakhir ditunjukkan pada Gambar 4.5. Setiap baris berisi pendapatan bersih dalam GBP dan USD, jumlah order, jumlah pelanggan aktif, rata-rata nilai order, dan persentase pembatalan. Pendapatan November 2011 merupakan yang tertinggi, sedangkan Desember 2011 rendah karena data hanya sampai tanggal 9. Tabel inilah yang menjadi sumber grafik tren pada subbab 4.10.

![Gambar 4.5 Contoh isi tabel mart.monthly_sales (output dbt)](figures/screen_output_monthly_sales.png)

## 4.5 Orkestrasi dengan Apache Airflow

Pipeline diorkestrasi menggunakan DAG bernama online_retail_pipeline pada file dags/online_retail_pipeline.py. DAG ini terdiri dari 12 task. Task prepare dijalankan pertama kali, kemudian task ingest_retail dan ingest_fx berjalan secara paralel. Setelah itu task validate, transform, load_warehouse, warehouse_checks, build_marts, segmentation, eda_report, health_report, dan end dijalankan secara berurutan. Susunan DAG ditunjukkan pada Gambar 4.6.

![Gambar 4.6 Susunan task pada DAG online_retail_pipeline](../docs/dag_graph.png)

DAG dijadwalkan berjalan setiap hari pukul 02.00 UTC. Pipeline juga dapat dijalankan secara manual melalui tombol Trigger DAG pada antarmuka Airflow atau melalui perintah berikut.

```
airflow dags trigger online_retail_pipeline --conf '{"until_month": "2010-12"}'
python -m src.pipeline run
```

Task build_marts menjalankan perintah dbt build. Jika salah satu pengujian dbt gagal, model setelahnya tidak dibangun dan task dinyatakan gagal, sehingga task segmentation dan analisis berikutnya tidak menggunakan mart yang salah. Hasil setiap pengujian dbt juga dicatat di tabel audit.dq_results dengan layer dbt. Parameter yang dapat diberikan adalah until_month, full_refresh, dan force_download. Setiap task diatur agar diulang dua kali apabila gagal, dengan jeda yang semakin lama. Ketika task gagal atau diulang, Airflow memanggil fungsi callback yang mengirimkan notifikasi. Semua task dibuat aman untuk dijalankan ulang, karena data ditulis dengan cara menimpa partisi, menghapus lalu memasukkan ulang data, atau membangun ulang tabel. Watermark loaded_until hanya diperbarui setelah proses load berhasil.

Pipeline telah dijalankan menggunakan perintah airflow dags test, dan seluruh 12 task berstatus success. Potongan log eksekusi adalah sebagai berikut.

```
INFO - Marking task as SUCCESS. dag_id=online_retail_pipeline, task_id=ingest_retail
INFO - Marking task as SUCCESS. dag_id=online_retail_pipeline, task_id=validate
INFO - Marking task as SUCCESS. dag_id=online_retail_pipeline, task_id=load_warehouse
INFO - Marking task as SUCCESS. dag_id=online_retail_pipeline, task_id=segmentation
INFO - DagRun Finished: dag_id=online_retail_pipeline, state=success
```

Secara keseluruhan pipeline telah dijalankan sebanyak 6 kali, termasuk run inkremental, run ulang, simulasi kegagalan, dan pemulihan. Seluruh run tercatat pada tabel audit.task_runs.

## 4.6 Pengujian

Pengujian otomatis dibuat menggunakan pytest dan dibagi menjadi tiga kelompok, yaitu unit test, data quality test, dan pengujian DAG. Rincian pengujian ditunjukkan pada Tabel 4.4.

Tabel 4.4 Daftar pengujian otomatis

| Kelompok | File | Hal yang diuji |
|---|---|---|
| Unit test | test_contract.py | Setiap aturan kontrak data, perubahan skema, dan batas kualitas batch |
| Unit test | test_transform.py | Penghapusan duplikat, penyeragaman teks, penanda, dan penggabungan kurs |
| Unit test | test_fx_api.py | Retry, backoff, Retry-After, pagination, watermark, dan cadangan saat API gagal |
| Unit test | test_ingestion_retail.py | Watermark, ingestion ulang tanpa duplikasi, dan kolom lineage |
| Unit test | test_monitoring.py | Deteksi anomali volume, rekonsiliasi lapisan, dan pengiriman alert |
| Data quality | test_pipeline_quality.py | Menjalankan pipeline pada data sampel lalu memeriksa kualitas hasilnya |
| DAG | test_dag_integrity.py | DAG dapat dibaca, susunan task, ketergantungan, serta pengaturan retry dan callback |
| dbt | dbt/models/*.yml, dbt/tests/ | Pengujian source, model, dan rekonsiliasi mart yang dijalankan oleh dbt build |

Seluruh 69 pengujian pytest berhasil dan pemeriksaan kode dengan ruff tidak menemukan kesalahan. Pengujian data quality juga memastikan bahwa dbt build berjalan dan seluruh pengujian dbt berhasil. Selain pengujian tersebut, pipeline menjalankan 12 pemeriksaan kualitas setiap kali selesai memuat data ke warehouse. Hasil pemeriksaan terakhir ditunjukkan pada Tabel 4.5.

Bagian akhir output pytest ditunjukkan pada Gambar 4.7. Seluruh pengujian berstatus PASSED, termasuk pengujian penanganan kegagalan API seperti retry, batas permintaan (Retry-After), dan penggunaan data cadangan ketika API tidak dapat diakses.

![Gambar 4.7 Output pytest (bagian akhir)](figures/screen_output_pytest.png)

Tabel 4.5 Hasil pemeriksaan kualitas setelah data dimuat

| Pengecekan | Jumlah pelanggaran |
|---|---|
| fact_pk_unique | 0 |
| fk_customer | 0 |
| fk_product | 0 |
| fk_country | 0 |
| fk_date | 0 |
| amount_consistency | 0 |
| fx_coverage | 0 |
| staging_fact_reconciliation | 0 |
| no_month_gaps | 0 |
| dim_product_unique_code | 0 |
| dim_customer_unique_id | 0 |
| cancellation_sign | 0 |

## 4.7 Lineage, Monitoring, dan Alerting

Setiap baris pada tabel fakta dapat ditelusuri ke baris asalnya melalui kolom sales_line_id yang berisi nama file dan nomor baris sumber, serta ke run yang memuatnya melalui kolom _batch_id. Tabel audit.layer_counts mencatat jumlah baris setiap bulan di setiap lapisan. Dari tabel ini dapat dipastikan bahwa jumlah baris raw sama dengan jumlah baris validated ditambah quarantine, jumlah baris staging sama dengan validated dikurangi duplikat, dan jumlah baris fact sama dengan staging untuk seluruh 25 bulan.

Monitoring dilakukan oleh task health_report yang menghasilkan laporan kesehatan pipeline. Laporan tersebut berisi status setiap run dan task, durasi eksekusi, daftar kegagalan, hasil pemeriksaan kualitas, rekonsiliasi antar-lapisan, waktu sejak data terakhir dimuat, dan deteksi anomali volume. Suatu bulan dianggap anomali apabila jumlah barisnya kurang dari 0,3 kali atau lebih dari 3 kali median enam bulan sebelumnya. Batas ini dipilih karena pada percobaan awal metode z-score menandai November 2010 sebagai anomali, padahal kenaikan tersebut merupakan pola musiman yang wajar. Status kesehatan pipeline terakhir adalah HEALTHY.

Untuk alerting, setiap tahap pipeline dicatat pada tabel audit.task_runs. Apabila terjadi kegagalan, notifikasi dengan tingkat ERROR ditulis ke file logs/alerts.jsonl dan log aplikasi. Notifikasi juga dapat dikirim secara otomatis ke Telegram Bot (melalui TELEGRAM_BOT_TOKEN dan TELEGRAM_CHAT_ID) serta webhook seperti Slack atau Discord (melalui ALERT_WEBHOOK_URL). Masalah yang tidak menghentikan pipeline, misalnya API kurs tidak dapat diakses tetapi data lama tersedia, dikirim dengan tingkat WARNING.

## 4.8 Simulasi Kegagalan dan Pemulihan

Untuk menguji penanganan kegagalan, penulis mensimulasikan kondisi ketika sistem sumber mengirimkan data bulan November 2011 tanpa kolom Price. Simulasi dijalankan dengan skrip scripts/demo_failure.py, dan hasilnya ditunjukkan pada potongan log berikut.

```
STEP 0  warehouse before: 1,027,015 fact rows
STEP 1  inject schema drift: drop column 'Price' from raw partition 2011-11
STEP 2  run the pipeline -> must fail in 'validate'
ERROR [pipeline.alerting] ALERT ERROR: Pipeline task 'validate' failed
        SchemaContractError: missing columns ['Price']
STEP 3  fact rows after failed run: 1,027,015 (unchanged: True)
STEP 4  recovery: python -m src.pipeline reingest 2011-11 + re-run
        fact rows after recovery: 1,027,015 (identical to before: True)
```

Kegagalan terdeteksi pada tahap validasi sebelum data masuk ke warehouse. Notifikasi ERROR tercatat dan status task tersimpan sebagai failed. Karena watermark loaded_until tidak berubah, isi warehouse tetap sama. Pemulihan dilakukan dengan memundurkan watermark lalu menjalankan pipeline kembali. Data bulan tersebut diambil ulang dari file landing dan dimuat ulang, dan jumlah baris akhir sama persis dengan kondisi sebelum kegagalan. Kegagalan pada API kurs, seperti timeout dan status 5xx, diuji pada test_fx_api.py.

## 4.9 CI/CD dan Deployment

Seluruh kode, konfigurasi, pengujian, dokumentasi, dan sampel data disimpan di repository Git. Data hasil pipeline dan file .env yang berisi kredensial tidak dimasukkan ke repository. Pipeline CI dibuat menggunakan GitHub Actions pada file .github/workflows/ci.yml dan terdiri dari empat job berikut.

1. lint-and-test: menjalankan ruff, memeriksa proyek dbt dengan dbt parse, lalu menjalankan pytest untuk unit test serta data quality test, termasuk dbt build. Pengujian menggunakan data sampel sehingga tidak memerlukan koneksi internet.
2. dag-tests: memasang Airflow 2.10.2 lalu menjalankan pengujian DAG.
3. docker-build: memeriksa konfigurasi Docker Compose, membangun image, dan menjalankan pipeline di dalam container.
4. publish: khusus untuk branch main, image diunggah ke GitHub Container Registry menggunakan token bawaan GitHub, sehingga tidak ada kredensial yang disimpan di repository.

Deployment menggunakan Dockerfile dengan basis image apache/airflow:2.10.2-python3.12. Di dalam image, dbt dipasang pada virtual environment tersendiri agar dependensinya tidak bertabrakan dengan dependensi Airflow, dan versi DuckDB-nya disamakan dengan versi yang dipakai pipeline. Deployment juga menggunakan file docker-compose.yml yang berisi layanan PostgreSQL, airflow-init, webserver, scheduler, dan layanan pipeline untuk eksekusi tanpa Airflow. Konfigurasi dibaca dari file .env, sedangkan file .env.example hanya berisi contoh tanpa nilai rahasia.

Alur perubahan kode dimulai ketika pengembang melakukan commit dan push ke repository. GitHub Actions kemudian menjalankan linting, pengujian, pembangunan image, dan uji coba pipeline di dalam container. Setelah perubahan digabung ke branch main, image baru diunggah ke registry. Di server, image tersebut diperbarui dengan perintah docker compose pull dan docker compose up -d, sehingga scheduler Airflow menggunakan kode terbaru pada run berikutnya.

Image Docker telah dibangun dan pipeline berhasil dijalankan di dalam container. Pada uji coba ini ditemukan bahwa DuckDB versi 1.1 yang terpasang pada image Airflow tidak mendukung salah satu bentuk query yang digunakan. Query tersebut kemudian diubah agar dapat berjalan di DuckDB versi 1 maupun 2. Setelah dbt ditambahkan, uji coba di dalam container diulang dan dbt build berhasil menjalankan seluruh model dan pengujiannya.

## 4.10 Analisis Eksploratif

Seluruh angka pada subbab ini dihitung dari tabel mart dan tabel fakta hasil pipeline.

### 4.10.1 Tren Pendapatan dan Pembatalan

Total pendapatan bersih dari penjualan barang setelah dikurangi pembatalan adalah £18,88 juta atau sekitar US$29,81 juta, yang berasal dari 39.511 order. Gambar 4.8 menunjukkan pola musiman yang kuat. Pendapatan mulai naik pada bulan September dan mencapai puncak pada bulan November, yaitu £1,38 juta pada tahun 2010 dan £1,43 juta pada tahun 2011 (naik 3,6%). Bulan September sampai November menyumbang 39% pendapatan tahun 2011. Pola ini sesuai dengan karakter usaha barang hadiah yang memasok toko menjelang Natal. Penurunan pada Desember 2011 terjadi karena data bulan tersebut hanya sampai tanggal 9.

![Gambar 4.8 Pendapatan bersih bulanan](figures/eda_monthly_revenue.png)

Rata-rata 15,9% invoice setiap bulan merupakan pembatalan, seperti terlihat pada Gambar 4.9. Nilai uang dari pembatalan relatif kecil, yaitu 1 sampai 6% dari pendapatan kotor setiap bulan, tetapi jumlah kejadiannya cukup sering.

![Gambar 4.9 Persentase invoice pembatalan per bulan](figures/eda_cancellation_rate.png)

### 4.10.2 Negara dan Produk

Inggris menyumbang 85,5% dari total pendapatan. Pasar ekspor terbesar adalah Ireland, Netherlands, Germany, France (Gambar 4.10). Irlandia menghasilkan pendapatan sekitar £603 ribu hanya dari 3 pelanggan, sehingga pendapatan dari negara tersebut sangat bergantung pada sedikit pelanggan. Produk dengan pendapatan tertinggi adalah Regency Cakestand 3 Tier, White Hanging Heart T-Light Holder, Jumbo Bag Red Retrospot (Gambar 4.11).

![Gambar 4.10 Sepuluh negara tujuan ekspor dengan pendapatan tertinggi (tanpa Inggris)](figures/eda_top_countries.png)

![Gambar 4.11 Sepuluh produk dengan pendapatan tertinggi](figures/eda_top_products.png)

### 4.10.3 Pola Waktu dan Nilai Order

Gambar 4.12 menunjukkan bahwa transaksi terjadi pada hari Minggu sampai Jumat, umumnya antara pukul 07.00 dan 20.00, dengan puncak pada pukul 12.00. Pada hari Sabtu hampir tidak ada transaksi. Pola ini sesuai dengan pelanggan grosir yang berbelanja pada jam kerja. Nilai order memiliki median £301 dan distribusinya condong ke kanan (Gambar 4.13), sehingga nilai monetary perlu ditransformasi logaritma sebelum digunakan untuk clustering.

![Gambar 4.12 Pendapatan berdasarkan hari dan jam (ribu GBP)](figures/eda_weekday_hour.png)

![Gambar 4.13 Distribusi nilai order](figures/eda_order_value.png)

## 4.11 Segmentasi Pelanggan dengan RFM dan K-Means

### 4.11.1 Persiapan Data

Nilai RFM dihitung untuk setiap pelanggan yang memiliki ID dengan menggunakan transaksi barang yang bukan outlier. Recency dihitung sebagai jumlah hari dari pembelian terakhir sampai tanggal acuan 2011-12-10. Frequency adalah jumlah invoice yang bukan pembatalan. Monetary adalah total pendapatan bersih setelah dikurangi pembatalan. Sebanyak 43 pelanggan dengan nilai bersih kurang dari atau sama dengan nol dikeluarkan, sehingga jumlah pelanggan yang dianalisis adalah 5.832. Ketiga variabel ditransformasi menggunakan log(1+x) untuk mengurangi kemencengan, lalu distandardisasi agar memiliki bobot yang sama.

### 4.11.2 Penentuan Jumlah Cluster

K-Means dijalankan untuk nilai k dari 2 sampai 8. Hasil evaluasinya ditunjukkan pada Tabel 4.6 dan Gambar 4.14.

Tabel 4.6 Hasil evaluasi jumlah cluster

| k | Inertia | Silhouette | Davies-Bouldin |
|---|---|---|---|
| 2 | 8.514 | 0,437 | 0,873 |
| 3 | 6.283 | 0,348 | 1,033 |
| 4 | 4.854 | 0,366 | 0,930 |
| 5 | 4.034 | 0,343 | 0,945 |
| 6 | 3.509 | 0,332 | 0,962 |
| 7 | 3.146 | 0,313 | 0,983 |
| 8 | 2.866 | 0,285 | 1,028 |

![Gambar 4.14 Grafik elbow (kiri) dan silhouette (kanan)](figures/seg_k_selection.png)

Nilai silhouette tertinggi terdapat pada k = 2, tetapi dua kelompok terlalu sedikit untuk menyusun strategi pemasaran yang berbeda. Oleh karena itu penulis menetapkan minimal empat segmen. Di antara nilai k yang memenuhi syarat tersebut, k = 4 memiliki silhouette tertinggi (0,366) dan Davies-Bouldin terendah (0,930), serta berada pada titik siku grafik inertia.

Nilai silhouette sekitar 0,36 menunjukkan bahwa cluster terbentuk cukup baik, meskipun batas antar-kelompok tidak tegas. Hal ini wajar untuk data perilaku pelanggan yang nilainya bersifat kontinu. Kestabilan cluster diuji dengan 10 sampel bootstrap dan menghasilkan rata-rata Adjusted Rand Index sebesar 0,937. Nilai ini menunjukkan bahwa pembagian kelompok hampir tidak berubah walaupun data diambil ulang secara acak.

### 4.11.3 Hasil Segmentasi

Cluster dengan nilai RFM gabungan terbaik diberi nama Champions. Cluster lainnya diberi nama berdasarkan perbandingan median recency dan frequency cluster dengan median seluruh pelanggan. Profil setiap segmen ditunjukkan pada Tabel 4.7, sedangkan sebaran pelanggan ditunjukkan pada Gambar 4.15 dan Gambar 4.16.

Tabel 4.7 Profil segmen pelanggan

| Segmen | Pelanggan | % pelanggan | Recency median (hari) | Frequency median | Monetary median (£) | % pendapatan |
|---|---|---|---|---|---|---|
| Champions | 1.189 | 20,4% | 17 | 13,0 | 4.809 | 73,7% |
| At Risk | 1.440 | 24,7% | 184 | 4,5 | 1.433 | 16,3% |
| New / Promising | 1.250 | 21,4% | 24 | 3,0 | 704 | 6,3% |
| Lost / Hibernating | 1.953 | 33,5% | 402 | 1,0 | 267 | 3,7% |

![Gambar 4.15 Sebaran pelanggan berdasarkan nilai RFM](figures/seg_scatter.png)

![Gambar 4.16 Perbandingan persentase pelanggan dan pendapatan setiap segmen](figures/seg_share.png)

Segmen Champions terdiri dari 1.189 pelanggan (20%) dan menghasilkan 74% pendapatan. Pelanggan pada segmen ini terakhir berbelanja rata-rata 17 hari sebelum tanggal acuan, dengan median 13 order dan nilai belanja £4.809. Hal ini menunjukkan bahwa pendapatan perusahaan sangat bergantung pada kelompok kecil pelanggan.

Segmen At Risk terdiri dari 1.440 pelanggan (25%). Pelanggan pada segmen ini cukup sering berbelanja dengan median 4 order dan £1.433, tetapi sudah sekitar 184 hari tidak bertransaksi. Total nilai belanja segmen ini sebesar £2,66 juta (16% dari pendapatan), sehingga segmen ini perlu menjadi prioritas untuk diaktifkan kembali.

Segmen New/Promising terdiri dari 1.250 pelanggan (21%) yang baru berbelanja sekitar 24 hari sebelumnya, tetapi baru memiliki median 3 order. Segmen Lost/Hibernating merupakan kelompok terbesar dengan 1.953 pelanggan (33%). Umumnya pelanggan dalam segmen ini hanya berbelanja satu kali dan sudah lebih dari satu tahun tidak kembali, dengan kontribusi pendapatan hanya 4%.

### 4.11.4 Rekomendasi untuk Setiap Segmen

Berdasarkan profil tersebut, rekomendasi tindakan untuk setiap segmen disusun pada Tabel 4.8.

Tabel 4.8 Rekomendasi tindakan untuk setiap segmen

| Segmen | Tujuan | Rekomendasi tindakan |
|---|---|---|
| Champions | Mempertahankan pelanggan | Menyediakan layanan khusus, memberikan akses lebih awal ke katalog musim Natal, dan menerapkan harga grosir bertingkat |
| At Risk | Mengaktifkan kembali | Mengirim penawaran berdasarkan produk yang pernah dibeli dan memberikan voucher dengan batas waktu |
| New/Promising | Mendorong pembelian ulang | Memberikan rekomendasi produk pelengkap dan insentif untuk order kedua |
| Lost/Hibernating | Menekan biaya pemasaran | Cukup dengan promosi massal berbiaya rendah seperti newsletter musiman |

### 4.11.5 Keterlacakan Hasil

Hasil segmentasi disimpan pada tabel mart.customer_segments bersama ID run, versi model (rfm-kmeans-1.0), dan tanggal acuan. Melalui ID run tersebut, hasil dapat ditelusuri ke tabel audit.task_runs, ke hasil pemeriksaan kualitas data pada audit.dq_results, dan melalui tabel fakta sampai ke baris pada file sumber yang nilai hash-nya tercatat pada manifest.

Gambar 4.17 menunjukkan sepuluh pelanggan dengan nilai monetary tertinggi pada tabel mart.customer_segments. Seluruhnya masuk ke segmen Champions dengan recency di bawah 30 hari dan frekuensi tinggi. Selain Inggris, beberapa pelanggan teratas berasal dari Belanda, Irlandia, dan Australia. Hal ini sejalan dengan temuan pada subbab 4.10.2 bahwa pendapatan dari Irlandia bergantung pada sedikit pelanggan besar. Setiap baris menyimpan versi model dan tanggal acuan sehingga hasilnya dapat dibandingkan antar-run.

![Gambar 4.17 Contoh isi tabel mart.customer_segments (output segmentasi)](figures/screen_output_customer_segments.png)

## 4.12 Evaluasi Performa

Durasi setiap task pada dua run pertama yang memproses data penuh ditunjukkan pada Tabel 4.9. Pengukuran dilakukan pada laptop dengan prosesor 4 core dan RAM 10 GB.

Tabel 4.9 Durasi eksekusi setiap task (detik)

| Task | Run 1: s.d. 2010-12 (567.942 baris) | Run 2: 2011 (499.429 baris) |
|---|---|---|
| ingest_retail | 15,9 | 15,5 |
| ingest_fx | 1,8 | 0,0 |
| validate | 11,7 | 13,9 |
| transform | 13,0 | 11,9 |
| load_warehouse | 4,8 | 6,7 |
| warehouse_checks | 0,4 | 0,6 |
| build_marts | 13,4 | 12,1 |
| segmentation | 16,1 | 17,6 |
| eda_report | 2,8 | 3,3 |
| health_report | 0,1 | 0,2 |
| Total | 80,0 | 81,9 |

Kecepatan pemrosesan rata-rata sekitar 6.590 baris per detik, termasuk tahap analitik. Tahap yang paling lama adalah ingestion karena membaca file CSV 95 MB, serta segmentasi karena melatih tujuh model K-Means dan sepuluh model bootstrap. Beberapa optimasi yang diterapkan adalah pemrosesan hanya pada bulan baru, penyimpanan dalam format Parquet, pemuatan data ke DuckDB langsung dari file Parquet, dan perhitungan silhouette menggunakan sampel 5.000 data.

# BAB V PENUTUP

## 5.1 Kesimpulan

Berdasarkan hasil praktikum, dapat diambil kesimpulan sebagai berikut.

1. Pipeline data end-to-end berhasil dibangun untuk dataset Online Retail II yang berisi 1.067.371 baris, dengan tambahan data kurs dari Frankfurter API. Pipeline mencakup ingestion inkremental dari file batch dan API, validasi dengan kontrak data, transformasi, star schema di DuckDB, lapisan mart yang dibangun dan diuji dengan dbt, orkestrasi dengan Airflow, pengujian, monitoring, dan CI/CD.
2. Kontrak data mengarantina 6.209 baris beserta alasannya, dan 34.147 baris duplikat dihapus. Seluruh 12 pemeriksaan kualitas setelah load, 44 pengujian dbt, dan 69 pengujian otomatis berhasil.
3. Pipeline dapat dijalankan ulang tanpa duplikasi. Pada simulasi perubahan skema, kegagalan terdeteksi sebelum data masuk ke warehouse dan dapat dipulihkan dengan jumlah baris akhir yang sama.
4. Pendapatan perusahaan sangat dipengaruhi musim, dengan puncak pada bulan November, dan sebagian besar berasal dari Inggris.
5. Segmentasi RFM dengan K-Means menghasilkan 4 segmen dengan kestabilan yang baik (ARI 0,937). Sebanyak 20% pelanggan pada segmen Champions menghasilkan 74% pendapatan, sedangkan segmen At Risk memiliki nilai historis £2,66 juta yang perlu menjadi prioritas kampanye.

## 5.2 Keterbatasan

Praktikum ini memiliki beberapa keterbatasan. Dataset bersifat historis sehingga incremental loading disimulasikan dengan membatasi periode data. Pelanggan tanpa ID tidak dapat disegmentasi, dan dataset tidak memiliki data keuntungan. Nilai silhouette sekitar 0,36 menunjukkan bahwa batas antar-segmen tidak tegas, dan segmentasi hanya menggambarkan kondisi pada tanggal acuan. Dari sisi infrastruktur, DuckDB hanya mendukung satu proses penulis. Selain itu, layanan Docker Compose lengkap belum dijalankan di server produksi, walaupun image Docker sudah berhasil dibangun dan diuji.

## 5.3 Saran

Saran untuk pengembangan selanjutnya adalah sebagai berikut.

1. Menambahkan model prediksi, misalnya prediksi pelanggan yang akan berhenti berbelanja (churn) atau perhitungan Customer Lifetime Value.
2. Menggunakan pustaka validasi seperti Great Expectations agar profiling dan dokumentasi kualitas data dapat dibuat secara otomatis.
3. Memindahkan data warehouse ke PostgreSQL atau layanan cloud. Model dbt yang sudah ada dapat dipakai kembali dengan mengganti adapter, dan pemuatan star schema juga dapat dipindahkan ke model dbt inkremental.
4. Menambahkan dashboard monitoring seperti Grafana dan mengirim notifikasi ke kanal tim.
5. Bagi pihak bisnis, menjalankan kampanye untuk segmen At Risk dalam bentuk uji A/B lalu mengukur hasilnya menggunakan pipeline yang sama.

# DAFTAR PUSTAKA

Apache Software Foundation. (2024). *Apache Airflow Documentation* (versi 2.10). Diakses dari https://airflow.apache.org/docs/

Chen, D., Sain, S. L., dan Guo, K. (2012). Data mining for the online retail industry: A case study of RFM model-based customer segmentation using data mining. *Journal of Database Marketing & Customer Strategy Management*, 19(3), 197–208.

Chen, D. (2019). *Online Retail II* [Dataset]. UCI Machine Learning Repository. Diakses dari https://archive.ics.uci.edu/dataset/502/online+retail+ii

Davies, D. L., dan Bouldin, D. W. (1979). A cluster separation measure. *IEEE Transactions on Pattern Analysis and Machine Intelligence*, 1(2), 224–227.

dbt Labs. (2025). *dbt Developer Hub: Documentation*. Diakses dari https://docs.getdbt.com.

European Central Bank. (2026). *Euro foreign exchange reference rates*. Diakses melalui https://api.frankfurter.dev

Hubert, L., dan Arabie, P. (1985). Comparing partitions. *Journal of Classification*, 2(1), 193–218.

Hughes, A. M. (1994). *Strategic Database Marketing*. Chicago: Probus Publishing.

Kimball, R., dan Ross, M. (2013). *The Data Warehouse Toolkit: The Definitive Guide to Dimensional Modeling* (edisi ke-3). Indianapolis: Wiley.

MacQueen, J. (1967). Some methods for classification and analysis of multivariate observations. *Proceedings of the Fifth Berkeley Symposium on Mathematical Statistics and Probability*, 1, 281–297.

Pedregosa, F., dkk. (2011). Scikit-learn: Machine learning in Python. *Journal of Machine Learning Research*, 12, 2825–2830.

Raasveldt, M., dan Mühleisen, H. (2019). DuckDB: An embeddable analytical database. *Proceedings of the 2019 International Conference on Management of Data (SIGMOD)*, 1981–1984.

Rousseeuw, P. J. (1987). Silhouettes: A graphical aid to the interpretation and validation of cluster analysis. *Journal of Computational and Applied Mathematics*, 20, 53–65.

# LAMPIRAN

## Lampiran A. Cara Menjalankan Pipeline

```
pip install -r requirements-dev.txt
python -m src.pipeline run                  # seluruh pipeline
python -m src.pipeline run --until 2010-12  # sampai bulan tertentu
python -m src.pipeline step build_marts     # hanya dbt build
cd dbt && dbt build --profiles-dir .        # dbt secara langsung
python scripts/demo_failure.py              # simulasi gagal & pulih
python scripts/capture_outputs.py           # tangkapan layar I/O
pytest                                      # seluruh pengujian
python scripts/build_report.py              # buat ulang laporan

cp .env.example .env
docker compose up -d --build                # Airflow :8080
```

## Lampiran B. Struktur Repository

```
dags/online_retail_pipeline.py   DAG Airflow
src/ingestion/                   ingestion Kaggle/UCI dan API kurs
src/validation/                  kontrak data, validasi, quarantine
src/transformation/clean.py      pembersihan dan transformasi
src/modeling/warehouse.py        star schema dan post-load checks
src/modeling/dbt_runner.py       menjalankan dbt build & catat hasil tes
src/analytics/                   analisis eksploratif dan segmentasi
src/monitoring/health.py         laporan kesehatan pipeline
config/data_contract.yml         kontrak data (YAML)
dbt/                             proyek dbt: view, mart, source, tes
sql/                             DDL tabel audit dan star schema
tests/                           unit test, DQ test, pengujian DAG
docs/                            dokumentasi dan diagram
reports/                         laporan, gambar, log bukti eksekusi
data/sample/                     sampel data (±2%)
.github/workflows/ci.yml         konfigurasi CI/CD
Dockerfile, docker-compose.yml   konfigurasi deployment
```

## Lampiran C. Video Demo

Video demo pipeline dapat diakses melalui tautan Google Drive berikut.

- [https://drive.google.com/drive/folders/1ezz9Aq1E6KIyHxXpntr41y_xg0ExPjgy?usp=sharing](https://drive.google.com/drive/folders/1ezz9Aq1E6KIyHxXpntr41y_xg0ExPjgy?usp=sharing)

## Lampiran D. Repository GitHub

Kode sumber, konfigurasi, dan dokumentasi pipeline dapat diakses melalui repository GitHub berikut.

- [https://github.com/Sony1866/Final-Project-DRPW](https://github.com/Sony1866/Final-Project-DRPW)
