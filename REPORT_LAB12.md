# Lab 12 — Data Pipeline Automation: Quick Report & Lesson Learned

- **Nama:** Muhammad Afiq Mirza Choiruzan
- **NIM:** 24/537942/TK/59646
- **Mata Kuliah:** Rekayasa Data

---

## 1. Ringkasan Praktikum
Pada Lab 12, pipeline ETL manual berbasis satu skrip Python (Practice 10) direfaktor menjadi arsitektur **ELT modern yang terotomasi** dengan pemisahan tanggung jawab (*separation of concerns*):
- **Extract & Load (Python + DuckDB)**: `scripts/extract_load.py` memuat seluruh file CSV (`customers.csv`, `products.csv`, `sales_*.csv`) apa adanya (`all_varchar = true`) ke schema `raw.*` di `warehouse/retail.duckdb`.
- **Transform (dbt Core + dbt-duckdb)**:
  - Layer **Staging** (`staging.*`, materialized sebagai `view`): membersihkan tipe data, trimming, standarisasi teks, deduplikasi, dan filter data tidak valid.
  - Layer **Marts / Data Warehouse** (`dw.*`, materialized sebagai `table`): membangun Star Schema (`dim_customer`, `dim_product`, `dim_date`, `fact_sales`) serta tabel mart analitik siap BI.
- **Data Quality (`dbt test`)**: Menggantikan pengecekan manual dengan pengujian deklaratif (`unique`, `not_null`, `relationships`, `accepted_values`, dan singular test SQL).
- **Orchestration (Apache Airflow 3.4.0)**: DAG `retail_pipeline` menjadwalkan dan mengeksekusi pipeline secara otomatis setiap hari (`@daily`) dengan mekanisme dependency, retry, logging, dan XCom.
- **Reproducible Environment (Dev Container / GitHub Codespaces)**: Menjamin seluruh tim/mahasiswa menjalankan versi Python, Airflow, dbt, dan DuckDB yang identik.

---

## 2. Jawaban Pertanyaan Lab

### Part B — Run the Pipeline by Hand

1. **Pemetaan SQL di `dbt/models/staging/stg_sales.sql` vs Pandas (Practice 10):**
   | Operasi Pandas (Practice 10) | Implementasi SQL di `stg_sales.sql` |
   |---|---|
   | `pd.to_datetime(errors="coerce")` | `try_cast(trim(order_date) as date) as order_date` (baris 9) |
   | `pd.to_numeric(...).fillna(0)` | `coalesce(try_cast(trim(quantity) as integer), 0) as quantity` (baris 10) |
   | `drop_duplicates(subset=["order_id"])` | `qualify row_number() over (partition by order_id order by _source_file desc) = 1` (baris 20) |
   | Hapus `quantity < 0` | `where quantity >= 0` (baris 33) |
   | `total = qty * price` | `quantity * price as total_amount` (baris 30) |

2. **Mengapa `raw.sales` memiliki 244 baris, sedangkan `dw.fact_sales` hanya 241 baris (hilang 3 baris)?**
   - **`raw.sales` (244 baris) → `staging.stg_sales` (242 baris)** — berkurang **2 baris**:
     1. **1 baris duplikat**: `order_id = 1011` muncul dua kali di `sales_2024_h1.csv` → disaring oleh `QUALIFY ROW_NUMBER() ... = 1`.
     2. **1 baris kuantitas negatif**: `order_id = 1241` memiliki `quantity = -1` → disaring oleh `WHERE quantity >= 0`.
     *(Catatan: `order_id = 1243` memiliki `quantity` kosong, namun diubah menjadi `0` oleh `COALESCE` sehingga tetap dipertahankan.)*
   - **`staging.stg_sales` (242 baris) → `dw.fact_sales` (241 baris)** — berkurang **1 baris**:
     3. **1 baris tanggal tidak valid**: `order_id = 1242` memiliki `order_date = 'not-a-date'` → `try_cast` menghasilkan `NULL` di `stg_sales`, lalu disaring oleh `WHERE order_date IS NOT NULL` di `fact_sales.sql`.
   - **Query pembuktian:**
     ```sql
     SELECT count(*) FROM raw.sales;          -- 244
     SELECT count(*) FROM staging.stg_sales;  -- 242
     SELECT count(*) FROM dw.fact_sales;      -- 241
     SELECT order_id, order_date FROM staging.stg_sales WHERE order_date IS NULL; -- order_id 1242
     ```

3. **Test mana yang menghasilkan 1 *warning* pada `make test`, dan mengapa *warning* bukan *error*?**
   - Test: **`not_null` pada kolom `stg_sales.order_date`** (`not_null_stg_sales_order_date`), karena `order_id = 1242` memiliki `order_date = NULL`.
   - Alasan dikonfigurasi `severity: warn` di `dbt/models/staging/schema.yml`: baris bertanggal tidak valid memang sengaja dipertahankan di layer staging untuk audit/observabilitas, namun sudah dikecualikan saat masuk ke `dw.fact_sales`. Dengan `severity: warn`, anomali tetap dilaporkan di log tanpa menghentikan pipeline secara keseluruhan.

4. **Bagaimana dbt tahu `stg_sales` harus dibangun sebelum `fact_sales`?**
   - Melalui fungsi **`{{ ref('stg_sales') }}`** di dalam `dbt/models/marts/fact_sales.sql`. dbt mem-parsing seluruh pemanggilan `ref()` dan `source()` untuk membangun **Directed Acyclic Graph (DAG)** dependensi model secara otomatis, lalu mengeksekusi model sesuai urutan topologisnya.

---

### Part C — Let Airflow Run It
Inspeksi `dags/retail_pipeline.py`:
- **Schedule**: `schedule="@daily"` (ekivalen cron `0 0 * * *`, berjalan setiap hari pukul 00:00 WIB dengan `tz="Asia/Jakarta"`, `catchup=False`).
- **Retries**: `default_args` menetapkan `"retries": 1` dengan `"retry_delay": timedelta(seconds=20)`, sedangkan task `dbt_test` secara khusus di-override dengan `retries=0` karena kegagalan kualitas data tidak akan sembuh hanya dengan diulang.
- **Urutan Task (`>>`)**:
  ```python
  loaded = extract_load(check_source_files())
  loaded >> dbt_run >> dbt_test >> report() >> export_monthly_revenue()
  ```
- **XCom**: `check_source_files` mengembalikan daftar nama file CSV, dan `extract_load` mengembalikan dictionary jumlah baris per tabel (`{"customers": 20, "products": 10, "sales": 244}`).

---

### Part D — Automation in Action

- **Scenario 1 — New Data Arrives (`make new-day`)**:
  - `sales_2024_07.csv` (45 transaksi baru, total revenue Juli 2024 = **Rp 81.300.000**) disalin ke `data/raw/`.
  - Karena `extract_load.py` menggunakan pola glob `sales_*.csv`, pemicuan ulang DAG otomatis memuat bulan **2024-07** ke laporan tanpa mengubah satu baris kode pun.
- **Scenario 2 — Bad Data Arrives (`make break` → `make fix`)**:
  - `sales_2024_08_orphan.csv` memuat `order_id = 1289` dengan `customer_id = 999` yang tidak ada di `dim_customer`.
  - **Task yang gagal (merah)**: `dbt_test`, tepatnya pada test referential integrity `relationships` di `fact_sales.customer_id` terhadap `dim_customer.customer_id`.
  - **Task yang tidak dijalankan**: `report` (dan `export_monthly_revenue`) berstatus `upstream_failed` / dilewati. Ini adalah mekanisme pengamanan penting agar laporan bisnis yang salah tidak dipublikasikan ke stakeholder.
- **Diskusi — Mencegah Data Rusak Masuk ke Warehouse (`dbt build`)**:
  - Pada alur `dbt_run >> dbt_test`, ketika `dbt_test` gagal, **`dbt_run` sudah terlanjur menuliskan baris `customer_id = 999` ke `dw.fact_sales`**.
  - **Solusi**: Menggunakan **`dbt build`**, yang mengeksekusi *model → test → downstream model* secara bertahap per node dalam DAG (sehingga jika test pada layer `staging` gagal, model `dw.fact_sales` tidak akan dibangun). Untuk proteksi penuh di produksi, pola ini juga dapat dikombinasikan dengan **Write-Audit-Publish (WAP)** (tulis ke tabel staging/sementara, jalankan test, baru lakukan *atomic swap* ke tabel produksi jika semua test lolos).

---

## 3. Implementasi Part E (Exercises / Homework)
Seluruh latihan Part E telah diimplementasikan pada repository:
1. `dbt/models/marts/mart_sales_region_month.sql` — Agregasi order, unit terjual, dan revenue per `region` per bulan (`ym`) dengan join ke `dim_customer` & `dim_date`.
2. `dbt/models/marts/mart_top5_products_per_category.sql` — Top 5 produk berdasarkan revenue per kategori menggunakan window function `ROW_NUMBER()` + `QUALIFY`.
3. `dbt/models/marts/mart_revenue_growth.sql` — Pertumbuhan revenue bulanan (*Month-over-Month*) menggunakan `LAG()` untuk menghitung `prev_month_revenue`, `revenue_diff`, dan `mom_growth_pct`.
4. `dbt/models/marts/mart_top_customers.sql` — Peringkat pelanggan berdasarkan total belanja (`total_spending`), jumlah order, dan total unit.
5. `dbt/models/marts/schema.yml` — Penambahan test `not_null` dan `accepted_values` (`['Electronics', 'Furniture', 'Accessories']`) pada kolom `dim_product.category`.
6. `dags/retail_pipeline.py` — Penambahan task `export_monthly_revenue` setelah `report` untuk mengekspor `dw.mart_monthly_revenue` ke `data/export/monthly_revenue.csv`.

---

## 4. Bukti Eksekusi di GitHub Codespaces

- **`make pipeline` (Part B & E):**
  - Extract & Load: `raw.customers` = 20 rows, `raw.products` = 10 rows, `raw.sales` = 244 rows.
  - `dbt run`: **PASS=12, WARN=0, ERROR=0** (termasuk 4 mart baru Part E).
  - `dbt test`: **PASS=19, WARN=1, ERROR=0** (test baru `accepted_values` & `not_null` pada `dim_product.category` lulus; 1 warning pada `not_null_stg_sales_order_date`).
- **`make break && make run-dag` (Part D — Skenario 2):**
  - `raw.sales` = 291 rows (`sales_2024_08_orphan.csv` memuat `customer_id = 999`).
  - `dbt_test` gagal (`FAIL 1 relationships_fact_sales_customer_id__customer_id__ref_dim_customer_`, `PASS=18 WARN=1 ERROR=1`), sehingga task `report` dan `export_monthly_revenue` dilewati (`DagRun Finished: state=failed`).
- **`make fix && make run-dag` (Part D — Pemulihan + Data Juli 2024):**
  - `raw.sales` = 289 rows (H1 + Juli 2024), seluruh 6 task sukses (`state=success`), dan file `data/export/monthly_revenue.csv` berhasil diekspor.

![Gambar 1. Output dbt run pada make pipeline](docs/dbt_run.png)

![Gambar 2. Output dbt test pada make pipeline](docs/dbt_test.png)

![Gambar 3. dbt Docs Lineage Graph (raw → staging → star schema → marts)](docs/dbt_lineage_graph.png)

![Gambar 4. Airflow UI Graph View untuk DAG retail_pipeline (6 task hijau)](docs/airflow_graph_view.png)

![Gambar 5. Tampilan Airflow UI Overview dan riwayat 6 DAG runs](docs/airflow_ui.png)

![Gambar 6. Output Monthly Revenue Report (Jan–Jul 2024)](docs/monthly_revenue_report.png)

![Gambar 7. Output query mart baru Part E (mart_revenue_growth & mart_top_customers)](docs/mart_queries.png)

---

## 5. Lesson Learned
1. **Modularitas Mempermudah Debugging & Pemeliharaan**: Memisahkan Extract-Load, Transform, Testing, dan Reporting menjadi task independen membuat kegagalan langsung terisolasi pada titik masalahnya tanpa perlu membaca ulang seluruh skrip monolitik.
2. **Idempotensi & Pola Glob Mendukung Skalabilitas**: Penggunaan `CREATE OR REPLACE` dan glob `sales_*.csv` memungkinkan data baru masuk secara otomatis tanpa perubahan kode, serta aman dijalankan ulang (*re-runnable*) setelah perbaikan data.
3. **Data Quality sebagai Gerbang Otomatis (*Quality Gate*)**: Mengintegrasikan `dbt test` di dalam DAG mencegah data anomali (seperti *orphan foreign key*) mengalir hingga ke laporan akhir atau dashboard BI.
4. **Pentingnya Urutan Uji vs Publikasi**: Menjalankan `dbt test` setelah `dbt run` memang menghentikan laporan, tetapi tidak mencegah tabel warehouse tercemar sementara; penggunaan `dbt build` dan pola *Write-Audit-Publish* adalah praktik terbaik di industri.
5. **Reproducibility via Containerization**: Dev Container / Codespaces menghilangkan masalah klasik *"works on my machine"*, terutama untuk orkestrator seperti Airflow yang sensitif terhadap OS dan dependensi Python.
