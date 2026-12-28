# Platform Data Gempa Berbasis Window UTC

Final Project Infrastruktur dan Platform Sains Data (IPSD). Pipeline mengambil event gempa USGS untuk satu window UTC, memvalidasinya di PySpark, menyimpannya di Supabase PostgreSQL, lalu menampilkannya di Streamlit.

**Dashboard:** https://ipsd-gempa-utc.streamlit.app

```
USGS API --HTTPS--> Ingestion harian --> PySpark (quality gate, enrichment, agregasi)
        --> Session Pooler (TLS, 5432) --> Supabase PostgreSQL --> Streamlit Cloud
```

## Anggota dan modul

| Anggota | Peran | Modul |
|---|---|---|
| Erivo Athaya Nafisn | Role 1: Ingestion & Time-Window | `etl/ingestion.py`, `tests/test_ingestion.py` |
| Hanif Taufiq Fawwaz | Role 2: Spark & Warehouse | `etl/quality.py`, `etl/warehouse.py`, `sql/`, `notebooks/`, `tests/test_quality.py` |
| Daffa Fadhil Mustafa | Role 3: Dashboard & Deployment | `app.py`, `requirements.txt`, `.streamlit/`, `tests/test_app.py` |

## Menjalankan dashboard secara lokal

1. `pip install -r requirements.txt`
2. Salin `.streamlit/secrets.toml.example` menjadi `.streamlit/secrets.toml`, lalu isi password role `ipsd_dashboard`.
3. `streamlit run app.py`

## Menjalankan pipeline

1. Jalankan `sql/01_schema.sql`, lalu `sql/02_roles_security.sql` (ganti password-nya) di Supabase SQL Editor.
2. Buka `notebooks/IPSD_ETL_Notebook.ipynb` di Google Colab.
3. Isi Colab Secrets: `SUPABASE_DB_HOST`, `SUPABASE_DB_USER`, `SUPABASE_DB_PASSWORD`.
4. Pilih *Run all*. Cek hasilnya dengan `sql/03_verification.sql`.

## Menjalankan tes

`pip install pytest pyspark requests`, lalu `python -m pytest tests/test_ingestion.py tests/test_quality.py`. Tes `tests/test_app.py` membutuhkan kredensial dashboard.
