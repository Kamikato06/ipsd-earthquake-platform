"""Role 2 - Spark & Warehouse Engineer (bagian 2: load idempoten dan run audit)."""
# %% [connection]
import os
import tempfile
import time
import uuid
from contextlib import closing

import psycopg2
from psycopg2.extras import execute_values

from etl.ingestion import UtcWindow, ingest_window, make_window, write_jsonl
from etl.quality import apply_quality_gate, build_summaries, count_by_reason, enrich, read_raw


def get_secret(name: str) -> str:
    """Ambil rahasia dari Colab Secrets; di luar Colab memakai environment variable."""
    try:
        from google.colab import userdata
        return userdata.get(name)
    except ImportError:
        return os.environ[name]


def connect():
    """Koneksi lewat Session Pooler Supabase (IPv4, port 5432) dengan TLS wajib."""
    return psycopg2.connect(
        host=get_secret("SUPABASE_DB_HOST"), port=5432, dbname="postgres",
        user=get_secret("SUPABASE_DB_USER"), password=get_secret("SUPABASE_DB_PASSWORD"),
        sslmode="require", connect_timeout=15, options="-c timezone=UTC")


# %% [load]
FACT_COLUMNS = [
    "event_id", "event_time_utc", "updated_at_utc", "event_date_utc", "event_hour_utc", "day_of_week",
    "magnitude", "mag_type", "magnitude_category", "depth_km", "depth_category", "latitude", "longitude",
    "place", "region", "country", "event_type", "alert_level", "tsunami_flag", "significance",
    "felt_reports", "review_status", "network", "url",
]
QUARANTINE_COLUMNS = ["event_id", "event_time_utc", "magnitude", "depth_km", "latitude", "longitude",
                      "place", "event_type", "network", "rejection_reason"]


def to_rows(df, columns: list[str]) -> list[tuple]:
    """Spark DataFrame -> list tuple. NaN/NaT diubah menjadi None agar tersimpan sebagai NULL."""
    pdf = df.select(*columns).toPandas()
    for col in pdf.select_dtypes("datetime").columns:
        pdf[col] = pdf[col].dt.tz_localize("UTC")      # nilai sudah UTC, zona waktunya dibuat eksplisit
    pdf = pdf.astype(object).where(pdf.notna(), None)
    return list(pdf.itertuples(index=False, name=None))


def upsert_events(cur, rows: list[tuple], run_id: str) -> tuple[int, int]:
    """UPSERT per batch. Mengembalikan (jumlah insert, jumlah update)."""
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in FACT_COLUMNS if c != "event_id")
    sql = f"""
        INSERT INTO public.fact_earthquake_events ({", ".join(FACT_COLUMNS)}, last_run_id) VALUES %s
        ON CONFLICT (event_id) DO UPDATE
        SET {updates}, last_run_id = EXCLUDED.last_run_id, last_loaded_at = now()
        RETURNING (xmax = 0) AS inserted"""
    flags = execute_values(cur, sql, [r + (run_id,) for r in rows], page_size=1000, fetch=True)
    inserted = sum(flag for (flag,) in flags)
    return inserted, len(flags) - inserted


def remove_stale_events(cur, window: UtcWindow, run_id: str) -> int:
    """Hapus event dalam window yang tidak lagi dikirim API (dihapus atau berganti ID oleh USGS)."""
    cur.execute("""DELETE FROM public.fact_earthquake_events
                   WHERE event_time_utc BETWEEN %s AND %s AND last_run_id <> %s""",
                (window.start, window.end, run_id))
    return cur.rowcount


def replace_summaries(cur, summaries: dict, window: UtcWindow) -> None:
    """Tulis ulang ringkasan untuk tanggal di dalam window saja."""
    for table, df in summaries.items():
        cur.execute(f"DELETE FROM public.{table} WHERE event_date_utc BETWEEN %s AND %s",
                    (window.start.date(), window.end.date()))
        rows = to_rows(df, df.columns)
        execute_values(cur, f"INSERT INTO public.{table} ({', '.join(df.columns)}) VALUES %s", rows)


# %% [run]
def require_full_days(window: UtcWindow) -> None:
    """Ringkasan ber-grain harian, jadi window parsial akan menimpa ringkasan dengan angka tak lengkap."""
    if iso_time(window.start) != "00:00:00.000" or iso_time(window.end) != "23:59:59.999":
        raise ValueError("Untuk load, window harus mencakup hari UTC penuh (00:00:00Z s.d. 23:59:59Z)")


def iso_time(dt) -> str:
    return dt.strftime("%H:%M:%S.") + f"{dt.microsecond // 1000:03d}"


def run_pipeline(spark, start_text: str, end_text: str, verbose: bool = True) -> dict:
    """Satu run penuh: ingest -> quality gate -> enrichment -> agregasi -> load -> audit."""
    from pyspark.sql import functions as F
    window, run_id, started = make_window(start_text, end_text), str(uuid.uuid4()), time.time()
    require_full_days(window)
    with closing(connect()) as conn:
        with conn, conn.cursor() as cur:
            cur.execute("""INSERT INTO public.pipeline_run_audit
                           (run_id, window_start_utc, window_end_utc, status) VALUES (%s, %s, %s, 'RUNNING')""",
                        (run_id, window.start, window.end))
    audit = {"run_id": run_id, "status": "FAILED", "error_message": None}
    try:
        records, chunks, expected = ingest_window(window, verbose=verbose)
        audit |= {"expected_count": expected, "raw_count": len(records), "chunk_count": len(chunks)}
        if len(records) < expected:
            raise RuntimeError(f"Ingestion tidak lengkap: {len(records)} dari {expected} event")

        path = write_jsonl(records, os.path.join(tempfile.gettempdir(), f"raw_{run_id}.jsonl"))
        clean, rejected = apply_quality_gate(read_raw(spark, path), window.start_ms, window.end_ms)
        events = enrich(clean).cache()
        fact_rows = to_rows(events, FACT_COLUMNS)
        rejected_rows = to_rows(rejected.withColumn("event_time_utc", F.expr("timestamp_millis(time_ms)")),
                                QUARANTINE_COLUMNS)
        audit |= {"clean_count": len(fact_rows), "rejected_count": len(rejected_rows)}
        if len(fact_rows) + len(rejected_rows) != len(records):
            raise RuntimeError("Rekonsiliasi gagal: clean + rejected != raw")
        if verbose:
            count_by_reason(rejected).show(truncate=False)

        # Satu transaksi: fakta, karantina, dan ringkasan berhasil semua atau dibatalkan semua
        with closing(connect()) as conn:
            with conn, conn.cursor() as cur:
                inserted, updated = upsert_events(cur, fact_rows, run_id)
                stale = remove_stale_events(cur, window, run_id)
                execute_values(cur, f"""INSERT INTO public.quarantine_events
                    (run_id, record_no, {", ".join(QUARANTINE_COLUMNS)}) VALUES %s""",
                    [(run_id, i) + row for i, row in enumerate(rejected_rows, 1)])
                replace_summaries(cur, build_summaries(events), window)
        audit |= {"inserted_count": inserted, "updated_count": updated, "stale_removed_count": stale,
                  "status": "SUCCESS"}
    except Exception as error:
        audit["error_message"] = f"{type(error).__name__}: {error}"[:500]
        raise
    finally:
        audit["execution_duration_sec"] = round(time.time() - started, 2)
        save_audit(audit)
    return audit


def save_audit(audit: dict) -> None:
    """Dijalankan pada koneksi terpisah supaya run yang gagal pun tetap tercatat."""
    columns = [c for c in audit if c != "run_id"]
    with closing(connect()) as conn:
        with conn, conn.cursor() as cur:
            cur.execute(f"""UPDATE public.pipeline_run_audit SET {", ".join(c + " = %s" for c in columns)}
                            WHERE run_id = %s""", [audit[c] for c in columns] + [audit["run_id"]])
