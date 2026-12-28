-- 1. Jumlah baris vs ID unik: duplicate_ids harus 0
SELECT count(*) AS total_rows, count(DISTINCT event_id) AS unique_ids,
       count(*) - count(DISTINCT event_id) AS duplicate_ids,
       min(event_time_utc) AS first_event_utc, max(event_time_utc) AS last_event_utc
FROM public.fact_earthquake_events;

-- 2. Riwayat run: run ulang window yang sama harus menghasilkan inserted_count = 0 atau mendekati 0
SELECT started_at_utc, window_start_utc, window_end_utc, raw_count, clean_count, rejected_count,
       inserted_count, updated_count, stale_removed_count, execution_duration_sec, status
FROM public.pipeline_run_audit ORDER BY started_at_utc;

-- 3. Total setiap tabel ringkasan harus sama dengan total tabel fakta
SELECT (SELECT count(*) FROM public.fact_earthquake_events)            AS fact_total,
       (SELECT sum(event_count) FROM public.summary_magnitude_daily)   AS magnitude_total,
       (SELECT sum(event_count) FROM public.summary_depth_daily)       AS depth_total,
       (SELECT sum(event_count) FROM public.summary_hourly)            AS hourly_total,
       (SELECT sum(event_count) FROM public.summary_region_daily)      AS region_total;

-- 4. Jumlah record karantina per alasan pada run sukses terakhir
SELECT reason, count(*) AS rejected
FROM public.quarantine_events q, unnest(string_to_array(q.rejection_reason, '|')) AS reason
WHERE q.run_id = (SELECT run_id FROM public.pipeline_run_audit WHERE status = 'SUCCESS'
                  ORDER BY started_at_utc DESC LIMIT 1)
GROUP BY reason ORDER BY rejected DESC;
