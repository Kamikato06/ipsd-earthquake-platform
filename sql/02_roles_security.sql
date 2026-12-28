-- Dua role terpisah: pipeline boleh menulis, dashboard hanya boleh membaca.
-- Ganti kedua password sebelum dijalankan. Jangan commit password asli.
CREATE ROLE ipsd_pipeline  LOGIN PASSWORD 'GANTI_PASSWORD_PIPELINE';
CREATE ROLE ipsd_dashboard LOGIN PASSWORD 'GANTI_PASSWORD_DASHBOARD';
GRANT USAGE ON SCHEMA public TO ipsd_pipeline, ipsd_dashboard;

-- RLS aktif: Data API Supabase (role anon/authenticated) tidak bisa membaca tabel ini,
-- karena policy hanya diberikan untuk dua role di atas.
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['pipeline_run_audit','fact_earthquake_events','quarantine_events',
      'summary_magnitude_daily','summary_depth_daily','summary_hourly','summary_region_daily']
  LOOP
    EXECUTE format('ALTER TABLE public.%I ENABLE ROW LEVEL SECURITY', t);
    EXECUTE format('REVOKE ALL ON public.%I FROM anon, authenticated', t);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON public.%I TO ipsd_pipeline', t);
    EXECUTE format('GRANT SELECT ON public.%I TO ipsd_dashboard', t);
    EXECUTE format('DROP POLICY IF EXISTS pipeline_all ON public.%I', t);
    EXECUTE format('DROP POLICY IF EXISTS dashboard_read ON public.%I', t);
    EXECUTE format('CREATE POLICY pipeline_all ON public.%I FOR ALL TO ipsd_pipeline USING (true) WITH CHECK (true)', t);
    EXECUTE format('CREATE POLICY dashboard_read ON public.%I FOR SELECT TO ipsd_dashboard USING (true)', t);
  END LOOP;
END $$;
