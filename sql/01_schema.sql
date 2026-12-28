-- Skema warehouse gempa (Supabase PostgreSQL). Aman dijalankan berulang.

CREATE TABLE IF NOT EXISTS public.pipeline_run_audit (
    run_id                 uuid PRIMARY KEY,
    window_start_utc       timestamptz NOT NULL,
    window_end_utc         timestamptz NOT NULL,
    expected_count         integer,                 -- jumlah menurut endpoint /count USGS
    raw_count              integer NOT NULL DEFAULT 0,
    clean_count            integer NOT NULL DEFAULT 0,
    rejected_count         integer NOT NULL DEFAULT 0,
    inserted_count         integer NOT NULL DEFAULT 0,
    updated_count          integer NOT NULL DEFAULT 0,
    stale_removed_count    integer NOT NULL DEFAULT 0,
    chunk_count            integer NOT NULL DEFAULT 0,
    execution_duration_sec numeric(10,2),
    status                 text NOT NULL CHECK (status IN ('RUNNING','SUCCESS','FAILED')),
    error_message          text,
    started_at_utc         timestamptz NOT NULL DEFAULT now(),
    CHECK (window_start_utc < window_end_utc)
);

CREATE TABLE IF NOT EXISTS public.fact_earthquake_events (
    event_id           text PRIMARY KEY,
    event_time_utc     timestamptz NOT NULL,
    updated_at_utc     timestamptz,
    event_date_utc     date NOT NULL,
    event_hour_utc     smallint NOT NULL CHECK (event_hour_utc BETWEEN 0 AND 23),
    day_of_week        text NOT NULL,
    magnitude          double precision NOT NULL CHECK (magnitude >= 0),
    mag_type           text,
    magnitude_category text NOT NULL CHECK (magnitude_category IN ('Minor','Light','Moderate','Strong')),
    depth_km           double precision NOT NULL CHECK (depth_km >= 0),
    depth_category     text NOT NULL CHECK (depth_category IN ('Shallow','Intermediate','Deep')),
    latitude           double precision NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude          double precision NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    place              text NOT NULL,
    region             text NOT NULL,
    country            text NOT NULL,
    event_type         text,
    alert_level        text NOT NULL,
    tsunami_flag       boolean NOT NULL,
    significance       integer,
    felt_reports       integer,
    review_status      text,
    network            text,
    url                text,
    last_run_id        uuid NOT NULL REFERENCES public.pipeline_run_audit(run_id),
    first_loaded_at    timestamptz NOT NULL DEFAULT now(),
    last_loaded_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_fact_event_time ON public.fact_earthquake_events (event_time_utc);
CREATE INDEX IF NOT EXISTS idx_fact_region     ON public.fact_earthquake_events (country, region);
CREATE INDEX IF NOT EXISTS idx_fact_categories ON public.fact_earthquake_events (magnitude_category, depth_category);

CREATE TABLE IF NOT EXISTS public.quarantine_events (
    run_id           uuid NOT NULL REFERENCES public.pipeline_run_audit(run_id),
    record_no        integer NOT NULL,
    event_id         text,
    event_time_utc   timestamptz,
    magnitude        double precision,
    depth_km         double precision,
    latitude         double precision,
    longitude        double precision,
    place            text,
    event_type       text,
    network          text,
    rejection_reason text NOT NULL,                 -- beberapa alasan dipisah dengan '|'
    PRIMARY KEY (run_id, record_no)
);

CREATE TABLE IF NOT EXISTS public.summary_magnitude_daily (
    event_date_utc date, magnitude_category text,
    event_count integer NOT NULL, avg_magnitude double precision, max_magnitude double precision,
    avg_depth_km double precision, avg_significance double precision, tsunami_count integer NOT NULL,
    PRIMARY KEY (event_date_utc, magnitude_category)
);
CREATE TABLE IF NOT EXISTS public.summary_depth_daily (
    event_date_utc date, depth_category text,
    event_count integer NOT NULL, avg_magnitude double precision, max_magnitude double precision,
    avg_depth_km double precision, avg_significance double precision, tsunami_count integer NOT NULL,
    PRIMARY KEY (event_date_utc, depth_category)
);
CREATE TABLE IF NOT EXISTS public.summary_hourly (
    event_date_utc date, event_hour_utc smallint,
    event_count integer NOT NULL, avg_magnitude double precision, max_magnitude double precision,
    avg_depth_km double precision, avg_significance double precision, tsunami_count integer NOT NULL,
    PRIMARY KEY (event_date_utc, event_hour_utc)
);
CREATE TABLE IF NOT EXISTS public.summary_region_daily (
    event_date_utc date, country text, region text,
    event_count integer NOT NULL, avg_magnitude double precision, max_magnitude double precision,
    avg_depth_km double precision, avg_significance double precision, tsunami_count integer NOT NULL,
    PRIMARY KEY (event_date_utc, country, region)
);
