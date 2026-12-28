"""Role 3 - Dashboard & Cloud Deployment Engineer.

Dashboard gempa yang membaca data dari Supabase (Session Pooler) dengan role hanya-baca.
"""
import math
import os
from contextlib import closing
from datetime import timedelta

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

CACHE_TTL = 600   # detik
MAG_COLORS = {"Minor": "#84b9f3", "Light": "#338ced", "Moderate": "#1b64be", "Strong": "#0e3d7e"}
DEPTH_COLORS = {"Shallow": "#257de0", "Intermediate": "#f47230", "Deep": "#00b894"}
SINGLE = "#257de0"
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]

st.set_page_config(page_title="Dashboard Gempa UTC", page_icon="🌏", layout="wide")


# ---------- Akses data ----------
def db_config() -> dict:
    """Streamlit Secrets di cloud; environment variable saat uji lokal tanpa secrets.toml."""
    try:
        return dict(st.secrets["supabase"])
    except (KeyError, FileNotFoundError):
        return {k: os.environ[f"DASHBOARD_DB_{k.upper()}"] for k in ("host", "user", "password")}


@st.cache_data(ttl=CACHE_TTL, show_spinner="Membaca data dari Supabase...")
def run_query(sql: str, params: tuple = ()) -> pd.DataFrame:
    cfg = db_config()
    with closing(psycopg2.connect(host=cfg["host"], port=5432, dbname="postgres", user=cfg["user"],
                                  password=cfg["password"], sslmode="require", connect_timeout=15,
                                  options="-c timezone=UTC")) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])


def load_bounds() -> pd.Series:
    return run_query("""SELECT min(event_date_utc) AS first_day, max(event_date_utc) AS last_day,
                               sum(event_count)::int AS total FROM public.summary_magnitude_daily""").iloc[0]


def load_events(first_day, last_day) -> pd.DataFrame:
    """Rentang tanggal disaring di database memakai indeks event_time_utc."""
    df = run_query("""SELECT event_id, event_time_utc, event_date_utc, event_hour_utc, day_of_week, magnitude,
                             magnitude_category, depth_km, depth_category, latitude, longitude, place, region,
                             country, event_type, alert_level, tsunami_flag, significance, review_status, url
                      FROM public.fact_earthquake_events
                      WHERE event_time_utc >= %s AND event_time_utc < %s ORDER BY event_time_utc DESC""",
                   (first_day, last_day + timedelta(days=1)))
    df["event_time_utc"] = pd.to_datetime(df["event_time_utc"], utc=True)
    return df


# ---------- Filter ----------
def sidebar_filters(bounds) -> tuple[pd.DataFrame, tuple]:
    st.sidebar.header("Filter")
    if st.sidebar.button("Reset semua filter", width="stretch"):
        for key in [k for k in st.session_state if k.startswith("f_")]:
            del st.session_state[key]
        st.rerun()

    dates = st.sidebar.date_input("Rentang tanggal (UTC)", (bounds.first_day, bounds.last_day),
                                  min_value=bounds.first_day, max_value=bounds.last_day, key="f_dates")
    if len(dates) != 2:
        st.sidebar.info("Pilih tanggal awal dan akhir.")
        st.stop()
    events = load_events(*dates)
    hours = st.sidebar.slider("Jam (UTC)", 0, 23, (0, 23), key="f_hours")

    countries = st.sidebar.multiselect("Negara / wilayah", sorted(events["country"].unique()), key="f_country",
                                       placeholder="Semua")
    pool = events[events["country"].isin(countries)] if countries else events
    regions = st.sidebar.multiselect("Negara bagian / subwilayah", sorted(pool["region"].unique()), key="f_region",
                                     placeholder="Semua")

    mags = st.sidebar.slider("Magnitudo", 0.0, 10.0, (0.0, 10.0), 0.1, key="f_mag")
    mag_cats = st.sidebar.multiselect("Kategori magnitudo", list(MAG_COLORS), key="f_magcat", placeholder="Semua")
    depths = st.sidebar.slider("Kedalaman (km)", 0, 800, (0, 800), 5, key="f_depth")
    depth_cats = st.sidebar.multiselect("Kategori kedalaman", list(DEPTH_COLORS), key="f_depthcat",
                                        placeholder="Semua")

    types = st.sidebar.multiselect("Tipe event", sorted(events["event_type"].dropna().unique()), key="f_type",
                                   placeholder="Semua")
    alerts = st.sidebar.multiselect("Level alert PAGER", sorted(events["alert_level"].unique()), key="f_alert",
                                    placeholder="Semua")
    tsunami = st.sidebar.checkbox("Hanya event dengan flag tsunami", key="f_tsunami")

    mask = (events["event_hour_utc"].between(*hours) & events["magnitude"].between(*mags)
            & events["depth_km"].between(*depths))
    for column, chosen in (("country", countries), ("region", regions), ("magnitude_category", mag_cats),
                           ("depth_category", depth_cats), ("event_type", types), ("alert_level", alerts)):
        if chosen:                      # filter kosong berarti semua nilai
            mask &= events[column].isin(chosen)
    if tsunami:
        mask &= events["tsunami_flag"]
    return events[mask], dates


# ---------- Tampilan ----------
def show(fig, height=340):
    fig.update_layout(height=height, margin=dict(l=8, r=8, t=44, b=8), legend_title_text="",
                      plot_bgcolor="white", bargap=0.12, font_color="#191919")
    fig.update_xaxes(showgrid=False)
    fig.update_yaxes(gridcolor="#ececec", zeroline=False)
    st.plotly_chart(fig, width="stretch")


def kpi_cards(df, total):
    cols = st.columns(5)
    cols[0].metric("Event hasil filter", f"{len(df):,}", help="Jumlah event yang lolos semua filter")
    cols[1].metric("Total di database", f"{total:,}")
    cols[2].metric("Magnitudo terbesar", f"{df['magnitude'].max():.1f}")
    cols[3].metric("Median kedalaman", f"{df['depth_km'].median():.1f} km")
    cols[4].metric("Flag tsunami", int(df["tsunami_flag"].sum()))


def tab_trend(df):
    daily = df.groupby(["event_date_utc", "magnitude_category"]).size().reset_index(name="Jumlah event")
    show(px.bar(daily, x="event_date_utc", y="Jumlah event", color="magnitude_category", color_discrete_map=MAG_COLORS,
                category_orders={"magnitude_category": list(MAG_COLORS)}, title="Jumlah event per hari (UTC)",
                labels={"event_date_utc": "Tanggal UTC", "magnitude_category": "Kategori"}))
    left, right = st.columns(2)
    with left:
        hourly = df.groupby("event_hour_utc").size().reindex(range(24), fill_value=0).reset_index(name="Jumlah event")
        show(px.bar(hourly, x="event_hour_utc", y="Jumlah event", title="Jumlah event per jam (UTC)",
                    labels={"event_hour_utc": "Jam UTC"}, color_discrete_sequence=[SINGLE]))
    with right:
        # Rata-rata per hari kalender: jumlah Senin, Selasa, dst. dalam window bisa berbeda
        per_date = df.groupby(["event_date_utc", "day_of_week"]).size().reset_index(name="n")
        dow = per_date.groupby("day_of_week")["n"].mean().reindex(DAYS).reset_index(name="Rata-rata event")
        show(px.bar(dow, x="day_of_week", y="Rata-rata event", title="Rata-rata event per hari dalam seminggu",
                    labels={"day_of_week": ""}, color_discrete_sequence=[SINGLE]))


def tab_distribution(df):
    left, right = st.columns(2)
    with left:
        show(px.histogram(df, x="magnitude", nbins=40, title="Distribusi magnitudo",
                          labels={"magnitude": "Magnitudo"}, color_discrete_sequence=[SINGLE])
             .update_yaxes(title="Jumlah event"))
    with right:
        show(px.histogram(df, x="depth_km", nbins=40, log_y=True, title="Distribusi kedalaman (sumbu Y logaritmik)",
                          labels={"depth_km": "Kedalaman (km)"}, color_discrete_sequence=[SINGLE])
             .update_yaxes(title="Jumlah event"))
    st.markdown("**Kategori magnitudo × kategori kedalaman**")
    st.dataframe(pd.crosstab(df["magnitude_category"], df["depth_category"])
                 .reindex(index=list(MAG_COLORS), columns=list(DEPTH_COLORS), fill_value=0), width="stretch")


def tab_region(df):
    level = st.radio("Kelompokkan menurut", ["country", "region"], horizontal=True,
                     format_func={"country": "Negara / wilayah", "region": "Negara bagian / subwilayah"}.get)
    stats = (df.groupby(level).agg(jumlah=("event_id", "size"), magnitudo_maks=("magnitude", "max"),
                                   rata_magnitudo=("magnitude", "mean"), rata_kedalaman_km=("depth_km", "mean"),
                                   flag_tsunami=("tsunami_flag", "sum")).round(2)
             .sort_values("jumlah", ascending=False).reset_index())
    show(px.bar(stats.head(15).iloc[::-1], x="jumlah", y=level, orientation="h", text="jumlah",
                title="15 wilayah dengan event terbanyak", labels={"jumlah": "Jumlah event", level: ""},
                color_discrete_sequence=[SINGLE]), height=480)
    st.caption("Jaringan sensor AS mencatat gempa mikro jauh lebih rapat daripada wilayah lain, jadi jumlah event "
               "tidak bisa langsung dibaca sebagai tingkat bahaya. Naikkan batas magnitudo untuk perbandingan yang adil.")
    st.dataframe(stats, width="stretch", hide_index=True)


def map_view(df) -> dict:
    """Pusatkan peta pada hasil filter; makin sempit sebarannya, makin besar zoom-nya."""
    span = max(df["longitude"].max() - df["longitude"].min(), 2 * (df["latitude"].max() - df["latitude"].min()), 2)
    if span > 180:
        return {"center": {"lat": 20, "lon": 0}, "zoom": 0.8}
    return {"center": {"lat": (df["latitude"].max() + df["latitude"].min()) / 2,
                       "lon": (df["longitude"].max() + df["longitude"].min()) / 2},
            "zoom": min(math.log2(360 / span) + 0.6, 8)}


def tab_map(df):
    points = df.assign(ukuran=df["magnitude"].clip(lower=0.5) ** 2, waktu=df["event_time_utc"].dt.strftime("%Y-%m-%d %H:%M:%S UTC"))
    fig = px.scatter_map(points, lat="latitude", lon="longitude", color="depth_category", size="ukuran", size_max=18,
                         color_discrete_map=DEPTH_COLORS, category_orders={"depth_category": list(DEPTH_COLORS)},
                         hover_name="place", **map_view(points), map_style="carto-positron", opacity=0.65,
                         title="Peta episentrum (ukuran = magnitudo, warna = kategori kedalaman)",
                         hover_data={"magnitude": True, "depth_km": True, "waktu": True, "ukuran": False,
                                     "latitude": False, "longitude": False})
    show(fig, height=560)


def tab_explorer(df):
    text = st.text_input("Cari lokasi, wilayah, atau event ID", placeholder="mis. Indonesia")
    if text:
        haystack = df["place"] + " " + df["region"] + " " + df["event_id"]
        df = df[haystack.str.contains(text, case=False, regex=False)]
    st.caption(f"{len(df):,} baris")
    st.dataframe(df, width="stretch", hide_index=True, height=460,
                 column_config={"url": st.column_config.LinkColumn("url", display_text="USGS")})
    st.download_button("Unduh CSV", df.to_csv(index=False).encode("utf-8"), "gempa_hasil_filter.csv", "text/csv")


def tab_runs():
    runs = run_query("""SELECT started_at_utc, status, window_start_utc, window_end_utc, expected_count, raw_count,
                               clean_count, rejected_count, inserted_count, updated_count, stale_removed_count,
                               execution_duration_sec::float AS execution_duration_sec, run_id::text AS run_id, error_message
                        FROM public.pipeline_run_audit ORDER BY started_at_utc DESC LIMIT 100""")
    st.dataframe(runs, width="stretch", hide_index=True)
    done = runs[runs["status"] == "SUCCESS"]
    if done.empty:
        return
    reasons = run_query("""SELECT reason AS alasan, count(*)::int AS jumlah
                           FROM public.quarantine_events q, unnest(string_to_array(q.rejection_reason, '|')) AS reason
                           WHERE q.run_id = %s GROUP BY reason ORDER BY jumlah DESC""", (done.iloc[0]["run_id"],))
    st.markdown("**Alasan karantina pada run sukses terakhir**")
    st.dataframe(reasons, hide_index=True)


def main():
    st.title("🌏 Dashboard Gempa Bumi")
    try:
        bounds = load_bounds()
    except psycopg2.OperationalError:
        st.error("Tidak bisa terhubung ke database. Periksa Streamlit Secrets dan status project Supabase.")
        st.stop()
    if pd.isna(bounds.total):
        st.info("Database masih kosong. Jalankan pipeline terlebih dahulu.")
        st.stop()
    df, dates = sidebar_filters(bounds)
    st.caption(f"Sumber: USGS · {dates[0]} s.d. {dates[1]} UTC · cache {CACHE_TTL // 60} menit")
    if df.empty:
        st.warning("Tidak ada event yang cocok dengan filter ini. Longgarkan salah satu filter.")
        st.stop()
    kpi_cards(df, int(bounds.total))
    tabs = st.tabs(["Tren waktu", "Distribusi", "Wilayah", "Peta", "Data explorer", "Riwayat pipeline"])
    views = [lambda: tab_trend(df), lambda: tab_distribution(df), lambda: tab_region(df), lambda: tab_map(df),
             lambda: tab_explorer(df), tab_runs]
    for tab, view in zip(tabs, views):
        with tab:
            view()


main()
