"""Role 1 - Ingestion & Time-Window Engineer.

Mengambil event gempa USGS untuk satu window UTC eksplisit. Window dipecah per hari UTC,
setiap hari dipaginasi, lalu hasilnya diratakan (flatten) dan disimpan sebagai JSON Lines.
"""
# %% [imports]
import json
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

USGS_API = "https://earthquake.usgs.gov/fdsnws/event/1"
PAGE_SIZE = 1000          # batas keras API: 20.000 per request
HTTP_TIMEOUT = (10, 60)   # (connect, read) dalam detik
ONE_MS = timedelta(milliseconds=1)


# %% [window]
@dataclass(frozen=True)
class UtcWindow:
    """Window UTC. `end` dinormalisasi ke milidetik terakhir detik yang diminta."""
    start: datetime
    end: datetime

    @property
    def start_ms(self) -> int:
        return to_epoch_ms(self.start)

    @property
    def end_ms(self) -> int:
        return to_epoch_ms(self.end)


def to_epoch_ms(dt: datetime) -> int:
    # Aritmetika integer: menghindari pembulatan float pada dt.timestamp() * 1000
    return (dt - datetime(1970, 1, 1, tzinfo=timezone.utc)) // ONE_MS


def parse_utc(text: str) -> datetime:
    """Parse ISO-8601 dan tolak timestamp tanpa zona waktu."""
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError(f"Timestamp harus menyertakan zona waktu (mis. 'Z'): {text}")
    return dt.astimezone(timezone.utc)


def make_window(start_text: str, end_text: str) -> UtcWindow:
    start, end = parse_utc(start_text), parse_utc(end_text)
    if end.microsecond == 0:
        # 23:59:59Z -> 23:59:59.999Z, supaya event di detik terakhir tidak hilang
        end += timedelta(milliseconds=999)
    if start >= end:
        raise ValueError("window start harus lebih kecil dari window end")
    return UtcWindow(start, end)


def daily_chunks(window: UtcWindow) -> list[UtcWindow]:
    """Pecah window menjadi potongan harian UTC yang tidak tumpang tindih dan tanpa celah."""
    chunks, cursor = [], window.start
    while cursor <= window.end:
        next_midnight = (cursor + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        chunks.append(UtcWindow(cursor, min(next_midnight - ONE_MS, window.end)))
        cursor = next_midnight
    return chunks


# %% [http]
def build_session() -> requests.Session:
    """Session HTTP yang mengulang otomatis saat rate limit (429) atau error server (5xx)."""
    retry = Retry(total=5, backoff_factor=1.5, status_forcelist=(429, 500, 502, 503, 504),
                  allowed_methods=("GET",), respect_retry_after_header=True)
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = "ipsd-final-project/1.0"
    return session


def iso_ms(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def window_params(window: UtcWindow) -> dict:
    """USGS mengabaikan pecahan detik: endtime 23:59:59.999Z dibaca sebagai 23:59:59.000Z.

    Karena itu endtime dibulatkan NAIK ke detik berikutnya; kelebihannya dipotong oleh trim_to_window().
    """
    end = window.end if window.end.microsecond == 0 else window.end.replace(microsecond=0) + timedelta(seconds=1)
    return {"format": "geojson", "starttime": window.start.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "endtime": end.strftime("%Y-%m-%dT%H:%M:%SZ")}


def trim_to_window(features: list[dict], window: UtcWindow) -> list[dict]:
    """Batas presisi milidetik. Event tanpa timestamp dibiarkan lewat agar dicatat oleh quality gate."""
    def inside(feature):
        time_ms = (feature.get("properties") or {}).get("time")
        return time_ms is None or window.start_ms <= time_ms <= window.end_ms
    return [f for f in features if inside(f)]


def fetch_count(session, window: UtcWindow) -> int:
    """Jumlah event menurut API; dipakai sebagai pembanding kelengkapan setiap chunk."""
    response = session.get(f"{USGS_API}/count", params=window_params(window), timeout=HTTP_TIMEOUT)
    response.raise_for_status()
    return int(response.json()["count"])


def fetch_chunk(session, chunk: UtcWindow, page_size: int = PAGE_SIZE) -> tuple[list[dict], int]:
    """Ambil seluruh event satu chunk memakai pagination limit/offset (offset mulai dari 1)."""
    features, offset, pages = [], 1, 0
    while True:
        params = window_params(chunk) | {"orderby": "time-asc", "limit": page_size, "offset": offset}
        response = session.get(f"{USGS_API}/query", params=params, timeout=HTTP_TIMEOUT)
        response.raise_for_status()
        page = response.json()["features"]
        features.extend(page)
        pages += 1
        if len(page) < page_size:      # halaman tidak penuh = halaman terakhir
            return features, pages
        offset += page_size
        time.sleep(0.2)


# %% [flatten]
def as_float(value):
    return None if value is None else float(value)


def as_int(value):
    return None if value is None else int(value)


def flatten_feature(feature: dict) -> dict:
    """Ratakan satu GeoJSON Feature menjadi record datar dengan tipe Python yang konsisten."""
    p = feature.get("properties") or {}
    coords = list((feature.get("geometry") or {}).get("coordinates") or []) + [None] * 3
    return {
        "event_id": feature.get("id"),
        "time_ms": as_int(p.get("time")),
        "updated_ms": as_int(p.get("updated")),
        "longitude": as_float(coords[0]),
        "latitude": as_float(coords[1]),
        "depth_km": as_float(coords[2]),
        "magnitude": as_float(p.get("mag")),
        "mag_type": p.get("magType"),
        "place": p.get("place"),
        "event_type": p.get("type"),
        "alert_level": p.get("alert"),
        "tsunami": as_int(p.get("tsunami")),
        "significance": as_int(p.get("sig")),
        "felt_reports": as_int(p.get("felt")),
        "cdi": as_float(p.get("cdi")),
        "mmi": as_float(p.get("mmi")),
        "review_status": p.get("status"),
        "network": p.get("net"),
        "station_count": as_int(p.get("nst")),
        "azimuthal_gap": as_float(p.get("gap")),
        "min_distance_deg": as_float(p.get("dmin")),
        "rms": as_float(p.get("rms")),
        "url": p.get("url"),
    }


# %% [ingest]
def ingest_window(window: UtcWindow, session=None, page_size: int = PAGE_SIZE, verbose: bool = True):
    """Jalankan ingestion satu window. Mengembalikan (records, metadata per chunk, expected_count)."""
    session = session or build_session()
    records, chunk_log, expected = [], [], 0
    for chunk in daily_chunks(window):
        api_count = fetch_count(session, chunk)
        fetched, pages = fetch_chunk(session, chunk, page_size)
        if len(fetched) < api_count:
            raise RuntimeError(f"Chunk {iso_ms(chunk.start)} tidak lengkap: {len(fetched)} dari {api_count} event")
        features = trim_to_window(fetched, chunk)
        records.extend(flatten_feature(f) for f in features)
        expected += api_count - (len(fetched) - len(features))
        chunk_log.append({"chunk_start": iso_ms(chunk.start), "chunk_end": iso_ms(chunk.end), "pages": pages,
                          "api_count": api_count, "events": len(features)})
        if verbose:
            print(f"{chunk_log[-1]['chunk_start']} -> {chunk_log[-1]['chunk_end']} | "
                  f"halaman={pages} | event={len(features)}")
    return records, chunk_log, expected


def write_jsonl(records: list[dict], path: str) -> str:
    with open(path, "w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
    return path
