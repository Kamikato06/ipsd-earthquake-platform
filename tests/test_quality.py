"""Uji quality gate dan enrichment memakai record sintetis (tidak pernah masuk database)."""
import pytest

from etl.ingestion import make_window, write_jsonl
from etl.quality import RAW_SCHEMA, apply_quality_gate, build_spark, build_summaries, enrich, read_raw

W = make_window("2026-12-01T00:00:00Z", "2026-12-01T23:59:59Z")


@pytest.fixture(scope="module")
def spark():
    session = build_spark()
    yield session
    session.stop()


def rec(event_id, **changes):
    base = dict.fromkeys(f.name for f in RAW_SCHEMA)
    return base | {"event_id": event_id, "time_ms": W.start_ms, "updated_ms": 1, "latitude": 0.0, "longitude": 100.0,
                   "depth_km": 10.0, "magnitude": 3.0, "place": "10 km N of X, Indonesia"} | changes


def load(spark, tmp_path, records):
    return read_raw(spark, write_jsonl(records, str(tmp_path / "raw.jsonl")))


def test_each_rule_and_boundaries(spark, tmp_path):
    records = [
        rec("ok_start"), rec("ok_end", time_ms=W.end_ms), rec("ok_zero", magnitude=0.0, depth_km=0.0),
        rec("before", time_ms=W.start_ms - 1), rec("after", time_ms=W.end_ms + 1), rec(None), rec("  "),
        rec("no_time", time_ms=None), rec("bad_lat", latitude=91.0), rec("no_lon", longitude=None),
        rec("no_mag", magnitude=None), rec("neg_both", magnitude=-0.5, depth_km=-1.0), rec("no_depth", depth_km=None),
        rec("dup", updated_ms=1), rec("dup", updated_ms=2, magnitude=4.4),
    ]
    clean, rejected = apply_quality_gate(load(spark, tmp_path, records), W.start_ms, W.end_ms)
    kept = {r.event_id: r.magnitude for r in clean.collect()}
    assert set(kept) == {"ok_start", "ok_end", "ok_zero", "dup"} and kept["dup"] == 4.4
    reasons = sorted((r.event_id or "", r.rejection_reason) for r in rejected.collect())
    assert reasons == sorted([
        ("before", "OUTSIDE_UTC_WINDOW"), ("after", "OUTSIDE_UTC_WINDOW"), ("", "MISSING_EVENT_ID"),
        ("  ", "MISSING_EVENT_ID"), ("no_time", "MISSING_EVENT_TIME"), ("bad_lat", "INVALID_COORDINATES"),
        ("no_lon", "INVALID_COORDINATES"), ("no_mag", "MISSING_MAGNITUDE"),
        ("neg_both", "NEGATIVE_MAGNITUDE|NEGATIVE_DEPTH"), ("no_depth", "MISSING_DEPTH"), ("dup", "DUPLICATE_EVENT_ID")])


def test_enrichment(spark, tmp_path):
    cases = {   # id: (perubahan, magnitude_category, depth_category, region, country)
        "a": (dict(magnitude=3.99, depth_km=69.9, place="1 km N of Y, CA"), "Minor", "Shallow", "California", "United States"),
        "b": (dict(magnitude=4.0, depth_km=70.0, place="south of the Fiji Islands"), "Light", "Intermediate", "Fiji Islands", "Fiji Islands"),
        "c": (dict(magnitude=5.0, depth_km=300.0, place="Fiji region"), "Moderate", "Intermediate", "Fiji", "Fiji"),
        "d": (dict(magnitude=6.0, depth_km=300.1, place="northern Mid-Atlantic Ridge"), "Strong", "Deep", "Mid-Atlantic Ridge", "Mid-Atlantic Ridge"),
        "e": (dict(place="5 km S of Tbilisi, Georgia", longitude=44.8), "Minor", "Shallow", "Georgia", "Georgia"),
        "f": (dict(place="5 km S of Macon, Georgia", longitude=-83.6), "Minor", "Shallow", "Georgia", "United States"),
        "g": (dict(place=None), "Minor", "Shallow", "Unknown", "Unknown"),
        "h": (dict(place="South Sandwich Islands region"), "Minor", "Shallow", "South Sandwich Islands", "South Sandwich Islands"),
        "j": (dict(place="Bonin Islands, Japan region"), "Minor", "Shallow", "Japan", "Japan"),
        "i": (dict(place="southeast of Easter Island"), "Minor", "Shallow", "Easter Island", "Easter Island"),
    }
    raw = load(spark, tmp_path, [rec(k, **v[0]) for k, v in cases.items()])
    events = enrich(raw)
    got = {r.event_id: (r.magnitude_category, r.depth_category, r.region, r.country) for r in events.collect()}
    assert got == {k: v[1:] for k, v in cases.items()}
    row = events.selectExpr("cast(event_time_utc as string) t", "event_hour_utc h", "day_of_week d").first()
    assert (row.t, row.h, row.d) == ("2026-12-01 00:00:00", 0, "Tuesday")
    for df in build_summaries(events).values():
        assert df.agg({"event_count": "sum"}).first()[0] == len(cases)
