"""Uji batas window UTC, chunking, dan pagination (tanpa akses jaringan)."""
from datetime import timedelta

import pytest

from etl.ingestion import (daily_chunks, fetch_chunk, flatten_feature, make_window, parse_utc, trim_to_window,
                           window_params)


def test_end_covers_last_second():
    w = make_window("2026-12-01T00:00:00Z", "2026-12-12T23:59:59Z")
    assert w.end_ms - w.start_ms == 12 * 86_400_000 - 1


def test_chunks_have_no_gap_or_overlap():
    w = make_window("2026-12-01T00:00:00Z", "2026-12-12T23:59:59Z")
    chunks = daily_chunks(w)
    assert len(chunks) == 12
    assert chunks[0].start == w.start and chunks[-1].end == w.end
    assert all(b.start - a.end == timedelta(milliseconds=1) for a, b in zip(chunks, chunks[1:]))


def test_partial_window_chunks():
    chunks = daily_chunks(make_window("2026-12-01T18:30:00Z", "2026-12-03T06:00:00Z"))
    assert [c.start.hour for c in chunks] == [18, 0, 0]


def test_local_time_is_converted_and_naive_rejected():
    assert parse_utc("2026-12-01T07:00:00+07:00") == parse_utc("2026-12-01T00:00:00Z")
    with pytest.raises(ValueError):
        parse_utc("2026-12-01T00:00:00")
    with pytest.raises(ValueError):
        make_window("2026-12-02T00:00:00Z", "2026-12-01T00:00:00Z")


class FakeSession:
    def __init__(self, total):
        self.total, self.offsets = total, []

    def get(self, url, params, timeout):
        self.offsets.append(params["offset"])
        ids = range(params["offset"], min(params["offset"] + params["limit"], self.total + 1))
        page = [{"id": str(i)} for i in ids]
        return type("R", (), {"raise_for_status": lambda s: None, "json": lambda s: {"features": page}})()


@pytest.mark.parametrize("total,pages", [(0, 1), (5, 1), (10, 2), (25, 3)])
def test_pagination_returns_every_record_once(total, pages):
    session = FakeSession(total)
    chunk = daily_chunks(make_window("2026-12-01T00:00:00Z", "2026-12-01T23:59:59Z"))[0]
    features, n_pages = fetch_chunk(session, chunk, page_size=10)
    assert [f["id"] for f in features] == [str(i) for i in range(1, total + 1)]
    assert n_pages == pages


def test_flatten_normalizes_types_and_missing_parts():
    row = flatten_feature({"id": "x", "properties": {"mag": 2, "time": 5}, "geometry": {"coordinates": [1, 2, 3]}})
    assert isinstance(row["magnitude"], float) and isinstance(row["depth_km"], float)
    assert flatten_feature({})["latitude"] is None


def test_endtime_is_rounded_up_because_api_ignores_fractions():
    params = window_params(make_window("2026-12-12T00:00:00Z", "2026-12-12T23:59:59Z"))
    assert (params["starttime"], params["endtime"]) == ("2026-12-12T00:00:00Z", "2026-12-13T00:00:00Z")


def test_trim_keeps_last_millisecond_and_drops_next_midnight():
    w = make_window("2026-12-12T00:00:00Z", "2026-12-12T23:59:59Z")
    times = [w.start_ms - 1, w.start_ms, w.end_ms, w.end_ms + 1, None]
    kept = trim_to_window([{"properties": {"time": t}} for t in times], w)
    assert [f["properties"]["time"] for f in kept] == [w.start_ms, w.end_ms, None]
