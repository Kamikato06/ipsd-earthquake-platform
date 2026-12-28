"""Uji filter dashboard terhadap database (perlu kredensial role ipsd_dashboard)."""
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest


@pytest.fixture()
def app():
    at = AppTest.from_file(str(Path(__file__).parents[1] / "app.py"), default_timeout=40).run()
    assert not at.exception and not at.error
    return at


def shown(at) -> int:
    return int(at.metric[0].value.replace(",", ""))


def test_unfiltered_equals_database_total(app):
    assert app.metric[0].value == app.metric[1].value


def test_combined_filters_only_narrow(app):
    total = shown(app)
    app.multiselect(key="f_country").set_value(["United States"]).run()
    usa = shown(app)
    app.multiselect(key="f_magcat").set_value(["Light"]).run()
    usa_light = shown(app)
    app.slider(key="f_mag").set_value((4.5, 10.0)).run()
    assert not app.exception
    assert total > usa > usa_light > shown(app) > 0


def test_date_filter_limits_time_series(app):
    total, (first, last) = shown(app), app.date_input(key="f_dates").value
    app.date_input(key="f_dates").set_value((first, first)).run()
    assert not app.exception
    assert 0 < shown(app) < total and str(first) in app.caption[0].value


def test_impossible_filter_shows_message_not_crash(app):
    app.slider(key="f_mag").set_value((9.9, 10.0)).run()
    assert not app.exception and "Tidak ada event" in app.warning[0].value


def test_reset_restores_everything(app):
    total = shown(app)
    app.multiselect(key="f_depthcat").set_value(["Deep"]).run()
    assert shown(app) < total
    app.button[0].click().run()
    assert shown(app) == total
