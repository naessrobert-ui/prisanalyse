"""Regression cases for the interactive precipitation map and newspaper."""
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from scripts import klima_norge as kn, precip_quality as qc, precip_view as view, vaer_redaksjon as vr


END = datetime(2026, 12, 19, 6, tzinfo=timezone.utc)
PEAK = END - timedelta(hours=12)
POS = {"A": (59.34, 7.71), "B": (59.35, 7.34), "C": (59.31, 7.4),
       "D": (59.28, 8.09), "E": (60.3, 8.3)}


@pytest.fixture(autouse=True)
def clear():
    view.county_data.cache_clear()
    yield
    view.county_data.cache_clear()


def test_voylen_and_cross_border_comparison(monkeypatch):
    # Bergen time zone: hourly totals ending 08:00–20:00, gap, 01:00–07:00.
    # MET Norway, SeKlima SN37580, 18–19 Dec 2026 (CC BY 3.0 NO).
    amounts = [1, .9, 1, .6, 1.6, 2.4, 3.3, 1.6, 1.9, 2.8, 10.4, 56, 18.3,
               None, None, None, None, 1.1, .9, .6, 1, 2.2, 1.6, .1]
    db = pd.DataFrame([dict(baseId=k, lat=y, lon=x, name=k, county="Telemark" if k in "AD" else "Agder")
                       for k, (y, x) in POS.items()])
    monkeypatch.setattr(view, "stations", lambda county, _: db[db.county == county])
    monkeypatch.setattr(view, "load_station_db", lambda: db)
    monkeypatch.setattr(view.pm, "_env_auth", lambda: None)
    calls = []

    def fetch(session, *, sources, **kwargs):
        calls.append(set(sources))
        rows = []
        for sid in sources:
            values = amounts if sid == "A" else [0.5] * 24
            for i, v in enumerate(values):
                if v is not None:
                    rows.append(dict(sourceId=sid + ":0", referenceTime=END - timedelta(hours=23-i),
                                     value=v, qualityCode=0))
        return pd.DataFrame(rows + [rows[0]])  # identical duplicate should not be counted

    monkeypatch.setattr(view.pm, "fetch_observations_interval", fetch)
    rows = view.county_data("Telemark", "last24h", END.date(), int(END.timestamp() // 900))
    assert calls == [{"A", "D"}, {"B", "C"}]
    assert {s["baseId"] for s in rows} == {"A", "D"}
    raw = next(s for s in rows if s["baseId"] == "A")
    assert raw["value"] == 109.3 and raw["count"] == 20
    assert "56,0 mm" in raw["quality_note"] and "kl. 19" in raw["quality_note"]
    assert kn.regntopp(rows, END)["sted"] == "D"
    assert kn.regntopp([raw], END) is None


def test_correlated_storm_kept_and_wrong_hour_does_not_corroborate():
    observations = {k: {PEAK: v} for k, v in zip(POS, (56, 39, 1, 0, 62))}
    assert set(qc.assess(observations, POS, hourly=True)) == {"E"}  # remote, outside 40 km
    observations["B"] = {PEAK: 1, END: 39}
    assert "A" in qc.assess(observations, POS, hourly=True)


def test_sum_only_compares_identical_hours():
    periods = [END - timedelta(hours=i) for i in range(24)]
    records = {k: {t: 2 if k == "A" else .1 for t in periods} for k in POS}
    assert "A" in qc.assess(records, POS, hourly=True)
    del records["B"][PEAK]
    assert not qc.assess(records, POS, hourly=True)
    assert "A" in qc.assess({"A": {PEAK: 56}}, POS, hourly=True)


def test_frost_flag_retained_as_raw_not_as_leader():
    frame = pd.DataFrame([dict(baseId="A", value=1.5, period=END, qualityCode=4)])
    notes = view._screen(frame, pd.DataFrame(), None, None, False)
    assert "Frost" in notes["A"] and frame.value.sum() == 1.5


def test_dailies_out_of_leaderboard_and_city_data(monkeypatch):
    stations = [dict(id=k, lat=lat, lon=lon, sted=k, fylke="Telemark") for k, (lat, lon) in POS.items()]
    rows = [dict(id=k, v=v, t="2026-12-19T00:00:00Z", el="sum(precipitation_amount P1D)",
                 quality=4 if k == "E" else 0) for k, v in zip(POS, [109, 7, 6, 10, 135])]
    monkeypatch.setattr(kn, "_frost_hent", lambda *args: rows)
    monkeypatch.setattr(kn, "BYER", [("Test", "Østlandet", *POS["A"])])
    p = kn.bygg_sist(stations, END)
    assert p["vaat"]["sted"] == "D" and p["vaat"]["antall"] == 3
    assert p["byer"][0]["verdier"]["nedbor"] < 11
    _, _, current = kn.bygg_mnd(stations, END)
    assert "A" not in current["agg"]["nedbor"]
    assert current["avvist_nedbor"] == ["A", "E"]


def test_old_payload_and_headlines_are_not_reused(monkeypatch):
    bad = dict(sted="Vøylen", mm=109.3, timer=20, slutt=time.time()-1)
    latest = dict(sted="Langangen", mm=56.3, timer=24, slutt=time.time()-1)
    monkeypatch.setattr(vr, "_sno48", lambda: [])
    old = vr.bygg({"regn24": bad})
    assert "Vøylen" in old["strom"][0]["overskrift"]
    monkeypatch.setattr(vr, "les", lambda: old)
    page = vr.forside({"regn24": latest})
    assert "Vøylen" not in str(page["saker"]) and "Vøylen" not in str(page["strom"])
    assert "Langangen" in page["strom"][0]["overskrift"]
    old.pop("regnstatus")
    monkeypatch.setattr(kn, "_les_payload", lambda: {
        "_versjon": {"regn24": 4}, "regn24": bad, "sist": {"vaat": bad, "varm": {"v": 9}}})
    clean = kn._les_lagret()
    assert "regn24" not in clean and clean["sist"] == {"varm": {"v": 9}}
    assert not vr.forside({})["strom"]
