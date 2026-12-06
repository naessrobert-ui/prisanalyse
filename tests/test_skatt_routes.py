from __future__ import annotations

import gzip
import json
from pathlib import Path

import pandas as pd
import pytest
from flask import Flask

import skatt_routes
from scripts import bygg_skatt_data as bygg

ROOT = Path(__file__).resolve().parents[1]


def _vg_rader() -> pd.DataFrame:
    rader = []
    for plass, (navn, f, inntekt, formue) in enumerate([
        ("KARI NORDMANN", 1960, 9_000_000, 400_000_000),
        ("OLA NORDMANN", 1955, 5_000_000, 900_000_000),
    ], start=1):
        rader.append({
            "aar": 2025, "kommune": "4601", "navn": navn, "fodselsaar": f,
            "inntekt": inntekt, "formue": formue, "skatt": 1_000_000, "formuesskatt": 100_000,
            "personinntekt_est": 1_500_000, "finansinntekt_est": 7_000_000, "effektiv_skatt": 30.0,
            "profil": "kapitaleier", "p_inntekt": plass, "p_formue": 3 - plass, "p_skatt": plass,
        })
    rader.append({**rader[0], "aar": 2024, "inntekt": 8_000_000})
    df = pd.DataFrame(rader)
    for c in ("p_inntekt", "p_formue", "p_skatt"):
        df[c] = df[c].astype("Int16")
    return df


def _ba_rader() -> pd.DataFrame:
    return pd.DataFrame([{
        "aar": 2025, "postnummer": "5003", "plass": 1, "navn": "Kari Nordmann", "fodselsaar": 1960,
        "inntekt": 9_000_000, "formue": 400_000_000, "skatt": 1_000_000, "formuesskatt": 100_000,
        "personinntekt_est": 1_500_000, "finansinntekt_est": 7_000_000, "effektiv_skatt": 30.0,
        "profil": "kapitaleier",
    }])


@pytest.fixture()
def klient(tmp_path, monkeypatch):
    db = bygg.skriv_privat_db(tmp_path, _vg_rader(), _ba_rader())
    monkeypatch.setenv("SKATT_DB_PATH", str(db))
    skatt_routes._db_state.update(sti=None, status=None, feil=None, traad=None)
    app = Flask(__name__, template_folder=str(ROOT / "templates"))
    app.config["TESTING"] = True
    app.register_blueprint(skatt_routes.skatt_bp)
    yield app.test_client()
    skatt_routes._db_state.update(sti=None, status=None, feil=None, traad=None)


def test_side_rendres(klient):
    r = klient.get("/skatt/")
    assert r.status_code == 200
    assert "Skattelistene på kart" in r.get_data(as_text=True)


def test_aggregater_uten_navn_og_med_gzip(klient):
    r = klient.get("/skatt/api/aggregater/kommune", headers={"Accept-Encoding": "gzip"})
    assert r.status_code == 200
    assert r.headers["Content-Encoding"] == "gzip"
    data = json.loads(gzip.decompress(r.data))
    assert "4601" in data["kommuner"]
    assert "sum_formue" in data["felt"]
    assert len(data["data"]["2025"]) >= 356
    # De offentlige filene skal aldri inneholde navn.
    for niva in ("kommune", "postnr"):
        agg = json.loads(skatt_routes.AGGREGAT_FILER[niva].read_text(encoding="utf-8"))
        assert not {"navn", "fodselsaar", "plass"} & set(agg["felt"])
        for per_aar in agg["data"].values():
            for verdier in per_aar.values():
                assert not any(isinstance(v, str) for v in verdier)
    assert klient.get("/skatt/api/aggregater/ukjent").status_code == 404


def test_kommuneliste_sortert_per_liste(klient):
    r = klient.get("/skatt/api/kommune/4601?aar=2025")
    assert r.status_code == 200
    j = r.get_json()
    assert j["navn"] == "Bergen"
    assert [p["navn"] for p in j["lister"]["inntekt"]] == ["KARI NORDMANN", "OLA NORDMANN"]
    assert [p["navn"] for p in j["lister"]["formue"]] == ["OLA NORDMANN", "KARI NORDMANN"]
    assert klient.get("/skatt/api/kommune/abc").status_code == 400


def test_postnr_og_personhistorikk(klient):
    j = klient.get("/skatt/api/postnr/5003?aar=2025").get_json()
    assert j["lister"]["inntekt"][0]["navn"] == "Kari Nordmann"

    sok = klient.get("/skatt/api/sok?q=kari nord").get_json()["treff"]
    assert len(sok) == 1 and sok[0]["fodselsaar"] == 1960

    p = klient.get("/skatt/api/person?navn_sok=kari nordmann&fodselsaar=1960").get_json()
    assert [r["aar"] for r in p["vg"]] == [2024, 2025]
    assert p["ba"][0]["postnummer"] == "5003"


def test_uten_persondata_gir_503(tmp_path, monkeypatch):
    monkeypatch.setenv("SKATT_DB_PATH", str(tmp_path / "finnes_ikke.sqlite"))
    monkeypatch.setattr(skatt_routes, "LOKAL_DB", tmp_path / "finnes_ikke_heller.sqlite")
    monkeypatch.delenv("S3_BUCKET_NAME", raising=False)
    monkeypatch.delenv("SKATT_S3_BUCKET", raising=False)
    skatt_routes._db_state.update(sti=None, status=None, feil=None, traad=None)
    app = Flask(__name__, template_folder=str(ROOT / "templates"))
    app.register_blueprint(skatt_routes.skatt_bp)
    r = app.test_client().get("/skatt/api/kommune/4601")
    assert r.status_code == 503
    assert r.get_json()["status"] == "mangler"
    skatt_routes._db_state.update(sti=None, status=None, feil=None, traad=None)


def test_kodeoversetter_slaar_sammen_og_faller_tilbake_paa_navn():
    endringer = [
        ("2020-01-01", "1201", "Bergen", "4601", "Bergen"),
        ("2020-01-01", "1507", "Ålesund", "1507", "Ålesund"),
        ("2024-01-01", "1507", "Ålesund", "1508", "Ålesund"),
        ("2024-01-01", "1507", "Ålesund", "1580", "Haram"),
    ]
    kommuner = {"4601": "Bergen", "1508": "Ålesund", "1580": "Haram", "3454": "Vang"}
    f = bygg.lag_kodeoversetter(endringer, kommuner)
    assert f(2019, "1201", "Bergen") == "4601"
    assert f(2022, "1507", "Ålesund") == "1508"
    assert f(2024, "4601", "Bergen") == "4601"
    assert f(2022, "0414", "Vang") == "3454"
