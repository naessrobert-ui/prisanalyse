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


PG_MILJO = ("SKATT_DATABASE_URL", "REGNSKAP_DATABASE_URL", "DATABASE_URL_REGNSKAP")


def _app() -> Flask:
    app = Flask(__name__, template_folder=str(ROOT / "templates"))
    app.config["TESTING"] = True
    app.register_blueprint(skatt_routes.skatt_bp)
    return app


@pytest.fixture()
def klient(tmp_path, monkeypatch):
    db = bygg.skriv_privat_db(tmp_path, _vg_rader(), _ba_rader())
    for navn in PG_MILJO:
        monkeypatch.delenv(navn, raising=False)
    monkeypatch.setenv("SKATT_DB_PATH", str(db))
    skatt_routes._db_state.clear()
    yield _app().test_client()
    skatt_routes._db_state.clear()


@pytest.fixture()
def pg_klient(tmp_path, monkeypatch):
    """Kjører mot ekte PostgreSQL når SKATT_TEST_PG_URL er satt (hoppes over ellers)."""
    import os

    url = os.environ.get("SKATT_TEST_PG_URL")
    if not url:
        pytest.skip("SKATT_TEST_PG_URL er ikke satt")
    bygg.skriv_privat_db(tmp_path, _vg_rader(), _ba_rader())
    bygg.last_opp_pg(tmp_path, url)
    for navn in PG_MILJO:
        monkeypatch.delenv(navn, raising=False)
    monkeypatch.setenv("SKATT_DATABASE_URL", url)
    monkeypatch.setattr(skatt_routes, "LOKAL_DB", tmp_path / "ingen.sqlite")
    monkeypatch.delenv("SKATT_DB_PATH", raising=False)
    skatt_routes._db_state.clear()
    yield _app().test_client()
    skatt_routes._db_state.clear()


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


@pytest.mark.parametrize("navn", ["klient", "pg_klient"])
def test_periode_summerer_per_person(navn, request):
    klient = request.getfixturevalue(navn)
    j = klient.get("/skatt/api/periode/kommune/4601?fra=2024&til=2025&sorter=sum_inntekt").get_json()
    assert j["aar_med_data"] == 2
    kari = j["personer"][0]
    assert kari["navn"] == "KARI NORDMANN"
    assert kari["antall_aar"] == 2 and kari["sum_inntekt"] == 17_000_000
    assert kari["snitt_inntekt"] == 8_500_000
    ola = next(p for p in j["personer"] if p["navn"] == "OLA NORDMANN")
    assert ola["snitt_inntekt"] == 5_000_000  # snitt over år på listen
    j2 = klient.get("/skatt/api/periode/kommune/4601?fra=2024&til=2025&snitt=periode").get_json()
    ola2 = next(p for p in j2["personer"] if p["navn"] == "OLA NORDMANN")
    assert ola2["snitt_inntekt"] == 2_500_000  # snitt over hele perioden
    assert klient.get("/skatt/api/periode/kommune/4601?sorter=drop").status_code == 400
    assert klient.get("/skatt/api/periode/postnr/5003?fra=2024&til=2025").get_json()["personer"][0]["navn"] == "Kari Nordmann"


@pytest.mark.parametrize("navn", ["klient", "pg_klient"])
def test_postnr_og_personhistorikk(navn, request):
    klient = request.getfixturevalue(navn)
    j = klient.get("/skatt/api/kommune/4601?aar=2025").get_json()
    assert [p["navn"] for p in j["lister"]["formue"]] == ["OLA NORDMANN", "KARI NORDMANN"]

    j = klient.get("/skatt/api/postnr/5003?aar=2025").get_json()
    assert j["lister"]["inntekt"][0]["navn"] == "Kari Nordmann"

    sok = klient.get("/skatt/api/sok?q=kari nord").get_json()["treff"]
    assert len(sok) == 1 and sok[0]["fodselsaar"] == 1960

    p = klient.get("/skatt/api/person?navn_sok=kari nordmann&fodselsaar=1960").get_json()
    assert [r["aar"] for r in p["vg"]] == [2024, 2025]
    assert p["ba"][0]["postnummer"] == "5003"
    assert p["vg"][0]["kommunenavn"] == "Bergen"


def test_uten_persondata_gir_503(tmp_path, monkeypatch):
    monkeypatch.setenv("SKATT_DB_PATH", str(tmp_path / "finnes_ikke.sqlite"))
    monkeypatch.setattr(skatt_routes, "LOKAL_DB", tmp_path / "finnes_ikke_heller.sqlite")
    for navn in PG_MILJO:
        monkeypatch.delenv(navn, raising=False)
    skatt_routes._db_state.clear()
    r = _app().test_client().get("/skatt/api/kommune/4601")
    assert r.status_code == 503
    assert r.get_json()["status"] == "mangler"
    skatt_routes._db_state.clear()


def test_pg_som_ikke_svarer_gir_feil_status(tmp_path, monkeypatch):
    monkeypatch.setattr(skatt_routes, "LOKAL_DB", tmp_path / "ingen.sqlite")
    monkeypatch.delenv("SKATT_DB_PATH", raising=False)
    for navn in PG_MILJO:
        monkeypatch.delenv(navn, raising=False)
    monkeypatch.setenv("SKATT_DATABASE_URL", "postgresql://x:y@127.0.0.1:1/ingen")
    skatt_routes._db_state.clear()
    r = _app().test_client().get("/skatt/api/sok?q=kari")
    assert r.status_code == 503
    assert r.get_json()["status"] == "feil"
    skatt_routes._db_state.clear()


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


def test_lonnsvekst_endepunkt(klient):
    j = klient.get("/skatt/api/aggregater/lonnsvekst").get_json()
    assert j["vekst"]["2025"] == 4.9
    assert set(map(int, j["vekst"])) >= set(range(2013, 2026))


def test_utvidet_kommuneliste_slaar_sammen_vg_og_ba(tmp_path, monkeypatch):
    vg = _vg_rader()
    ba = pd.concat([_ba_rader(), pd.DataFrame([
        # Samme som Ola i VG, men navnet er skrevet annerledes: matches på tall.
        {**_ba_rader().iloc[0].to_dict(), "postnummer": "5006", "navn": "Ola J. Nordmann",
         "fodselsaar": 1955, "inntekt": 5_000_000, "formue": 900_000_000},
        # Ny person som bare finnes på BA-lista.
        {**_ba_rader().iloc[0].to_dict(), "postnummer": "5006", "plass": 2, "navn": "Per Hansen",
         "fodselsaar": 1970, "inntekt": 3_000_000, "formue": 10_000_000},
        # Annen kommune (Oslo): skal ikke tas med.
        {**_ba_rader().iloc[0].to_dict(), "postnummer": "0150", "navn": "Anne Oslo", "fodselsaar": 1980},
    ])], ignore_index=True)
    db = bygg.skriv_privat_db(tmp_path, vg, ba)
    for navn in PG_MILJO:
        monkeypatch.delenv(navn, raising=False)
    monkeypatch.setenv("SKATT_DB_PATH", str(db))
    skatt_routes._db_state.clear()
    klient = _app().test_client()

    uten = klient.get("/skatt/api/kommune/4601?aar=2025").get_json()
    assert "utvidet" not in uten

    j = klient.get("/skatt/api/kommune/4601?aar=2025&utvid=1").get_json()
    rader = j["utvidet"]
    assert [r["navn"] for r in rader] == ["KARI NORDMANN", "OLA NORDMANN", "Per Hansen"]
    assert [r["plass"] for r in rader] == [1, 2, 3]
    assert [r["kilde"] for r in rader] == ["VG + BA", "VG + BA", "BA"]
    assert rader[1]["postnummer"] == "5006"
    assert all("navn_sok" not in r for r in rader)
    info = j["utvidet_info"]
    assert info["fra_vg"] == 2 and info["nye_fra_ba"] == 1 and info["antall"] == 3
    # De vanlige listene er uendret.
    assert [p["navn"] for p in j["lister"]["inntekt"]] == ["KARI NORDMANN", "OLA NORDMANN"]
    skatt_routes._db_state.clear()


def test_stedssok_kommune_og_postnummer(klient):
    j = klient.get("/skatt/api/steder?q=bergen").get_json()
    assert j["kommuner"][0] == {"kode": "4601", "navn": "Bergen", "innbyggere": j["kommuner"][0]["innbyggere"]}
    assert all(p["poststed"].lower() == "bergen" for p in j["postnr"])
    assert klient.get("/skatt/api/steder?q=4601").get_json()["kommuner"][0]["navn"] == "Bergen"
    p = klient.get("/skatt/api/steder?q=3580").get_json()["postnr"][0]
    assert p["kode"] == "3580" and p["poststed"] == "Geilo" and p["kommunenavn"] == "Hol"
    # Delord: «trondheim» treffer «Trondheim - Tråante».
    assert klient.get("/skatt/api/steder?q=tråante").get_json()["kommuner"][0]["kode"] == "5001"
    assert klient.get("/skatt/api/steder?q=x").get_json() == {"kommuner": [], "postnr": []}


def test_stedssok_virker_uten_persondata(tmp_path, monkeypatch):
    monkeypatch.setenv("SKATT_DB_PATH", str(tmp_path / "finnes_ikke.sqlite"))
    monkeypatch.setattr(skatt_routes, "LOKAL_DB", tmp_path / "finnes_ikke_heller.sqlite")
    for navn in PG_MILJO:
        monkeypatch.delenv(navn, raising=False)
    r = _app().test_client().get("/skatt/api/steder?q=geilo")
    assert r.status_code == 200 and r.get_json()["postnr"][0]["kode"] == "3580"


def _bolig_master() -> pd.DataFrame:
    rader = []
    for i in range(6):  # 6 leiligheter i 5003 Bergen i 2025
        rader.append({"finnkode": f"a{i}", "address": f"Gate {i}, 5003 Bergen", "kommune_nr": "4601",
                      "boligtype": "Leilighet", "ny_brukt": "Brukt", "totalpris": 4_000_000 + i * 100_000,
                      "m2_pris": 60_000 + i * 1_000, "publisert_dato": "2025-03-01"})
    rader.append({**rader[0], "finnkode": "a0"})  # duplikat
    rader.append({**rader[0], "finnkode": "ny1", "ny_brukt": "Nybygg"})  # nybygg holdes utenfor
    rader.append({"finnkode": "e1", "address": "Vei 1, 3580 Geilo", "kommune_nr": "3330", "boligtype": "Enebolig",
                  "ny_brukt": "Brukt", "totalpris": 9_000_000, "m2_pris": 50_000, "publisert_dato": "2025-05-01"})
    rader.append({"finnkode": "u1", "address": "Uten postnummer", "kommune_nr": "4601", "boligtype": "Rekkehus",
                  "ny_brukt": "Brukt", "totalpris": 5_000_000, "m2_pris": 40_000, "publisert_dato": "2024-02-01"})
    return pd.DataFrame(rader)


def test_boligaggregater_per_postnr_og_kommune():
    import skatt_bolig

    pnr = {"5003": "4601", "3580": "3330"}
    d = skatt_bolig.bygg(_bolig_master(), pnr, {"4601", "3330"})
    f = d["felt"]
    berg = dict(zip(f, d["postnr"]["2025"]["5003"]))
    assert berg["bolig_n"] == 6 and berg["bolig_n_leil"] == 6
    assert berg["bolig_m2"] == 62_500 and berg["bolig_pris"] == 4_250_000
    geilo = dict(zip(f, d["postnr"]["2025"]["3580"]))
    assert geilo["bolig_n"] == 1 and geilo["bolig_m2"] is None  # under MIN_N
    # Kommune: via postnummer, og kommune_nr når adressen mangler postnummer.
    assert dict(zip(f, d["kommune"]["2025"]["4601"]))["bolig_n"] == 6
    assert dict(zip(f, d["kommune"]["2024"]["4601"]))["bolig_n"] == 1
    assert d["uten_postnr"] == 1
    assert skatt_bolig.postnummer_fra_adresse(pd.Series(["Gate 1, 5003 Bergen", "1234 Sted", None])).tolist()[:2] == ["5003", "1234"]


def test_bolig_endepunkt(klient, monkeypatch):
    monkeypatch.setattr(skatt_routes, "_bolig_master_df", _bolig_master)
    skatt_routes._bolig_cache.clear()
    j = klient.get("/skatt/api/aggregater/bolig").get_json()
    assert "5003" in j["postnr"]["2025"] and "4601" in j["kommune"]["2025"]

    def feiler():
        raise RuntimeError("ingen S3")
    monkeypatch.setattr(skatt_routes, "_bolig_master_df", feiler)
    skatt_routes._bolig_cache.clear()
    r = klient.get("/skatt/api/aggregater/bolig")
    assert r.status_code == 503


def test_boligaggregater_finner_postnummer_fra_koordinater():
    import skatt_bolig

    df = pd.DataFrame([{
        "finnkode": f"k{i}", "address": "Skiveien 1, Geilo", "kommune_nr": None, "boligtype": "Leilighet",
        "ny_brukt": "Brukt", "totalpris": 5_000_000, "m2_pris": 70_000, "publisert_dato": "2025-06-01",
        "latitude": 60.4862, "longitude": 8.2252,
    } for i in range(5)])
    d = skatt_bolig.bygg(df, {"3580": "3330"}, {"3330"})
    rad = dict(zip(d["felt"], d["postnr"]["2025"]["3580"]))
    assert rad["bolig_n"] == 5 and rad["bolig_m2"] == 70_000
    assert "3330" in d["kommune"]["2025"] and d["uten_postnr"] == 0


def test_lonn_over_grense_bare_naar_lista_er_komplett():
    df = pd.DataFrame({
        "personinntekt_est": [2_000_000, 1_500_000, 900_000],
        "lonn_palitelig": [1, 0, 1],
    })
    assert bygg._lonn_over_grense(df, komplett=False) == {"n_lonn14": None, "snitt_lonn14": None, "usikker_lonn14": None}
    r = bygg._lonn_over_grense(df, komplett=True)
    assert r["n_lonn14"] == 2 and r["snitt_lonn14"] == 1_750_000 and r["usikker_lonn14"] == 50.0


def test_utbytteskatt_for_formuesskatt():
    t = bygg.utbytteskatt_sats(2025)
    assert round(t, 4) == 0.3784
    utb, skatt = bygg.utbytteskatt_for_formuesskatt(2025, 1_000_000, 10_000_000, 5_000_000)
    assert utb == round(1_000_000 / (1 - t)) and skatt == round(utb * t)
    # Begrenset av finansinntekten
    assert bygg.utbytteskatt_for_formuesskatt(2025, 1_000_000, 500_000, 5_000_000) == (500_000, round(500_000 * t))
    # Utenfor utvalget: liten formuesskatt i forhold til inntekt, eller ingen finansinntekt
    assert bygg.utbytteskatt_for_formuesskatt(2025, 100_000, 5_000_000, 5_000_000) == (0, 0)
    assert bygg.utbytteskatt_for_formuesskatt(2025, 1_000_000, 0, 5_000_000) == (0, 0)


def test_topplister_har_utbytteskatt(klient):
    j = klient.get("/skatt/api/kommune/4601?aar=2025").get_json()
    rad = j["lister"]["inntekt"][0]
    assert "utbytteskatt_fs" in rad and "utbytte_fs" in rad
    s = klient.get("/skatt/api/utbytteskatt-satser").get_json()
    assert s["satser"]["2025"] == 37.84
