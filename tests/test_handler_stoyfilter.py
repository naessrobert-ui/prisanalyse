"""Tester for støyfilteret i handler_varsel: motparter/blokkhandler, selskapshendelser og meglerkonti."""

from __future__ import annotations

import datetime as dt
import os
import sqlite3
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import handler_data_beste as hdb  # noqa: E402
import handler_varsel as hv  # noqa: E402

D = dt.date
DAG = "2026-12-10"


@pytest.fixture(autouse=True)
def _isoler_lagring(monkeypatch, tmp_path):
    monkeypatch.setattr(hv, "_STATE_PATH", tmp_path / "state.json")
    monkeypatch.setattr(hv, "_SIG_PATH", tmp_path / "signaler.json")


def _db(path):
    """AZT: ISAR selger 862k, BELVEDERE kjøper 703k, SANDBERG selger 190k (blokk).
    JACK: tre eiere med 90 % av aksjene helt ute samme dag (oppkjøp).
    """
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE investor (investor_id TEXT PRIMARY KEY, investor_type TEXT,
            first_name TEXT, last_name TEXT, country_code TEXT, raw_id TEXT);
        CREATE TABLE security (isin TEXT PRIMARY KEY, ticker TEXT, isin_name TEXT, last_price REAL,
            issued_shares REAL);
        CREATE TABLE position_change (isin TEXT, investor_id TEXT, date_today TEXT,
            holding_today REAL, holding_yesterday REAL, price_today REAL, price_yesterday REAL,
            change_qty REAL, PRIMARY KEY (isin, investor_id, date_today));
        """
    )
    conn.executemany("INSERT INTO investor VALUES (?,?,?,?,?,?)", [
        ("ISAR", "Selskap", "ISAR", "AS", "NO", None),
        ("BELV", "Selskap", "BELVEDERE", "AS", "NO", None),
        ("SAND", "Person", "JON RØMER", "SANDBERG", "NO", None),
        ("HG", "Selskap", "HG PROJECTCO 1", "AS", "NO", None),
        ("ARV", "Selskap", "AR VEKST", "AS", "NO", None),
        ("HS", "Person", "HENNING", "SIMONSEN", "NO", None),
        ("ABG", "Selskap", "MEGLERKONTO INNLAND ABG SUNDAL", "COLLIER ASA", "NO", None),
    ])
    conn.executemany("INSERT INTO security VALUES (?,?,?,?,?)", [
        ("AZT", "AZT", "ArcticZymes Technologies ASA", 24.5, 50_000_000),
        ("JACK", "JACK", "JACKTEL AS", 6.3, 200_000_000),
    ])
    rows = []
    for inv, isin, beh in [("ISAR", "AZT", 862_000), ("BELV", "AZT", 1_800_000), ("SAND", "AZT", 190_000),
                           ("HG", "JACK", 170_000_000), ("ARV", "JACK", 6_000_000),
                           ("HS", "JACK", 4_000_000), ("ABG", "AZT", 100_000)]:
        rows.append((isin, inv, "2026-03-01", beh, beh - 10, 0, 20.0, 10))
    rows += [
        ("AZT", "ISAR", DAG, 0, 862_000, 0, 24.5, -862_000),
        ("AZT", "BELV", DAG, 2_503_000, 1_800_000, 0, 24.5, 703_000),
        ("AZT", "SAND", DAG, 0, 190_000, 0, 24.5, -190_000),
        ("AZT", "ABG", DAG, 20_000, 100_000, 0, 24.5, -80_000),
        ("JACK", "HG", DAG, 0, 170_000_000, 0, 6.3, -170_000_000),
        ("JACK", "ARV", DAG, 0, 6_000_000, 0, 6.3, -6_000_000),
        ("JACK", "HS", DAG, 0, 4_000_000, 0, 6.3, -4_000_000),
    ]
    conn.executemany("INSERT INTO position_change VALUES (?,?,?,?,?,?,?,?)", rows)
    conn.commit()
    conn.close()


@pytest.fixture
def conn(tmp_path):
    p = str(tmp_path / "h.db")
    _db(p)
    c = sqlite3.connect(p)
    c.row_factory = sqlite3.Row
    yield c
    c.close()


def test_meglerkonto_er_nominee():
    assert hdb.er_nominee("MEGLERKONTO INNLAND ABG SUNDAL COLLIER ASA")
    assert not hdb.er_nominee("MEGLERHUSET HOLDING AS")


def test_selskapshendelse_finnes(conn):
    h = hv.finn_selskapshendelser(conn, ["AZT", "JACK"], D(2026, 12, 10), D(2026, 12, 10))
    assert set(h) == {"JACK"}   # AZT: to eiere ute, under grensen på tre
    assert h["JACK"][0]["eiere_ute"] == 3
    assert h["JACK"][0]["andel_aksjer"] == pytest.approx(0.9)


def test_selskapshendelse_krever_andel_av_aksjene(conn):
    conn.execute("UPDATE security SET issued_shares = 2000000000 WHERE isin='JACK'")   # bare 9 %
    assert hv.finn_selskapshendelser(conn, ["JACK"], D(2026, 12, 10), D(2026, 12, 10)) == {}


def test_motparter_blokkhandel(conn):
    rader = [
        {"investor_id": "ISAR", "isin": "AZT", "start": DAG, "siste": DAG, "antall": -862_000},
        {"investor_id": "BELV", "isin": "AZT", "start": DAG, "siste": DAG, "antall": 703_000},
    ]
    hv.finn_motparter(conn, rader)
    isar, belv = rader
    assert isar["blokk"] and isar["motpart_txt"].startswith("Blokkhandel med BELVEDERE AS +703k")
    assert belv["blokk"] and "ISAR AS −862k" in belv["motpart_txt"] and "SANDBERG" in belv["motpart_txt"]


def test_ingen_motpart_naar_motsatt_side_mangler(conn):
    rader = [{"investor_id": "HG", "isin": "JACK", "start": DAG, "siste": DAG, "antall": -170_000_000}]
    hv.finn_motparter(conn, rader)
    assert "motpart_txt" not in rader[0]


def test_rens_stoy_flytter_hendelser_men_beholder_viktige(conn):
    def rad(inv, isin, antall, **ekstra):
        return {"investor_id": inv, "isin": isin, "start": DAG, "siste": DAG, "antall": antall,
                "belop_mnok": antall * 6.3 / 1e6, **ekstra}

    sig = {
        "fra": DAG, "til": DAG,
        "folgeliste": [rad("HS", "JACK", -4_000_000, viktig=True), rad("ARV", "JACK", -6_000_000, viktig=False)],
        "flinke": [rad("BELV", "AZT", 703_000)],
        "topp10": [rad("HG", "JACK", -170_000_000), rad("ISAR", "AZT", -862_000)],
    }
    hv._rens_stoy(sig, conn)
    assert [r["investor_id"] for r in sig["topp10"]] == ["ISAR"]
    assert [r["investor_id"] for r in sig["folgeliste"]] == ["HS"]      # Viktige blir stående
    assert "selskapshendelse" in sig["folgeliste"][0]["hendelse_txt"]
    assert [r["investor_id"] for r in sig["hendelser"]] == ["HG", "ARV"]
    assert sig["hendelser"][0]["fra_del"] == "topp10"
    assert sig["topp10"][0]["blokk"] and sig["flinke"][0]["blokk"]


def test_finn_signaler_hele_veien(conn, monkeypatch):
    monkeypatch.setattr(hv, "_folgeliste_ids", lambda conn, cfg, brukt=None, beste=None: [])
    monkeypatch.setattr(hv, "_flinke_ids", lambda conn, til, cfg: ["BELV"])
    monkeypatch.setattr(hv, "_ekskluder_topp10_ids", lambda conn: set())
    sig = hv.finn_signaler(conn, D(2026, 12, 10), D(2026, 12, 10), hv.Innstillinger(lister=[]))

    topp10 = {r["investor_id"] for r in sig["topp10"]}
    assert "ABG" not in topp10                       # meglerkonto utelatt
    assert "ISAR" in topp10 and not topp10 & {"HG", "ARV", "HS"}
    assert {r["investor_id"] for r in sig["hendelser"]} == {"HG", "ARV", "HS"}
    assert sig["flinke"][0]["investor_id"] == "BELV" and sig["flinke"][0]["blokk"]

    html = hv.bygg_html(sig)
    assert "Trolige selskapshendelser" in html and "Blokkhandel med" in html
    assert "selskapshendelser" in hv.emne(sig)
    assert hv.antall_signaler(sig) == len(sig["topp10"]) + len(sig["flinke"]) + 3


def test_stoyfilter_feil_stopper_ikke_varselet(conn, monkeypatch):
    monkeypatch.setattr(hv, "_folgeliste_ids", lambda conn, cfg, brukt=None, beste=None: [])
    monkeypatch.setattr(hv, "_flinke_ids", lambda conn, til, cfg: [])
    monkeypatch.setattr(hv, "_ekskluder_topp10_ids", lambda conn: set())

    def feil(*a, **k):
        raise RuntimeError("test")

    monkeypatch.setattr(hv, "finn_selskapshendelser", feil)
    sig = hv.finn_signaler(conn, D(2026, 12, 10), D(2026, 12, 10), hv.Innstillinger(lister=[]))
    assert sig["topp10"] and sig["hendelser"] == []
