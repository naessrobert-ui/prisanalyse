"""Tester for verdimodellen og eiertall-koblingen. Kjør: pytest -q test_verdimodell.py"""
import sqlite3
import sys
import types
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from verdimodell import (Regnskap, Verdsetter, eierandel, fra_brreg, merverdi, multippel,  # noqa: E402
                         normalisert_driftsresultat)


def R(aar=2025, ebit=None, ek=None, lg=0.0, bank=0.0, inv=None, profit=None):
    return Regnskap(aar=aar, driftsresultat=ebit, egenkapital=ek, langsiktig_gjeld=lg, bank=bank,
                    investeringer=inv, aarsresultat=profit)


def test_multippel():
    assert multippel(None) == 7.0
    assert multippel("62.010") == 7.0
    assert multippel("68.209") == 14.0
    assert multippel("64.190") is None
    assert multippel("64.200") == 0.0   # holding: ingen driftsverdi, men ikke bank
    assert multippel("64.190") is None and multippel("66.300") == 0.0
    assert multippel("65.120") is None


def test_driftsselskap_ebit_minus_netto_gjeld():
    vs = Verdsetter({"1": {2025: R(ebit=10e6, ek=20e6, lg=30e6, bank=5e6)}})
    v = vs.verdi("1")
    assert v.metode == "drift"
    assert v.verdi == pytest.approx(7 * 10e6 - 25e6)


def test_netto_kontanter_legges_til():
    vs = Verdsetter({"1": {2025: R(ebit=10e6, ek=20e6, lg=0, bank=40e6, inv=10e6)}})
    assert vs.verdi("1").verdi == pytest.approx(70e6 + 50e6)


def test_ek_er_gulv_og_negativ_ek_blir_null():
    vs = Verdsetter({"1": {2025: R(ebit=-5e6, ek=30e6)}, "2": {2025: R(ebit=-1e6, ek=-4e6)}})
    assert vs.verdi("1").verdi == 30e6 and vs.verdi("1").metode == "EK"
    assert vs.verdi("2").verdi == 0


def test_normalisering_tre_aar_og_krav_om_siste_aar():
    h = {2023: R(2023, ebit=0), 2024: R(2024, ebit=3e6), 2025: R(2025, ebit=12e6)}
    assert normalisert_driftsresultat(h, 2025) == pytest.approx(3e6)   # median
    assert normalisert_driftsresultat({2024: R(2024, ebit=3e6)}, 2025) is None


def test_holding_far_verdien_av_datter():
    # Holding: EK 1 mill (aksjer til kost), lån 2 mill. Datter 60 %: EBIT 20 mill, ingen gjeld.
    regnskap = {"H": {2025: R(ebit=-0.1e6, ek=1e6, lg=2e6, bank=0.5e6)},
                "D": {2025: R(ebit=20e6, ek=15e6)}}
    vs = Verdsetter(regnskap, eide={"H": [("D", 0.6)]})
    v = vs.verdi("H")
    assert v.metode == "gjennomlys"
    assert v.verdi == pytest.approx(0.6 * 140e6 - 1.5e6)


def test_to_nivaa_og_sirkel():
    regnskap = {"A": {2025: R(ebit=0, ek=1e6)}, "B": {2025: R(ebit=0, ek=1e6)},
                "C": {2025: R(ebit=10e6, ek=5e6)}}
    vs = Verdsetter(regnskap, eide={"A": [("B", 1.0)], "B": [("C", 0.5), ("A", 0.1)]})
    assert vs.verdi("A").verdi == pytest.approx(35e6)   # 0.5 x 70 mill, sirkelen bidrar 0


def test_eide_uten_grunnlag_telles():
    vs = Verdsetter({"H": {2025: R(ebit=0, ek=3e6)}}, eide={"H": [("X", 1.0)]})
    v = vs.verdi("H")
    assert v.verdi == 3e6 and v.eide_mangler == 1


def test_bank_bare_ek():
    vs = Verdsetter({"B": {2025: R(ebit=500e6, ek=1000e6, lg=9000e6)}}, naering={"B": "64.190"})
    assert vs.verdi("B").verdi == 1000e6


def test_eierandel():
    assert eierandel([(50, 200)]) == 0.25
    assert eierandel([(50, 200), (10, 200)]) is None
    assert eierandel([(300, 200)]) is None
    assert eierandel([(0, 200)]) is None


def test_merverdi_trekker_fra_skatteverdi():
    vs = Verdsetter({"1": {2025: R(ebit=10e6, ek=20e6)}})
    assert merverdi(0.5, vs.verdi("1"), 2025) == pytest.approx(0.5 * (70e6 - 0.8 * 20e6))


BRREG = {
    "regnskapstype": "SELSKAP", "valuta": "NOK",
    "regnskapsperiode": {"fraDato": "2025-01-01", "tilDato": "2025-12-31"},
    "eiendeler": {"sumBankinnskuddOgKontanter": 4.0, "sumInvesteringer": 1.0, "sumEiendeler": 50.0},
    "egenkapitalGjeld": {"egenkapital": {"sumEgenkapital": 20.0},
                         "gjeldOversikt": {"sumGjeld": 30.0, "kortsiktigGjeld": {"sumKortsiktigGjeld": 12.0}}},
    "resultatregnskapResultat": {"aarsresultat": 3.0,
                                 "driftsresultat": {"driftsresultat": 5.0, "driftsinntekter": {"sumDriftsinntekter": 80.0}}},
}


def test_fra_brreg_og_utledet_langsiktig_gjeld():
    typ, r = fra_brreg(BRREG)
    assert typ == "SELSKAP" and r.aar == 2025 and r.driftsresultat == 5.0 and r.egenkapital == 20.0
    assert r.langsiktig_gjeld == 18.0 and r.netto_gjeld == 13.0


def test_fra_brreg_avviser_avvikende_aar_og_valuta():
    assert fra_brreg({**BRREG, "valuta": "USD"}) is None
    assert fra_brreg({**BRREG, "regnskapsperiode": {"fraDato": "2024-07-01", "tilDato": "2025-06-30"}}) is None


def test_balanse_lagring(tmp_path):
    import balanse
    db = tmp_path / "b.sqlite"
    c = balanse.aapne(db)
    _, r = fra_brreg(BRREG)
    c.execute(f"INSERT INTO regnskap VALUES (?,?,?,{','.join('?' * len(balanse.FELT))})",
              ("123456789", 2025, "SELSKAP", *(getattr(r, k) for k in balanse.FELT)))
    c.execute("INSERT INTO hentet VALUES (?,?,?,?)", ("123456789", 0, 200, 2025))
    c.commit()
    assert balanse.trenger_henting(c, ["123456789", "987654321"], 2025, naa=1) == ["987654321"]
    c.close()
    les = balanse.les(["123456789"], db)
    assert les["123456789"][2025].netto_gjeld == 13.0


def test_eiertall_build_med_gjennomlys(tmp_path, monkeypatch):
    import eiertall
    monkeypatch.setattr(eiertall, "postnr_kommuner", lambda: {"5003": ["4601"], "0150": ["0301"]})
    taxes = [
        # navn, fødselsår, inntekt, formue, skatt, postnr, kommune, yrke
        ("Kari Holding", 1960, 2_000_000, 10_000_000, 900_000, None, "4601", None),
        ("Per Feil", 1970, 1_500_000, 5_000_000, 600_000, None, "4601", None),
        ("Ola Uten", 1980, 1_000_000, 2_000_000, 300_000, "5003", None, None),
    ]
    personer = [
        ("HOLDING KARI", 1960, "5003 BERGEN", "111111111", 100, 100),
        ("FEIL PER", 1970, "0150 OSLO", "222222222", 50, 100),
        ("UTEN OLA", 1980, "5003 BERGEN", "222222222", 10, 100),
        ("UTEN OLA", 1980, "5003 BERGEN", "999999999", 10, 100),
    ]
    selskaper = [("KARI HOLDING AS", "111111111", "5003 BERGEN", "333333333", 60, 100)]
    regnskap = {"111111111": {2025: R(ebit=-0.1e6, ek=1e6, lg=0, bank=0)},
                "222222222": {2025: R(ebit=1e6, ek=1e6)},
                "333333333": {2025: R(ebit=20e6, ek=15e6)}}
    # profit, equity, sales, ebit, p23, p24
    financial = {"111111111": [5e6, 1e6, 0, -0.1e6, 4e6, 4e6], "222222222": [1e6, 1e6, 10e6, 1e6, 1e6, 1e6],
                 "999999999": [None] * 6}
    c = sqlite3.connect(tmp_path / "e.sqlite")
    eiertall.build(c, taxes, iter(personer), lambda orgs: {o: financial[o] for o in orgs}, company_stream=iter(selskaper),
                   balance=lambda orgs: {o: regnskap[o] for o in orgs if o in regnskap})
    rows = {r[0]: r for r in c.execute("select name,value,gain,coverage,value3,profit from resultat")}
    kari = rows["Kari Holding"]
    assert kari[1] == round(0.6 * 140e6)
    assert kari[2] == round(0.6 * 140e6 - 0.8 * 1e6)
    assert kari[3] == "1/1 resultat · 1/1 verdi · 1/1 tre år"
    assert kari[4] == round(10 * (4e6 + 4e6 + 5e6) / 3)   # gammel metode beholdt
    # Oslo-postnummer mot Bergen-kommune i VG: stoppes som uklart treff.
    assert rows["Per Feil"][3] == "Uklart treff" and rows["Per Feil"][1] is None
    # Delvis dekning: verdi for posten med grunnlag, resultat krever alle poster.
    ola = rows["Ola Uten"]
    assert ola[1] == round(0.1 * 7e6) and ola[5] is None and ola[3] == "1/2 resultat · 1/2 verdi · 1/2 tre år"
    assert c.execute("select metode from selskap where org='111111111'").fetchone()[0] == "gjennomlys"
    assert c.execute("select selskap_metode from selskap where org='111111111'").fetchone()[0] == "gjennomlys"
    assert c.execute("select value_s from resultat where name='Kari Holding'").fetchone()[0] == kari[1]
    # Feilsøkingstabeller for hele treet.
    assert c.execute("select andel from eierskap where eier='111111111' and org='333333333'").fetchone()[0] == 0.6
    assert c.execute("select count(*) from verdi_alle where variant='selskap'").fetchone()[0] == 3


def test_yrkeaar_bruker_modellverdi():
    import yrkeaar
    posts = {"111111111": [(50, 100)], "222222222": [(10, 100)]}
    data = {("111111111", 2025): [5e6, 1e6, 0, 0], ("222222222", 2024): [1e6, 2e6, 0, 0]}
    out = yrkeaar.compute(posts, data, {"111111111": (84e6, 1e6)})
    assert out["value"] == round(0.5 * 84e6 + 0.1 * 2e6)          # modell + EK for 2024-posten
    assert out["gain"] == round(0.5 * (84e6 - 0.8e6) + 0.1 * 0.2 * 2e6)


def test_konsern_stopper_gjennomlys_og_trekker_minoritet():
    # Mor eier 60 % av D. Konsernet: EBIT 25 mill (inkl. 100 % av D), netto gjeld 10 mill.
    regnskap = {"M": {2025: R(ebit=0, ek=2e6)}, "D": {2025: R(ebit=20e6, ek=15e6)}}
    konsern = {"M": {2025: R(ebit=25e6, ek=30e6, lg=10e6)}}
    eide = {"M": [("D", 0.6)]}
    vanlig = Verdsetter(regnskap, eide=eide, konsern=konsern).verdi("M")
    k = Verdsetter(regnskap, eide=eide, konsern=konsern, bruk_konsern=True).verdi("M")
    assert vanlig.verdi == pytest.approx(0.6 * 140e6)                 # konsern brukes ikke
    assert k.metode == "konsern"
    assert k.verdi == pytest.approx(7 * 25e6 - 10e6 - 0.4 * 140e6)   # minoritet trukket fra


def test_konsern_legger_til_tilknyttet_og_faller_tilbake():
    regnskap = {"T": {2025: R(ebit=10e6, ek=5e6)}, "U": {2025: R(ebit=1e6, ek=1e6)}}
    konsern = {"M": {2025: R(ebit=5e6, ek=10e6)}}
    vs = Verdsetter(regnskap, eide={"M": [("T", 0.3)]}, konsern=konsern, bruk_konsern=True)
    assert vs.verdi("M").verdi == pytest.approx(35e6 + 0.3 * 70e6)
    assert vs.verdi("U").metode == "drift"                          # uten konsern: som før


def test_balanse_feil_stopper_ikke_og_proves_igjen(tmp_path, monkeypatch):
    import balanse
    db = tmp_path / "b.sqlite"
    _, r = fra_brreg(BRREG)
    with balanse.aapne(db) as c:
        c.execute(f"INSERT INTO regnskap VALUES (?,?,?,{','.join('?' * len(balanse.FELT))})",
                  ("123456789", 2025, "SELSKAP", *(getattr(r, k) for k in balanse.FELT)))
        c.execute("INSERT INTO hentet VALUES (?,?,?,?)", ("123456789", 0, 200, 2025))
    monkeypatch.setattr(balanse, "_hent", lambda sess, org: (503, []))
    monkeypatch.setitem(sys.modules, "requests", types.SimpleNamespace(Session=lambda: types.SimpleNamespace(headers={})))
    logg = []
    stat = balanse.hent(["123456789", "987654321"], 2025, db=db, logg=lambda *a, **k: logg.append(" ".join(map(str, a))))
    assert stat["feil"] == 2 and stat["koder"] == {503: 2}
    assert any("503: 2" in l for l in logg)
    # Lagrede tall er beholdt, og begge prøves igjen først etter et døgn.
    assert balanse.les(["123456789"], db)["123456789"][2025].egenkapital == 20.0
    import time as _t
    with balanse.aapne(db) as c:
        assert balanse.trenger_henting(c, ["123456789", "987654321"], 2025) == []
        assert len(balanse.trenger_henting(c, ["123456789", "987654321"], 2025, naa=_t.time() + 2 * 86400)) == 2


def test_investeringsselskap_far_ek_ikke_driftsverdi():
    # Investeringsselskap med store gevinster i driftsresultatet.
    vs = Verdsetter({"F": {2025: R(ebit=10e9, ek=45e9, lg=5e9)}}, naering={"F": "64.300"})
    assert vs.verdi("F").verdi == 45e9 and vs.verdi("F").metode == "EK"


def test_hovedverdi_bruker_konsern(tmp_path, monkeypatch):
    import eiertall
    monkeypatch.setattr(eiertall, "postnr_kommuner", lambda: {})
    taxes = [("Kari Holding", 1960, 1, 1, 1, "5003", None, None)]
    personer = [("HOLDING KARI", 1960, "5003 BERGEN", "111111111", 100, 100)]
    selskaper = [("KARI HOLDING AS", "111111111", "5003 BERGEN", "333333333", 100, 100)]
    regnskap = {"111111111": {2025: R(ebit=0, ek=1e6)}, "333333333": {2025: R(ebit=1e9, ek=1e6)}}
    konsern = {"111111111": {2025: R(ebit=1e6, ek=20e6)}}   # interne gevinster eliminert
    c = sqlite3.connect(tmp_path / "e.sqlite")
    eiertall.build(c, taxes, iter(personer), lambda orgs: {o: [0, 1e6, 0, 0, 0, 0] for o in orgs},
                   company_stream=iter(selskaper), balance=lambda orgs: regnskap, konsern=lambda orgs: konsern)
    v, vs_ = c.execute("select value,value_s from resultat").fetchone()
    assert v == 20e6 and vs_ == 7e9
    eiertall.forklar  # finnes


def test_enhetsfeil_skaleres_ned():
    from verdimodell import skaler_enhetsfeil
    reg = {"F": {2024: R(2024, ebit=-18e6, ek=600e6), 2025: R(2025, ebit=-21e9, ek=536e9, bank=99e9)},
           "N": {2024: R(2024, ek=20e9), 2025: R(2025, ek=25e9)},            # stor, men normal vekst
           "K": {2025: R(2025, ek=500e9)}}                                     # bare konsern å sammenligne med
    rettet = skaler_enhetsfeil(reg, {"K": {2025: R(2025, ek=800e6)}})
    assert rettet == {"F", "K"}
    assert reg["F"][2025].egenkapital == pytest.approx(536e6) and reg["F"][2025].driftsresultat == pytest.approx(-21e6)
    assert reg["F"][2025].aar == 2025 and reg["F"][2024].egenkapital == 600e6
    assert reg["N"][2025].egenkapital == 25e9
