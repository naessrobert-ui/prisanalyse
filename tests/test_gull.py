# -*- coding: utf-8 -*-
"""Smeltekalkulatoren for gull skal ligge åpent på blirdetfint.no/gull."""
from flask import Flask
from werkzeug.test import Client

from scripts.ver_routes import ver
from vaer_domene import VaerDomeneMiddleware

NAV = {"Sec-Fetch-Dest": "document", "Accept": "text/html"}


def _client():
    app = Flask(__name__)
    app.register_blueprint(ver, url_prefix="/ver")
    app.wsgi_app = VaerDomeneMiddleware(app.wsgi_app)
    return Client(app)


def test_gull_pa_vaerdomenet():
    r = _client().get("/gull", headers={"Host": "blirdetfint.no", **NAV})
    assert r.status_code == 200
    assert "Smelteverdi for gullsmykker" in r.get_data(as_text=True)
    assert r.headers["X-Robots-Tag"] == "noindex"
    assert r.mimetype == "text/html"


# -- /ver/api/gull-kurser ----------------------------------------------------
import pytest  # noqa: E402

from scripts import gull_kurser as gk  # noqa: E402

NB = {
    "data": {
        "dataSets": [{"series": {"0:0:0:0": {"observations": {"0": ["9.7512"]}}}}],
        "structure": {"dimensions": {"observation": [{"id": "TIME_PERIOD", "values": [{"id": "2026-12-10"}]}]}},
    }
}


@pytest.fixture(autouse=True)
def _tom_cache(monkeypatch):
    monkeypatch.delenv("OXR_APP_ID", raising=False)
    gk.tom_cache()
    yield
    gk.tom_cache()


def _kilder(monkeypatch, svar):
    kall = []

    def fake(url):
        kall.append(url)
        v = svar.get(url)
        if isinstance(v, Exception) or v is None:
            raise v or RuntimeError("nede")
        return v

    monkeypatch.setattr(gk, "hent_json", fake)
    return kall


def test_api_bruker_gold_api_og_norges_bank(monkeypatch):
    _kilder(monkeypatch, {gk.GOLD_API_URL: {"price": 3801.5, "updatedAt": "x"}, gk.NORGES_BANK_URL: NB})
    r = _client().get("/ver/api/gull-kurser", headers={"Host": "blirdetfint.no"})
    assert r.status_code == 200
    j = r.get_json()
    assert j["gull"]["usd_per_oz"] == 3801.5 and j["gull"]["kilde"] == "gold-api.com"
    assert j["valuta"] == {"usdnok": 9.7512, "kilde": "Norges Bank", "dato": "2026-12-10"}


def test_api_faller_tilbake_til_reservekilder(monkeypatch):
    _kilder(monkeypatch, {
        gk.GOLDPRICE_URL: {"items": [{"xauPrice": 3790.0}], "date": "d"},
        gk.FRANKFURTER_URL: {"rates": {"NOK": 9.81}, "date": "2026-12-10"},
    })
    j = gk.hent_kurser()
    assert j["gull"]["kilde"] == "goldprice.org"
    assert j["valuta"]["kilde"] == "ECB via Frankfurter"


def test_urimelige_tall_avvises(monkeypatch):
    _kilder(monkeypatch, {gk.GOLD_API_URL: {"price": 0}, gk.FRANKFURTER_URL: {"rates": {"NOK": 980}}})
    assert gk.hent_kurser() == {"gull": None, "valuta": None}


def test_svar_mellomlagres(monkeypatch):
    kall = _kilder(monkeypatch, {gk.GOLD_API_URL: {"price": 3800}, gk.NORGES_BANK_URL: NB})
    gk.hent_kurser()
    gk.hent_kurser()
    assert kall.count(gk.GOLD_API_URL) == 1 and kall.count(gk.NORGES_BANK_URL) == 1


def test_siste_kjente_verdi_nar_alle_kilder_er_nede(monkeypatch):
    _kilder(monkeypatch, {gk.GOLD_API_URL: {"price": 3800}, gk.NORGES_BANK_URL: NB})
    gk.hent_kurser()
    _kilder(monkeypatch, {})
    monkeypatch.setattr(gk, "GULL_TTL", -1)
    monkeypatch.setattr(gk, "VALUTA_TTL", -1)
    j = gk.hent_kurser()
    assert j["gull"]["usd_per_oz"] == 3800 and j["gull"]["foreldet"] is True
    assert j["valuta"]["foreldet"] is True


def test_api_svarer_503_nar_ingenting_finnes(monkeypatch):
    _kilder(monkeypatch, {})
    r = _client().get("/ver/api/gull-kurser", headers={"Host": "blirdetfint.no"})
    assert r.status_code == 503


def test_open_exchange_rates_brukes_nar_nokkel_finnes(monkeypatch):
    monkeypatch.setenv("OXR_APP_ID", "hemmelig")
    oxr = gk.OXR_URL.format(app_id="hemmelig")
    _kilder(monkeypatch, {oxr: {"timestamp": 1796979600, "rates": {"NOK": 9.9412}}, gk.NORGES_BANK_URL: NB})
    v = gk.hent_kurser()["valuta"]
    assert v["usdnok"] == 9.9412 and v["kilde"] == "Open Exchange Rates"
    assert v["tid"].startswith("2026-12-11")


def test_uten_oxr_nokkel_brukes_norges_bank(monkeypatch):
    monkeypatch.delenv("OXR_APP_ID", raising=False)
    kall = _kilder(monkeypatch, {gk.NORGES_BANK_URL: NB})
    assert gk.hent_kurser()["valuta"]["kilde"] == "Norges Bank"
    assert not any("openexchangerates" in u for u in kall)


def test_oxr_nede_faller_tilbake_til_norges_bank(monkeypatch):
    monkeypatch.setenv("OXR_APP_ID", "hemmelig")
    _kilder(monkeypatch, {gk.NORGES_BANK_URL: NB})
    assert gk.hent_kurser()["valuta"]["kilde"] == "Norges Bank"
