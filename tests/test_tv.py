from datetime import date, timedelta

import pytest
from flask import Flask, session

import tv_routes
from scripts import tv_serier as tv

IDAG = date.today()


def _siden(n):
    return (IDAG - timedelta(days=n)).isoformat()


@pytest.fixture()
def filer(tmp_path, monkeypatch):
    monkeypatch.setattr(tv, "DB", tmp_path / "tv.db")
    monkeypatch.setattr(tv, "SIDE", tmp_path / "tv.html")
    return tmp_path


@pytest.fixture()
def klient(filer, monkeypatch):
    monkeypatch.setenv("SITE_ACCESS_CODE", "test")
    app = Flask(__name__)
    app.secret_key = "test"
    app.register_blueprint(tv_routes.tv_bp)

    @app.route("/inn")
    def inn():
        session["access_granted"] = True
        return ""

    return app.test_client()


def test_krever_innlogging_og_er_stengt_uten_kode(klient, monkeypatch):
    tv.lag_side([])
    assert klient.get("/tv").status_code == 403
    klient.get("/inn")
    svar = klient.get("/tv")
    assert svar.status_code == 200 and "Nye serier" in svar.get_data(as_text=True)
    assert "private" in svar.headers["Cache-Control"]
    assert klient.get("/tv/").status_code == 200
    monkeypatch.setenv("SITE_ACCESS_CODE", "")
    assert klient.get("/tv").status_code == 403


def test_uten_data_gir_forklaring(klient):
    klient.get("/inn")
    assert klient.get("/tv").status_code == 503


def test_hendelse():
    assert tv.hendelse(_siden(10), 1, _siden(10), _siden(2)) == ("ny", _siden(2), True)
    assert tv.hendelse(_siden(900), 1, _siden(900), _siden(2)) == ("lagt_til", _siden(2), True)
    assert tv.hendelse(_siden(900), 3, _siden(5), None) == ("sesong", _siden(5), False)
    assert tv.hendelse(None, None, None, None) is None


def test_katalog_nullpunkt_nye_og_fjernede(filer):
    db = tv.aapne()

    def lagre(ider, dag, komplett=True):
        return tv.lagre_katalog(db, "NRK", ider, komplett, (IDAG + timedelta(days=dag)).isoformat())

    def rad(i):
        return db.execute("SELECT * FROM tilbud WHERE id=?", (i,)).fetchone()

    assert lagre({1, 2}, 0) == 0 and rad(1)["lagt_til"] is None
    assert lagre({2, 3}, 1) == 1 and rad(3)["lagt_til"] == _siden(-1)
    lagre({2, 3}, 1)
    assert rad(1)["mangler"] == 1            # teller én gang per dag
    lagre({2}, 2, komplett=False)
    assert rad(3)["mangler"] == 0            # ufullstendig liste fjerner ingenting
    lagre({2, 3}, 2)
    lagre({2, 3}, 3)
    assert rad(1)["borte"] == _siden(-3)
    assert lagre({1, 2, 3}, 4) == 1 and rad(1)["borte"] is None


def test_siden_taaler_script_i_tittel(filer):
    tv.lag_side([{"n": "</script><b>"}])
    assert "</script><b>" not in tv.SIDE.read_text(encoding="utf-8")


def test_datofilter_sendes_uten_nulldatoer(monkeypatch):
    kall = []
    monkeypatch.setattr(tv, "tmdb", lambda sti, **p: kall.append(p))
    tv.discover(8, sort_by="name.asc")
    tv.discover(8, **{"air_date.gte": _siden(14)})
    assert kall[0]["include_null_first_air_dates"] == "true"
    assert "include_null_first_air_dates" not in kall[1] and kall[1]["air_date.gte"] == _siden(14)
