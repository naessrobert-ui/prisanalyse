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


def test_film_og_serie_med_samme_id(filer, monkeypatch):
    import gzip
    import io

    kall = []
    filmer = [{"id": 7, "release_date": _siden(12)}, {"id": 9, "release_date": _siden(900)}]

    def tmdb(sti, **param):
        kall.append(sti)
        if sti.startswith("/watch/providers/"):
            assert param["watch_region"] == "NO"
            return {"results": [{"provider_name": "Netflix", "provider_id": 8 if sti.endswith("tv") else 3}]}
        if sti.startswith("/discover/"):
            film = sti.endswith("movie")
            assert param["with_watch_providers"] == (3 if film else 8)
            assert param["watch_region"] == "NO"
            if film:
                assert "include_null_first_air_dates" not in param
                assert param["sort_by"] == "primary_release_date.desc"
            treff = filmer if film else [{"id": 7}]
            return {"total_results": len(treff), "total_pages": 1, "results": treff}
        if sti == "/tv/7":
            return {"name": "Serien", "first_air_date": _siden(800),
                    "seasons": [{"season_number": 3, "air_date": _siden(6)}],
                    "external_ids": {"imdb_id": "tt1"}}
        if sti == "/movie/7":
            return {"title": "Filmen", "original_title": "The Movie", "release_date": _siden(12),
                    "imdb_id": "tt2", "genres": [{"id": 53, "name": "Thriller"}]}
        if sti == "/movie/10":
            return {"title": "Klassiker", "release_date": _siden(800)}
        raise AssertionError(sti)

    def imdb(url, timeout):
        kall.append("IMDb")
        return io.BytesIO(gzip.compress(b"tconst\taverageRating\tnumVotes\ntt1\t7.3\t500\ntt2\t8.2\t3500\n"))

    monkeypatch.setattr(tv, "tmdb", tmdb)
    monkeypatch.setattr(tv.urllib.request, "urlopen", imdb)
    tv.oppdater()
    assert kall.count("IMDb") == 1
    assert "/movie/9" not in kall
    serie, = tv.bygg_data(tv.aapne())
    film, = tv.bygg_data(tv.aapne("movie"), "movie")
    assert (serie["id"], serie["h"], serie["se"], serie["r"]) == (7, "sesong", 3, 7.3)
    assert (film["id"], film["n"], film["o"], film["r"], film["v"]) == (7, "Filmen", "The Movie", 8.2, 3500)
    assert film["g"] == ["Thriller"] and film["t"] == ["Netflix"]
    assert film["h"] == "ny" and film["d"] == _siden(12) and not film["sd"]

    filmer.append({"id": 10, "release_date": _siden(800)})
    tv.oppdater()
    assert kall.count("/movie/7") == 1
    ny = next(f for f in tv.bygg_data(tv.aapne("movie"), "movie") if f["id"] == 10)
    assert ny["h"] == "lagt_til" and ny["sd"] and ny["d"] == _siden(0)
    kall.clear()
    tv.oppdater(hent=False)
    side = tv.SIDE.read_text(encoding="utf-8")
    assert not kall and all(tittel in side for tittel in ("Serien", "Filmen", "Klassiker"))


def test_filmer_faar_egen_grunnlinje_ved_oppgradering(filer):
    serier = tv.aapne()
    tv.lagre_katalog(serier, "Netflix", {7}, True, _siden(15))
    filmer = tv.aapne("movie")
    assert tv.lagre_katalog(filmer, "Netflix", {7, 8}, True, _siden(0)) == 0
    assert filmer.execute("SELECT count(*) FROM tilbud WHERE lagt_til IS NULL").fetchone()[0] == 2
    assert serier.execute("SELECT sist_sett FROM tilbud").fetchone()[0] == _siden(15)
