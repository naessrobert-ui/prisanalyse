from datetime import datetime, timedelta, timezone
import functools
import math

import pytest
from flask import Flask

import snow_increase as snow
from scripts import ver_routes as ver

NOW = datetime(2026, 12, 31, 8, 0, tzinfo=timezone.utc)
SID = "SN50310"

def obs(cm, age=3, sid=SID, **extra):
    return {"sourceId": sid+":0",
            "referenceTime": (NOW-timedelta(hours=age)).isoformat(),
            "observations": [{"elementId": snow.ELEMENT_SNOW, "unit":"cm",
                              "value":cm, **extra}]}

@pytest.fixture(autouse=True)
def clear_cache():
    snow._SNØ_CACHE.clear()
    yield
    snow._SNØ_CACHE.clear()

def frost(monkeypatch, latest, history):
    calls = []
    def fake(session, path, params, **kwargs):
        calls.append(params)
        result = latest if params["referencetime"]=="latest" else history
        if isinstance(result, Exception):
            raise result
        return {"data": result}
    monkeypatch.setattr(snow, "frost_get_json", fake)
    return calls

def read(sid=SID, now=NOW):
    return snow.hent_snømåling_frost(sid, session=None, auth=snow.FrostAuth("test"), nå=now)

def test_latest_missing_uses_most_recent_valid_history(monkeypatch):
    calls=frost(monkeypatch, [obs(None,0)], [obs(32,5),obs(33,3),obs(-1,1),obs(None,0),obs(99,1,"SN999")])
    m=read()
    assert m["cm"]==33 and m["alder_timer"]==3 and m["oppslag"]=="historikk"
    assert m["målt_tid"]==(NOW-timedelta(hours=3)).isoformat()
    assert len(calls)==2 and "/" in calls[1]["referencetime"]

def test_real_zero_is_not_missing(monkeypatch):
    calls=frost(monkeypatch,[obs(0,1)],[obs(33,3)])
    assert read()["cm"]==0
    assert len(calls)==1

@pytest.mark.parametrize("invalid", [None,-1,float("nan"),float("inf"),True,"bad"])
def test_missing_and_invalid_values_never_become_zero(monkeypatch,invalid):
    frost(monkeypatch,[obs(invalid,1)],[obs(15,49),obs(92,-1),obs(40,1,"SN999")])
    assert read() is None

def test_temporary_failure_cache_never_refreshes_measurement_age(monkeypatch):
    frost(monkeypatch, [obs(33,3)], [])
    assert read()["cm"]==33
    frost(monkeypatch, RuntimeError("down"), RuntimeError("down"))
    m=read(now=NOW+timedelta(hours=1))
    assert m["cm"]==33 and m["alder_timer"]==4 and m["oppslag"]=="cache"
    assert read(now=NOW+timedelta(hours=46)) is None

def test_latest_older_than_cached_does_not_regress(monkeypatch):
    frost(monkeypatch,[obs(33,3)],[])
    assert read()["cm"]==33
    frost(monkeypatch,[obs(20,4)],[])
    assert read()["cm"]==33

@pytest.fixture
def app(monkeypatch):
    monkeypatch.setattr(ver, "_env_auth", lambda:snow.FrostAuth("test"))
    monkeypatch.setattr(ver, "hent_snømåling_frost", functools.partial(snow.hent_snømåling_frost,nå=NOW))
    monkeypatch.setattr(ver,"hent_intervaller",lambda place: [
        {"start":NOW+timedelta(hours=h),"slutt":NOW+timedelta(hours=h+1),"timer":1,
         "temp":-1,"nedbør_mm":1,"vind_ms":1} for h in range(24)])
    monkeypatch.setattr(ver.sno_hoyde,"senorge_snødybde",lambda *a,**kw:None)
    ver._snodybde_kvam_cache.clear()
    a=Flask(__name__)
    a.register_blueprint(ver.ver)
    return a.test_client()

@pytest.mark.parametrize("latest,history,expected",[
    ([obs(None,0)],[obs(33,3)],33),
    ([obs(0,1)],[obs(33,3)],0),
    ([],[obs(33,49)],None),
])
def test_real_forecast_and_compact_api(app,monkeypatch,latest,history,expected):
    frost(monkeypatch,latest,history)
    r=app.get("/ver/api/snovarsel?stasjon=Kvamskogen&lang=0")
    assert r.status_code==200, r.get_json()
    d=r.get_json()
    s=d["sammendrag"]
    assert s["start_snødybde_cm"]==expected
    assert s["total_ny_snø_cm"]>0
    if expected is None:
        assert d["modell"]["startdybde"]["kilde"]=="mangler"
        for k in ("slutt_snødybde_cm","endring_cm","snø_neste_time_cm","endring_neste_døgn_cm","total_smelting_mm"):
            assert s[k] is None,k
        for row in d["intervaller"]:
            assert row["snødybde_cm"] is None and row["netto_mm"] is None
        for row in d["daglig"]:
            assert row["snødybde_slutt_cm"] is None and row["total_smelting_mm"] is None
    else:
        assert s["slutt_snødybde_cm"]>expected
        assert "Sist målt" in d["modell"]["startdybde"]["tekst"]
    r=app.get("/ver/api/snodybde/kvamskogen")
    assert r.status_code==200
    compact=r.get_json()
    assert compact["malt_cm"]==compact["start_cm"]==expected
    assert (compact["malt_tid"] is not None)==(expected is not None)
    assert all((row["snodybde_cm"] is None)==(expected is None) for row in compact["dager"])

def test_manual_zero_and_model_source(app,monkeypatch):
    frost(monkeypatch,[],[])
    d=app.get("/ver/api/snovarsel?stasjon=Kvamskogen&lang=0&startdybde=0").get_json()
    assert d["sammendrag"]["start_snødybde_cm"]==0
    assert d["modell"]["startdybde"]["kilde"]=="egen verdi"
    monkeypatch.setattr(ver.sno_hoyde,"senorge_snødybde",lambda *args,**kw:{"sd_cm":85})
    d=app.get("/ver/api/snovarsel?stasjon=Kvamskogen&lang=0&hoyde=800").get_json()
    assert d["sammendrag"]["start_snødybde_cm"]==85
    assert d["modell"]["startdybde"]["kilde"]=="seNorge"
    assert d["modell"]["startdybde"]["stasjon_cm"] is None

def test_status_payload_and_no_invented_ski_assessment(app,monkeypatch):
    from scripts import sno_routes, kvamskogen_routes
    frost(monkeypatch,[],[])
    d=app.get("/ver/api/snovarsel?stasjon=Kvamskogen&lang=0").get_json()
    s=d["sammendrag"]
    p=sno_routes._build_payload({},d,None,s)
    assert p["sno"]["dybde_cm"] is None and "Mangler" in p["sno"]["dybde_tekst"]
    assert sno_routes._ai_tolkning(d,None)["snow_quality"]=="Ukjent"
    assert kvamskogen_routes._fallback_tolkning(d,{})["snow_quality"]=="Ukjent"
