"""Avgrenset stedsstatistikk. Ingen kall før brukeren åpner fanen."""
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from math import asin, cos, isfinite, radians, sin, sqrt
from pathlib import Path
from threading import BoundedSemaphore
from zoneinfo import ZoneInfo
import json
import os
import time

ROOT = Path(__file__).resolve().parents[1]

_OSLO = ZoneInfo("Europe/Oslo")
_SLOT = BoundedSemaphore(2)
_FIXED = {"bergen": ("SN50540", "Bergen - Florida", 1.2),
          "kvamskogen": ("SN50310", "Kvamskogen - Jonshøgdi", 1.5)}
_ELEMENTS = {"sum(precipitation_amount P1D)": "rain",
             "mean(air_temperature P1D)": "temp"}

def number(v, key):
    try:
        v = float(v)
        lo, hi = (0, 400) if key == "rain" else (-60, 55)
        return v if isfinite(v) and lo <= v <= hi else None
    except (ValueError, TypeError):
        return None

def dates(start, end):
    # Match identical calendar days across years; leap day is excluded.
    return [start + timedelta(days=i) for i in range(max(0, (end-start).days+1))
            if (start+timedelta(days=i)).strftime("%m-%d") != "02-29"]

def aggregate(rows, days, key):
    values = [rows.get(d, {}).get(key) for d in days]
    valid = [v for v in values if v is not None]
    v = (sum(valid) if key == "rain" else sum(valid)/len(valid)) if valid else None
    return {"value": round(v, 2) if v is not None else None,
            "days": len(valid), "expected": len(days), "complete": bool(days) and len(valid)==len(days)}

def period(rows, start, end, normals=False, detail=True):
    days = dates(start, end)
    result = {"start": start.isoformat(), "end": end.isoformat(), "metrics": {}, "detail": []}
    for key in ("rain", "temp"):
        a = aggregate(rows, days, key)
        b = aggregate(rows, [d.replace(year=d.year-1) for d in days], key)
        baseline = None
        if normals and days:
            valid = [aggregate(rows, [d.replace(year=y) for d in days], key) for y in range(1991, 2021)]
            vals = [v["value"] for v in valid if v["complete"]]
            if len(vals) >= 20:
                baseline = {"value": round(sum(vals)/len(vals), 2), "years": len(vals), "period": "1991–2020"}
        result["metrics"][key] = {"current": a, "last": b, "normal": baseline}
    if detail:
        groups = {}
        for d in days:
            group = d.isoformat() if start.month == end.month else d.strftime("%Y-%m")
            groups.setdefault(group, []).append(d)
        for group, ds in groups.items():
            entry = {"label":group}
            for key in ("rain","temp"):
                entry[key] = {"current":aggregate(rows,ds,key),
                              "last":aggregate(rows,[d.replace(year=d.year-1) for d in ds],key)}
            result["detail"].append(entry)
    return result

def _distance(lat, lon, rlat, rlon):
    p, q = radians(lat), radians(rlat)
    a = sin((q-p)/2)**2 + cos(p)*cos(q)*sin(radians(rlon-lon)/2)**2
    return 6371*2*asin(min(1,sqrt(a)))

def station(info):
    if info["id"] in _FIXED:
        return _FIXED[info["id"]]
    if not info.get("norge"):
        return None
    from ver_station_db import load_station_db
    df = load_station_db()
    if df is None:
        return None
    candidates = []
    for r in df.to_dict("records"):
        sid = str(r.get("baseId","")).split(":")[0]
        if not (sid.startswith("SN") and sid[2:].isdigit() and r.get("has_temp")==True and r.get("has_precip")==True):
            continue
        try:
            km = _distance(info["lat"],info["lon"],float(r["lat"]),float(r["lon"]))
            if isfinite(km) and km <= 25:
                candidates.append((km,sid,str(r.get("name") or sid)))
        except (ValueError,TypeError,KeyError):
            continue
    if not candidates:
        return None
    km,sid,name = min(candidates)
    return sid,name,round(km,1)

def _historic():
    from scripts.historikk import hent
    df = hent("bergen").loc["1991":]
    return {r.Index.date(): {"rain":number(r.rr,"rain"),"temp":number(r.tmid,"temp")} for r in df.itertuples()}

def parse_frost(data):
    rows = {}
    rejected = set()
    for item in data:
        for obs in item.get("observations",[]):
            key = _ELEMENTS.get(obs.get("elementId"))
            if not key:
                continue
            try:
                if obs.get("qualityCode") is not None and int(obs["qualityCode"]) > 4:
                    continue
                t = datetime.fromisoformat(str(obs.get("referenceTime") or item["referenceTime"]).replace("Z","+00:00"))
                d = (t + timedelta(hours=6)).astimezone(_OSLO).date()
                v = number(obs.get("value"),key)
                if v is None or (d,key) in rejected:
                    continue
                row = rows.setdefault(d,{})
                if key in row and row[key] != v:
                    rejected.add((d,key))
                    row.pop(key)
                else:
                    row[key] = v
            except (ValueError,TypeError,KeyError):
                continue
    return rows

@lru_cache(maxsize=64)
def _station_days(sid, end, bucket):
    import requests
    if not os.getenv("FROST_CLIENT_ID"):
        raise RuntimeError("Mangler Frost-tilgang")
    if not _SLOT.acquire(blocking=False):
        raise RuntimeError("Opptatt")
    try:
        r = requests.get("https://frost.met.no/observations/v0.jsonld",
                         params={"sources": sid+":0", "elements": ",".join(_ELEMENTS),
                                 "referencetime":f"{end.year-1}-01-01/{(end+timedelta(days=1)).isoformat()}",
                                 "timeoffsets":"default","levels":"default","qualities":"0,1,2,3,4"},
                         auth=(os.environ["FROST_CLIENT_ID"],os.getenv("FROST_CLIENT_SECRET","")),
                         timeout=(3,10))
        r.raise_for_status()
        return parse_frost(r.json().get("data",[]))
    finally:
        _SLOT.release()

@lru_cache(maxsize=1)
def _month_normals(bucket):
    p = ROOT/"static/data/vaernormaler.json"
    return json.loads(p.read_text(encoding="utf-8"))

def _reference(sid, month):
    try:
        raw = _month_normals(int(time.time()//86400))
        row = next(r for r in raw["stasjoner"] if str(r.get("id")).split(":")[0]==sid)
        out = {}
        for key, field in (("rain","nedbor"),("temp","temp")):
            value = row.get(field,[])[month-1]
            normal_period = row.get(field+"_periode") or raw.get("periode")
            if value is not None and normal_period:
                out[key] = {"value":float(value), "period":normal_period}
        return out
    except (StopIteration, OSError, ValueError, TypeError, KeyError, IndexError):
        return {}

def payload(info, today=None):
    today = today or datetime.now(_OSLO).date()
    end = today-timedelta(days=1)
    base = {"name":info["name"],"as_of":end.isoformat(),
            "note":"Ferdige klimadøgn (nedbør følger stasjonens måledøgn). 29. februar utelates for likt antall kalenderdager."}
    try:
        selected = station(info)
        if selected is None:
            return dict(base,status="unavailable",reason="Ingen egnet norsk målestasjon innen 25 km.")
        sid,name,km = selected
        base["station"] = {"id":sid,"name":name,"km":km}
        # Bergen uses the actual stored series; all other places fetch a single station.
        historical = sid == "SN50540"
        rows = _historic() if historical else _station_days(sid,end,int(time.time()//3600))
        start_month = today.replace(day=1)
        start_year = today.replace(month=1,day=1)
        p_month = period(rows,start_month,end,historical)
        p_year = period(rows,start_year,end,historical)
        return dict(base,status="ok",month=p_month,year=p_year,
                    month_reference=_reference(sid,today.month), historical=historical)
    except Exception:
        return dict(base,status="unavailable",reason="Målehistorikken er midlertidig utilgjengelig. Prøv igjen senere.")
