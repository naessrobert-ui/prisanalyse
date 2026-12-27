"""Read-only check for the four December record candidates on the Pi."""
from pathlib import Path
import importlib.util
import os
import subprocess
import sys

ROOT=Path.cwd()
SRC=Path(__file__).resolve().parent
UNIT="prisanalyse-pi-test.service"
if not (ROOT/"scripts/klima_norge.py").is_file():
    raise SystemExit("Kjør fra /home/robert/projects/prisanalyse-pi-test")
pid=subprocess.check_output(["systemctl","--user","show",UNIT,"-p","MainPID","--value"],text=True).strip()
if not pid.isdigit() or int(pid)<=0:
    raise SystemExit("Værtjenesten kjører ikke")
# Only load the existing Frost credentials into this process; never print them.
env=dict(x.split("=",1) for x in Path("/proc",pid,"environ").read_bytes().decode().split("\0") if "=" in x)
for key in ("FROST_CLIENT_ID","FROST_CLIENT_SECRET"):
    if env.get(key):
        os.environ[key]=env[key]
if not os.environ.get("FROST_CLIENT_ID"):
    from dotenv import load_dotenv
    load_dotenv(ROOT/".env")
if not os.environ.get("FROST_CLIENT_ID"):
    raise SystemExit("Frost-tilgang mangler i værtjenesten")
sys.dont_write_bytecode=True
sys.path.insert(0,str(ROOT))
import scripts
def staged(name, file):
    spec=importlib.util.spec_from_file_location(name,SRC/file)
    m=importlib.util.module_from_spec(spec)
    sys.modules[name]=m
    spec.loader.exec_module(m)
    setattr(scripts,name.rsplit(".",1)[-1],m)
    return m
qc=staged("scripts.temperaturkontroll","temperaturkontroll.py")
kn=staged("scripts.klima_norge","klima_norge.py")
names=("Fv5957 Giskebrua","Fv7438 Sandhornøya","Fv82 Kjølhågen","Fv65 Bye","E39 Vågsbotn")
meta={s["id"]:s for s in kn._stasjoner() if s["sted"].casefold() in {n.casefold() for n in names}}
if len(meta)!=5:
    raise SystemExit(f"Fant bare {len(meta)} av fem stasjoner i stasjonsregisteret. Ingen endringer.")
raw=kn._frost_hent(list(meta),qc.DAY_ELEMENTS,"2026-12-01/2026-12-27")
if not raw:
    raise SystemExit("Ingen døgnmålinger fra Frost")
hourly=[]
def fetch(ids,elements,interval):
    got=kn._frost_hent(ids,elements,interval)
    if elements==qc.HOUR_ELEMENTS:
        hourly.extend(got)
    return got
clean=qc.filter_daily(raw,meta,fetch,kn._dag)
kept={id(x) for x in clean}
bad_remaining=[]
for sid,s in meta.items():
    warm=sid=="SN50815" or "vågsbotn" in s["sted"].casefold()
    direction=max if warm else min
    extremum=qc.DAY_ELEMENTS[1 if warm else 0]
    mins=[r for r in raw if r["id"]==sid and r["el"]==extremum]
    if not mins:
        print(s["sted"],": ingen målinger")
        bad_remaining.append(s["sted"])
        continue
    worst=direction(mins,key=lambda r:r["v"])
    day=kn._dag(worst["t"])
    day_vals={kn._dag(r["t"]):r["v"] for r in mins}
    from datetime import timedelta
    prev=day_vals.get(day-timedelta(days=1))
    nxt=day_vals.get(day+timedelta(days=1))
    mean=[r["v"] for r in raw if r["id"]==sid and r["el"]==qc.DAY_ELEMENTS[2] and kn._dag(r["t"])==day]
    good=[r["v"] for r in mins if id(r) in kept]
    matched=[r for r in hourly if r["id"]==sid]
    status="UTELATT" if id(worst) not in kept else "BEHOLDT (ikke påvist isolert sprang)"
    print(f"{s['sted']} ({sid}) {day}: {worst['v']} °C; døgnet før {prev}; døgnet etter {nxt}; døgnmiddel {mean[0] if mean else None}")
    new=direction(good) if good else None
    print(f"  {len(matched)} timeobservasjoner; {status}; nytt {'maksimum' if warm else 'minimum'} i desember: {new}")
    suspicious=lambda v: (v>=25 if warm else v<=-37)
    remaining=[r for r in mins if suspicious(r["v"]) and id(r) in kept]
    if remaining or not good:
        bad_remaining.append(s["sted"])
    if remaining:
        for r in remaining[:15]:
            end=qc._end(r); start=end-timedelta(days=1)
            pts=[(t,v) for t,v in qc._series(matched,r,qc.HOUR_ELEMENTS[0]) if start<=t<=end]
            vals=[v for t,v in pts]
            hours=len({t.replace(minute=0,second=0,microsecond=0) for t,v in pts})
            print(f"  Uavklart {kn._dag(r['t'])}: {r['v']} °C; {hours} timer med rådata; råekstrem {direction(vals) if vals else None}")
    for el in (qc.HOUR_ELEMENTS[2 if warm else 1],qc.HOUR_ELEMENTS[0]):
        series=qc._series(matched,worst,el)
        end=qc._end(worst); start=end-timedelta(days=1)
        hits=[(i,t,v) for i,(t,v) in enumerate(series) if start<=t<=end]
        if hits:
            i,t,v=direction(hits,key=lambda x:x[2])
            print("  "+el+": "+str([(x.isoformat(),q) for x,q in series[max(0,i-1):i+2]]))
print("Kun kontroll: ingen appfiler, cached payload eller tjenester endret.")
if bad_remaining:
    raise SystemExit("Gjenstående ubekreftede rekordkandidater: "+", ".join(bad_remaining))
