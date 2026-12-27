"""Opt-in preview of rainfall comparison and place-based weather statistics."""
from pathlib import Path
import argparse,hashlib,json,os,subprocess,sys,tempfile,time,urllib.request
from flask import Flask
from jinja2 import FileSystemLoader,ChoiceLoader
SRC=Path(__file__).resolve().parent
ROOT=Path.cwd()
UNIT="prisanalyse-pi-test.service"
MANIFEST=SRC/"weather_stat_plan.json"
CONDITION="request.args.get('mode') == 'statistikk-test'"
FILES={"nedbor_sammenligning.html":"templates/ver/nedbor_sammenligning.html",
       "sted_statistikk.html":"templates/ver/sted_statistikk.html",
       "sted_statistikk.py":"scripts/sted_statistikk.py"}

def sha(b):return hashlib.sha256(b).hexdigest()

def substitute(src, a, b, n=1):
    if src.count(a)!=n:
        raise RuntimeError(f"Uventet lokal kode: {a[:100]!r} ({src.count(a)} treff)")
    return src.replace(a,b)


def patch_template(s):
    if "nedbor_sammenligning.html" in s or "sted_statistikk.html" in s:
        raise RuntimeError("Testvisning finnes allerede; avbrutt.")
    def add(a,b):
        nonlocal s
        s=substitute(s,a,b)
    add("</head>",'{% if '+CONDITION+' %}{% include "ver/nedbor_sammenligning.html" %}{% endif %}\n</head>')
    a=next((l for l in s.splitlines() if 'data-tab="reis"' in l),None)
    if not a:raise RuntimeError("Finner ikke Reis-fanen.")
    tab='    <button class="tab-btn" data-tab="stedstatistikk"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><path d="M4 20h16M6 17v-5m6 5V7m6 10V3"/></svg>Statistikk</button>'
    add(a,a+'\n{% if '+CONDITION+' %}\n'+tab+'\n{% endif %}')
    add("</main>",'{% if '+CONDITION+' %}{% include "ver/sted_statistikk.html" %}{% endif %}\n</main>')
    add("const Q = location.search;",'''const Q = location.search;
const STAT_TEST = new URLSearchParams(Q).get('mode') === 'statistikk-test';
const cleanParams = new URLSearchParams(Q);
if (STAT_TEST) cleanParams.delete('mode');
const STORE_Q = cleanParams.toString() ? '?' + cleanParams.toString() : '';
function keepStatTest(url){
  if (!STAT_TEST) return url;
  const u=new URL(url,location.origin);
  if (u.origin!==location.origin) return url;
  u.searchParams.set('mode','statistikk-test');
  return u.pathname+u.search+u.hash;
}''')
    add("        ${obs}","        ${obs}${STAT_TEST && typeof renderRainComparison === 'function' ? renderRainComparison(D, STED_INFO) : ''}")
    add("  if (tab === 'aktivitet') renderAktivitet();","  if (tab === 'aktivitet') renderAktivitet();\n  if (tab === 'stedstatistikk' && STAT_TEST && window.PlaceStatistics) window.PlaceStatistics.show(STED, Q);")
    add("href: '/ver/varsel/' + STED + Q","href: '/ver/varsel/' + STED + STORE_Q")
    add('${esc2(p.href || MineSteder.punktUrl(p.name, p.lat, p.lon))}','${esc2(keepStatTest(p.href || MineSteder.punktUrl(p.name, p.lat, p.lon)))}')
    add("const url = it => MineSteder.punktUrl(String(it.name || '').split(',')[0].trim() || 'Valgt sted', it.lat, it.lon);","const url = it => keepStatTest(MineSteder.punktUrl(String(it.name || '').split(',')[0].trim() || 'Valgt sted', it.lat, it.lon));")
    return s


def patch_api(s):
    if "sted_statistikk_payload" in s or '"reference_run": ref_run.isoformat()' in s:
        raise RuntimeError("Statistikk-koden finnes allerede; avbrutt.")
    s=substitute(s,'        "today": today,','        "today": today,\n        "reference_run": ref_run.isoformat() if ref_run is not None else None,')
    s=substitute(s,'''def varsel_api(sted: str):
    if _sted_fra_request(sted) is None:
        return jsonify(error="Ukjent sted."), 404''','''def varsel_api(sted: str):
    info = _sted_fra_request(sted)
    if info is None:
        return jsonify(error="Ukjent sted."), 404
    if request.args.get("mode") == "sted-statistikk":
        from scripts.sted_statistikk import payload as sted_statistikk_payload
        response = jsonify(sted_statistikk_payload(info))
        response.headers["Cache-Control"] = "no-store"
        return response''')
    compile(s,"scripts/vaer_varsel.py","exec")
    return patch_capture_api(s)


def patch_capture_api(source):
    if "def rain_preview_reference(" in source:raise RuntimeError("Oppdateringen er allerede installert.")
    helper='def rain_preview_reference(rows: list[dict[str, Any]], day_start: datetime) -> dict[datetime, dict[str, Any]]:\n    """A fixed, separately captured reference per provider; never use a rounded\n    collection hour as proof that the forecast predated the observed interval.\n\n    Choose the latest actual capture at/before local midnight, or the earliest\n    later capture if none exists. The latter is only eligible for later hours.\n    Duplicate archives of one capture are accepted only if values agree.\n    """\n    result: dict[datetime, dict[str, Any]] = {}\n    for provider in ("yr", "google"):\n        candidates = []\n        for row in rows:\n            if row.get("provider") != provider:\n                continue\n            capture = _parse_time(row.get("fetched_at"))\n            start = _parse_time(row.get("valid_start"))\n            if capture is not None and start is not None:\n                candidates.append((capture, start, _num(row.get("rain"))))\n        captures = sorted({c for c, start, _ in candidates if start >= day_start})\n        if not captures:\n            continue\n        before = [c for c in captures if c <= day_start]\n        chosen = before[-1] if before else captures[0]\n        values: dict[datetime, Optional[float]] = {}\n        for capture, start, rain in candidates:\n            if capture != chosen or start < day_start or capture > start:\n                continue\n            if start in values and values[start] != rain:\n                values[start] = None\n            else:\n                values[start] = rain\n        for start, rain in values.items():\n            result.setdefault(start, {})[provider] = {"rain": rain, "captured_at": chosen.isoformat()}\n    return result\n\n\n'
    replacements=[
        ("def reference_forecast(frame_rows:",helper+"def reference_forecast(frame_rows:"),
        ("    return run, result\n\n\ndef build_today","    for start, data in rain_preview_reference(rows, day_start).items():\n        result.setdefault(start, {})[\"rain_preview\"] = data\n    return run, result\n\n\ndef build_today"),
        ('                "g_temp": (ref.get("google") or {}).get("temp"), "g_rain": (ref.get("google") or {}).get("rain"),','                "g_temp": (ref.get("google") or {}).get("temp"), "g_rain": (ref.get("google") or {}).get("rain"),\n                "rain_preview": ref.get("rain_preview") or {},')
    ]
    for a,b in replacements:
        if source.count(a)!=1:raise RuntimeError(f"Uventet lokal kode: {a[:90]}")
        source=source.replace(a,b)
    compile(source,"scripts/vaer_varsel.py","exec")
    return source

def template_test(files):
    with tempfile.TemporaryDirectory() as d:
        root=Path(d); (root/"ver").mkdir()
        for p,data in files.items():
            if p.suffix==".html": (root/"ver"/p.name).write_bytes(data)
        app=Flask(__name__)
        app.jinja_env.loader=ChoiceLoader([FileSystemLoader(root),FileSystemLoader(ROOT/"templates")])
        vals=dict(sted="bergen",info={"id":"bergen","name":"Bergen","norge":True,"tz":"Europe/Oslo","lat":60.39,"lon":5.32},places=[],vaersider=[],har_radar=False,radar_omraade=None,forhaand=None)
        with app.test_request_context("/ver/varsel/bergen"):
            old=app.jinja_env.get_template("ver/varsel_ny.html").render(**vals)
        with app.test_request_context("/ver/varsel/bergen?mode=statistikk-test"):
            new=app.jinja_env.get_template("ver/varsel_ny.html").render(**vals)
        assert 'data-tab="stedstatistikk"' not in old
        assert 'data-tab="stedstatistikk"' in new and 'id="tab-stedstatistikk"' in new
        assert "renderRainComparison" in new and "PlaceStatistics" in new
        assert "function buildRainComparison" not in old and "captured_at" in new
    print("Maltest OK: kun testlenken får ny fane.")


def probe():
    # Read actual station history without initiating a background refresh.
    pid=subprocess.check_output(["systemctl","--user","show",UNIT,"-p","MainPID","--value"],text=True).strip()
    if not pid.isdigit() or int(pid)<=0:raise RuntimeError("Prisanalyse-tjenesten kjører ikke.")
    env={**os.environ,**dict(x.split("=",1) for x in Path("/proc",pid,"environ").read_bytes().decode().split("\0") if "=" in x)}
    env["PYTEST_CURRENT_TEST"]="weather-statistics-probe"
    env["PYTHONDONTWRITEBYTECODE"]="1"
    code=r"""
import sys,importlib.util
from pathlib import Path
from dotenv import load_dotenv
load_dotenv(".env")
root=Path.cwd()
sys.path.insert(0,str(root))
spec=importlib.util.spec_from_file_location("scripts.sted_statistikk",Path(sys.argv[1])/"sted_statistikk.py")
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);m.ROOT=root
for info in (dict(id="bergen",name="Bergen",lat=60.393,lon=5.3242,norge=True),dict(id="kvamskogen",name="Kvamskogen",lat=60.3783,lon=5.9796,norge=True)):
    d=m.payload(info)
    print(info["name"],"status",d["status"])
    if info["id"]=="bergen":
        assert d["status"]=="ok" and d["station"]["id"]=="SN50540" and d["historical"]
        assert d["month"]["metrics"]["rain"]["current"]["days"]>0
    if d["status"]=="ok":
        for p in ("month","year"):
            for metric in ("rain","temp"):
                x=d[p]["metrics"][metric];a=x["current"]
                assert 0<=a["days"]<=a["expected"]
                print(p,metric,"målt",a["value"],"døgn",a["days"],"/",a["expected"],"fjoråret",x["last"]["value"],"normal",x["normal"]["value"] if x["normal"] else None)
    else:print(d.get("reason"))
assert m.payload(dict(id="p0_0",name="Utenfor Norge",lat=0,lon=0,norge=False))["status"]=="unavailable"
print("Stedsstatistikk: kilde- og dekningskontroll OK.")
"""
    subprocess.run([sys.executable,"-c",code,str(SRC)],cwd=ROOT,env=env,check=True,timeout=100)


def capture_test(candidate):
    with tempfile.TemporaryDirectory() as d:
        root=Path(d);(root/"scripts").mkdir();(root/"tests").mkdir()
        (root/"scripts/vaer_varsel.py").write_bytes(candidate)
        test=root/"tests/test_rain_capture.py"
        test.write_bytes((SRC/"test_rain_capture.py").read_bytes())
        subprocess.run([sys.executable,str(test)],check=True)

def plan():
    MANIFEST.unlink(missing_ok=True) # no previous manifest survives a failed check
    if not (ROOT/"scripts/vaer_varsel.py").is_file() or not (ROOT/"templates/ver/varsel_ny.html").is_file():
        raise RuntimeError("Kjør fra /home/robert/projects/prisanalyse-pi-test.")
    paths=[ROOT/"scripts/vaer_varsel.py",ROOT/"templates/ver/varsel_ny.html"]
    api,template=paths[0].read_text(),paths[1].read_text()
    has_beta="nedbor_sammenligning.html" in template and "sted_statistikk.html" in template
    if has_beta:
        if "sted_statistikk_payload" not in api:
            raise RuntimeError("Testvisning er ufullstendig; ingen endringer.")
        for f in FILES.values():
            if not (ROOT/f).exists():raise RuntimeError("Testvisning er ufullstendig; ingen endringer.")
        rainpath=ROOT/FILES["nedbor_sammenligning.html"]
        old=rainpath.read_bytes()
        new=(SRC/"nedbor_sammenligning.html").read_bytes()
        if "def rain_preview_reference(" in api and old==new:
            print("Nedbørskontrollen er allerede installert. Ingen endringer.")
            return {}
        if hashlib.sha1(b"blob "+str(len(old)).encode()+b"\0"+old).hexdigest()!="5b3e6008dd51420951031c087d5e3d70f4b99a8e":
            raise RuntimeError("Installert nedbørsvisning avviker fra forrige testversjon.")
        files={paths[0]:patch_capture_api(api).encode(),rainpath:new}
        print("Oppgraderer bare nedbørsdelen av testvisningen.")
    else:
        files={paths[0]:patch_api(api).encode(),paths[1]:patch_template(template).encode()}
        for f,p in FILES.items():
            path=ROOT/p;data=(SRC/f).read_bytes()
            if path.exists() and path.read_bytes()!=data:
                raise RuntimeError("En annen "+str(path.relative_to(ROOT))+" finnes allerede.")
            files[path]=data
            if p.endswith(".py"):compile(data,p,"exec")
        print("Klargjør første installasjon av testvisningen.")
    template_test(files)
    capture_test(files[paths[0]])
    if not has_beta:probe()
    m={str(p.relative_to(ROOT)):{"original":sha(p.read_bytes()) if p.exists() else None,
                                  "candidate":sha(v),"stage":p.name} for p,v in files.items()}
    for p,v in files.items():(SRC/("planned_"+p.name)).write_bytes(v)
    MANIFEST.write_text(json.dumps(m))
    return files


def put(path,data):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:f.write(data)
    os.chmod(f.name,path.stat().st_mode&0o777 if path.exists() else 0o644)
    os.replace(f.name,path)


def get(path,timeout=12):
    req=urllib.request.Request("http://127.0.0.1:8800"+path,headers={"Host":"blirdetfint.no","Cache-Control":"no-cache"})
    with urllib.request.urlopen(req,timeout=timeout) as f:return f.read()


def verify():
    for i in range(40):
        try:
            a=get("/varsel/bergen")
            if a:break
        except Exception:time.sleep(1)
    else:raise RuntimeError("Varselsiden kom ikke opp igjen.")
    b=get("/varsel/bergen?mode=statistikk-test")
    assert b'data-tab="stedstatistikk"' not in a and b'data-tab="stedstatistikk"' in b
    result=json.loads(get("/api/varsel/bergen?mode=sted-statistikk",timeout=45))
    if not isinstance(result,dict) or result.get("status")!="ok" or result.get("station",{}).get("id")!="SN50540":
        raise RuntimeError("Statistikkruten ga ikke Bergen/Florida.")
    # Keep the homepage fast and confirm its usual payload is still present.
    regular=json.loads(get("/api/varsel/bergen",timeout=30))
    assert "today" in regular and "reference_run" in regular and "now" in regular
    assert all("rain_preview" in h for h in regular["today"] if h.get("past"))
    print("Begge ruter svarer. Vanlig side er uendret; testlenken viser Statistikk.")


def apply():
    if not MANIFEST.exists():raise RuntimeError("Kjør --check først.")
    items=json.loads(MANIFEST.read_text());old={};new={}
    for f,m in items.items():
        p=ROOT/f;old[p]=p.read_bytes() if p.exists() else None
        new[p]=(SRC/("planned_"+m["stage"])).read_bytes()
        if (sha(old[p]) if old[p] is not None else None)!=m["original"] or sha(new[p])!=m["candidate"]:
            raise RuntimeError("Filer er endret siden kontrollen.")
    subprocess.run(["systemctl","--user","is-active","--quiet",UNIT],check=True)
    state=Path.home()/".local/state";state.mkdir(parents=True,exist_ok=True)
    backup=Path(tempfile.mkdtemp(prefix="varsel-statistikk-",dir=state))
    for p,v in old.items():
        if v is not None:(backup/p.name).write_bytes(v)
    print("Sikkerhetskopi:",backup,flush=True)
    try:
        for p,v in new.items():put(p,v)
        subprocess.run(["systemctl","--user","restart",UNIT],check=True)
        verify()
    except BaseException:
        for p,v in old.items():
            if v is None:p.unlink(missing_ok=True)
            else:put(p,v)
        subprocess.run(["systemctl","--user","restart",UNIT],check=False)
        raise
    print("Testversjon: https://blirdetfint.no/varsel/bergen?mode=statistikk-test")

if __name__=="__main__":
    p=argparse.ArgumentParser();g=p.add_mutually_exclusive_group(required=True);g.add_argument("--check",action="store_true");g.add_argument("--apply",action="store_true")
    a=p.parse_args()
    if a.check:
        plan();print("Kompatibilitet OK. Ingen appfiler, tjenester eller måledata endret.")
    else:apply()
