"""Patch the actual local climate module, preserving other Pi-only changes."""
from pathlib import Path
import argparse,hashlib,subprocess,sys,re,os,tempfile,time,json,urllib.request
SRC=Path(__file__).resolve().parent
ROOT=Path.cwd()
TARGET=ROOT/"scripts/klima_norge.py"
MODULE=ROOT/"scripts/temperaturkontroll.py"
UNIT="prisanalyse-pi-test.service"
MANIFEST=SRC/"temperaturkontroll_plan.json"
PREVIOUS_MODULE_SHA="328530c2ccbfb4ca0a5cfadcf2bfb7f3bc72fad4e33bc6c055bd2566585d802e"


def digest(b): return hashlib.sha256(b).hexdigest()


def patch(src):
    linked = "from scripts import temperaturkontroll" in src
    def replace(a,b,n=1):
        nonlocal src
        if src.count(a)!=n:
            raise RuntimeError(f"Uventet kode rundt {a[:90]!r} ({src.count(a)} treff)")
        src=src.replace(a,b)
    if not linked:
        replace("import requests\n","import requests\nfrom scripts import temperaturkontroll\n")
    # Pi may have a separate version for measured records. Preserve all
    # other cache/version behavior and the existing Frost quality field.
    vers=re.search(r"^(MAALT_VERSJON) = (\d+)$",src,re.M) or re.search(r"^(VERSJON) = (\d+)$",src,re.M)
    if not vers:raise RuntimeError("Mangler cacheversjon")
    replace(vers[0],f"{vers[1]} = {int(vers[2])+1}")
    if linked:
        if (src.count("temperaturkontroll.filter_daily")!=2 or
            src.count("temperaturkontroll.filter_monthly")!=1 or
            '"offset": obs.get("timeOffset")' not in src):
            raise RuntimeError("Uventet tidligere temperaturkontroll; avbrutt.")
        compile(src,str(TARGET),"exec")
        return src
    if '"quality": obs.get("qualityCode")})' in src:
        replace('"quality": obs.get("qualityCode")})',
                '"quality": obs.get("qualityCode"),\n                                   "source": item.get("sourceId"),\n                                   "offset": obs.get("timeOffset")})')
    else:
        replace('"t": obs.get("referenceTime") or t, "v": v})',
                '"t": obs.get("referenceTime") or t, "v": v,\n                                   "source": item.get("sourceId"),\n                                   "offset": obs.get("timeOffset"),\n                                   "quality": obs.get("qualityCode")})')
    replace("data = _rydd(rader)","data = _rydd(temperaturkontroll.filter_daily(rader, meta, _frost_hent, _dag))",2)
    replace("for typ, serier in _rydd(rader).items():",
            "for typ, serier in _rydd(temperaturkontroll.filter_monthly(rader, meta, _frost_hent, _dag)).items():")
    compile(src,str(TARGET),"exec")
    return src


def plan():
    if not TARGET.is_file() or not (ROOT/"scripts").is_dir():
        raise RuntimeError("Kjør fra prisanalyse-pi-test.")
    original=TARGET.read_bytes()
    candidate=patch(original.decode("utf-8")).encode("utf-8")
    module=(SRC/"temperaturkontroll.py").read_bytes()
    compile(module,str(MODULE),"exec")
    oldmod=MODULE.read_bytes() if MODULE.exists() else None
    if oldmod is not None and digest(oldmod) not in (PREVIOUS_MODULE_SHA,digest(module)):
        raise RuntimeError("En annen temperaturkontroll.py finnes allerede.")
    (SRC/"klima_norge.py").write_bytes(candidate)
    MANIFEST.write_text(json.dumps({"original":digest(original),"candidate":digest(candidate),"module":digest(module),
                                    "oldmodule":digest(oldmod) if oldmod is not None else None,
                                    "check_passed":False}))
    print("Kompatibilitet OK: den faktiske Pi-koden er klargjort i midlertidig mappe. Ingen appfiler endret.",flush=True)
    return original,candidate,module


def put(path,data):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
        f.write(data)
    os.chmod(f.name,path.stat().st_mode&0o777 if path.exists() else 0o600)
    os.replace(f.name,path)


def check_http():
    for i in range(45):
        try:
            req=urllib.request.Request("http://127.0.0.1:8800/api/klima/norge",headers={"Host":"blirdetfint.no"})
            with urllib.request.urlopen(req,timeout=3) as resp:
                if resp.status==200 and isinstance(json.load(resp),dict):
                    return
        except Exception:
            time.sleep(1)
    raise RuntimeError("Klimaruten kom ikke opp igjen")


def apply():
    if not MANIFEST.is_file():
        raise RuntimeError("Kjør --check først.")
    m=json.loads(MANIFEST.read_text())
    original=TARGET.read_bytes()
    candidate=(SRC/"klima_norge.py").read_bytes()
    module=(SRC/"temperaturkontroll.py").read_bytes()
    if [digest(original),digest(candidate),digest(module)]!=[m["original"],m["candidate"],m["module"]]:
        raise RuntimeError("Filer endret etter kontroll. Kjør kontroll på nytt.")
    oldmod=MODULE.read_bytes() if MODULE.exists() else None
    if not m.get("check_passed"):
        raise RuntimeError("Frost-kontrollen må være bestått før installasjon.")
    if (digest(oldmod) if oldmod is not None else None)!=m.get("oldmodule"):
        raise RuntimeError("Den installerte temperaturkontrollen er endret siden testen.")
    compile(candidate,str(TARGET),"exec");compile(module,str(MODULE),"exec")
    subprocess.run(["systemctl","--user","is-active","--quiet",UNIT],check=True)
    state=Path.home()/".local/state";state.mkdir(exist_ok=True,parents=True)
    backup=Path(tempfile.mkdtemp(prefix="temperaturkontroll-",dir=state))
    (backup/TARGET.name).write_bytes(original)
    if oldmod is not None:(backup/MODULE.name).write_bytes(oldmod)
    print("Sikkerhetskopi:",backup,flush=True)
    try:
        put(MODULE,module);put(TARGET,candidate)
        subprocess.run(["systemctl","--user","restart",UNIT],check=True)
        check_http()
    except BaseException:
        put(TARGET,original)
        if oldmod is None:MODULE.unlink(missing_ok=True)
        else:put(MODULE,oldmod)
        subprocess.run(["systemctl","--user","restart",UNIT],check=False)
        raise
    print("Temperaturkontroll installert. Rekordene bygges på nytt ved neste bakgrunnsoppdatering.")


if __name__=="__main__":
    a=argparse.ArgumentParser()
    g=a.add_mutually_exclusive_group(required=True);g.add_argument("--check",action="store_true");g.add_argument("--apply",action="store_true")
    args=a.parse_args()
    if args.check:
        plan()
        # Exercise the exact patched Pi file, not a potentially older GitHub source.
        subprocess.run([sys.executable,str(SRC/"temperaturkontroll_check.py")],cwd=ROOT,check=True)
        m=json.loads(MANIFEST.read_text());m["check_passed"]=True;MANIFEST.write_text(json.dumps(m))
        print("Alle fem Frost-kontroller bestått. Klar for --apply.")
    else:
        apply()
