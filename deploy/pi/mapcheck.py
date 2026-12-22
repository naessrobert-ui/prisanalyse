"""Add weather settings only to the local Pi service. Never print key values."""
import getpass, os, re, subprocess, sys, tempfile, time
from pathlib import Path
import httpx

unit="prisanalyse-pi-test.service"
home=Path.home()
env=home/".config/prisanalyse-jobs/weather-web.env"
drop=home/".config/systemd/user"/(unit+".d")/"95-weather.conf"
keys=("FROST_CLIENT_ID","GOOGLE_WEATHER_API_KEY")

def put(path,data):
    path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
        f.write(data)
    os.replace(f.name,path)

def restart():
    for args in [["daemon-reload"],["restart",unit]]:
        subprocess.run(["systemctl","--user",*args],check=True)
    with httpx.Client(trust_env=False,timeout=4) as c:
        for i in range(60):
            try:
                if c.get("http://127.0.0.1:8800/login").status_code==200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(1)
    raise RuntimeError("Oppstart ikke bekreftet")

def verify():
    with httpx.Client(base_url="http://127.0.0.1:8802",headers={"Host":"test.blirdetfint.no"},timeout=65,trust_env=False) as c:
        for name,path in [("Vestland","/ver/nedbor-data?county=Vestland&mode=last24h"),("Bergen","/ver/api/varsel/bergen"),("Kvamskogen","/ver/api/varsel/kvamskogen")]:
            t=time.monotonic()
            try:
                r=c.get(path)
                print(name,"HTTP",r.status_code,round(time.monotonic()-t,1),"sek",flush=True)
                if r.status_code==200:
                    d=r.json()
                    print("Stasjoner:",len(d)) if isinstance(d,list) else print("Google:",d.get("google_available"))
            except (httpx.HTTPError,ValueError) as exc:
                print(name,type(exc).__name__)

def main():
    if not sys.stdin.isatty() or os.getuid()==0: sys.exit("Kjør via ssh -t som robert.")
    os.umask(0o077)
    if sys.argv[1:]==["check"]:
        verify()
        return
    config=("[Service]\nEnvironmentFile="+str(env)+"\n").encode()
    before={p:p.read_bytes() if p.exists() else None for p in (env,drop)}
    if before[drop] not in (None,config) or (before[env] is not None and before[drop] is None):
        sys.exit("Ukjent konfigurasjon. Ingen endring.")
    vals={}
    for key in keys:
        value=getpass.getpass(key+" (skjult): ").strip()
        if not re.fullmatch(r"[A-Za-z0-9._~-]{8,256}",value):
            sys.exit("Kontroller formatet for "+key+". Ingen endring.")
        vals[key]=value
    try:
        put(env,"".join(k+"="+v+"\n" for k,v in vals.items()).encode())
        put(drop,config)
        restart()
    except BaseException:
        for p,old in before.items():
            if old is None: p.unlink(missing_ok=True)
            else: put(p,old)
        print("Gjenoppretter tidligere innstillinger.")
        restart()
        raise
    print("Testserver startet. Kontrollerer datakilder.")
    verify()


def upgrade():
    folder=home/".local/state/vaer-pilot"
    p=folder/"pilot.py"
    s=p.read_text()
    old="limit from_month to_month"
    new=old+" temp month year year1 year2 change since"
    if new in s: return
    if old not in s or "Vaerpilot 2" not in s: sys.exit("Ukjent pilotversjon")
    edited=s.replace(old,new,1)
    compile(edited,"pilot.py","exec")
    backup=folder/"pilot-v2.before-filters"
    if backup.exists(): sys.exit("Kontroller tidligere sikkerhetskopi")
    put(backup,s.encode())
    def boot():
        subprocess.run(["systemctl","--user","restart","vaer-pilot.service"],check=True)
        for _ in range(25):
            try:
                r=httpx.get("http://127.0.0.1:8802/pi-test.txt",headers={"Host":"test.blirdetfint.no"},trust_env=False)
                if r.text=="Vaerpilot 2":return
            except httpx.HTTPError: pass
            time.sleep(1)
        raise RuntimeError("Pilot ikke klar")
    try:
        put(p,edited.encode())
        boot()
    except BaseException:
        put(p,s.encode())
        boot()
        raise
    print("Kartfiltre oppdatert")

def maps():
    with httpx.Client(base_url="http://127.0.0.1:8802",headers={"Host":"test.blirdetfint.no"},timeout=55,trust_env=False) as c:
        for path in ["snomengde-kart?mode=latest&region=south","vind-kart?mode=observed&period=hour&metric=gust","solskinn-kart?mode=last24h","min-temp-kart?temp=mean&period=last"]:
            try:
                r=c.get("/ver/"+path)
                m="marker" if path.startswith(("sno","min-temp")) else "circleMarker"
                print(path.split("?")[0],r.status_code,"kartmarkører",len(re.findall(r"L\."+m+r"\s*\(",r.text)),flush=True)
            except httpx.HTTPError as exc: print(path,type(exc).__name__)
if __name__=="__main__":
    if sys.argv[1:]==["maps"]:
        maps()
        sys.exit(0)
    if not sys.stdin.isatty() or os.getuid()==0: sys.exit("Bruk ssh -t som robert")
    os.umask(0o077)
    upgrade()
    if env.exists() and drop.exists() and "--replace" not in sys.argv:
        print("Bruker tidligere lagrede værinnstillinger")
        verify()
    else:
        main()
    maps()
