"""Connect the local NewsWeb UI to existing private consensus data."""
import os,sys,time,subprocess,getpass,logging,re,html
from pathlib import Path
import httpx
logging.disable(logging.CRITICAL)
unit="prisanalyse-pi-test.service"
home=Path.home()
drop=home/".config/systemd/user"/(unit+".d")/"93-newsweb-consensus.conf"
def ctl(*args):
    return subprocess.check_output(["systemctl","--user",*args],text=True,timeout=100).strip()

def health():
    for _ in range(35):
        try:
            with httpx.Client(base_url="http://127.0.0.1:8800",trust_env=False,timeout=3) as c:
                if c.get("/regnskap-api/health").json().get("ok") and c.get("/",headers={"Host":"blirdetfint.no"}).status_code==200: return
        except Exception: pass
        time.sleep(1)
    raise RuntimeError("Helsesjekk")

def restart():
    ctl("daemon-reload")
    ctl("restart",unit)
    health()
def check(code,filename=None):
    with httpx.Client(base_url="http://127.0.0.1:8800",trust_env=False,timeout=65) as c:
        path="/newsweb/konsensus/"
        if c.get(path).status_code not in (302,303,401,403): raise RuntimeError("Sjekk tilgangskontroll")
        if c.post("/login",data={"code":code}).status_code not in (302,303): raise RuntimeError("Innlogging")
        if c.get("/skatt/api/status").json().get("status")!="klar": raise RuntimeError("Skatt")
        if filename:
            r=c.get(path)
            if r.status_code!=200 or filename not in html.unescape(r.text): raise RuntimeError("Import ikke synlig")
            r=c.get("/newsweb/")
            if r.status_code!=200 or "Privat estimatlagring er midlertidig utilgjengelig" in r.text: raise RuntimeError("Nyhetsmonitor")
            print("Profilvarsel:", "ja" if "Profilene er midlertidig utilgjengelige" in r.text else "nei")
def main():
    if not sys.stdin.isatty() or os.getuid()==0: sys.exit("Bruk ssh -t som robert")
    os.umask(0o077)
    if drop.exists(): sys.exit("Oppsett finnes allerede")
    bucket=input("NEWSWEB_CONSENSUS_BUCKET fra Render (kun navn): ").strip()
    if not re.fullmatch("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]",bucket): sys.exit("Ugyldig bøttenavn")
    os.environ["NEWSWEB_CONSENSUS_BUCKET"]=bucket
    sys.path.insert(0,str(Path.cwd()))
    import newsweb_consensus as nc
    items=nc.list_snapshots(limit=30)
    if not items: sys.exit("Ingen import i denne bøtten. Ingen endring.")
    top=nc.load_snapshot(items[0]["key"])
    filename=top.get("original_name")
    if not filename or not top.get("records"): sys.exit("Siste import mangler estimater. Ingen endring.")
    print("Siste import:",str(top.get("uploaded_at"))[:19],"Selskaper:",top.get("company_count"),"Estimater:",len(top["records"]))
    for item in items[1:]: nc.load_snapshot(item["key"])
    code=getpass.getpass("Lokal adgangskode for Prisanalyse (skjult): ")
    check(code)
    drop.parent.mkdir(parents=True,exist_ok=True)
    with drop.open("x") as f: f.write("[Service]\nEnvironment=NEWSWEB_CONSENSUS_BUCKET="+bucket+"\n")
    try:
        restart()
        check(code,filename)
        print("OK: siste import synlig etter innlogging. Ingen endring i S3.")
    except BaseException:
        drop.unlink()
        restart()
        print("Forrige oppsett gjenopprettet")
        raise
try: main()
except Exception as e:
    cause=e.__cause__ or e
    sys.exit("Kontrollfeil: "+type(cause).__name__+" "+str(getattr(cause,"response",{}).get("Error",{}).get("Code","") if isinstance(getattr(cause,"response",{}),dict) else "")+(" "+str(e) if type(e)==RuntimeError and not e.__cause__ else ""))
