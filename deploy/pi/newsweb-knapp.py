"""Use the existing Newsweb job environment for the local web service."""
import os,sys,time,subprocess,getpass,logging,re
from pathlib import Path
import httpx
logging.disable(logging.CRITICAL)
unit="prisanalyse-pi-test.service"
home=Path.home()
drop=home/".config/systemd/user"/(unit+".d")/"94-newsweb-refresh.conf"
env=home/".config/prisanalyse-jobs/newsweb-monitor-klokke.env"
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
def check(code):
    with httpx.Client(base_url="http://127.0.0.1:8800",trust_env=False,timeout=60) as c:
        if c.get("/newsweb/").status_code not in (302,303,401,403): raise RuntimeError("Tilgangskontroll")
        if c.post("/login",data={"code":code}).status_code not in (302,303): raise RuntimeError("Innlogging")
        r=c.get("/newsweb/")
        if r.status_code!=200 or "Privat estimatlagring er midlertidig utilgjengelig" in r.text or "Profilene er midlertidig utilgjengelige" in r.text: raise RuntimeError("Nyhetsmonitor")
def main():
    if not sys.stdin.isatty() or os.getuid()==0: sys.exit("Bruk ssh -t som robert")
    if drop.exists(): sys.exit("Oppsett finnes allerede")
    if env.is_symlink() or env.stat().st_mode&0o077 or env.stat().st_uid!=os.getuid(): sys.exit("Kontroller filrettigheter")
    lines=[x.strip() for x in env.read_text().splitlines() if x.strip() and not x.strip().startswith("#")]
    if len(lines)!=1 or not re.fullmatch("NEWSWEB_GITHUB_TOKEN=[a-zA-Z0-9_]+",lines[0]): sys.exit("Uventet nøkkelfil")
    token=lines[0].split("=",1)[1]
    with httpx.Client(trust_env=False,timeout=12) as c:
        r=c.get("https://api.github.com/repos/naessrobert-ui/prisanalyse/actions/workflows/newsweb-monitor.yml",headers={"Authorization":"Bearer "+token})
        if r.status_code!=200 or r.json().get("state")!="active": sys.exit("GitHub-kontroll feilet")
    code=getpass.getpass("Lokal adgangskode for Prisanalyse (skjult): ")
    check(code)
    os.umask(0o077)
    with drop.open("x") as f: f.write("[Service]\nEnvironmentFile="+str(env)+"\n")
    try:
        restart()
        pid=int(ctl("show",unit,"-p","MainPID","--value"))
        if lines[0].encode() not in Path(f"/proc/{pid}/environ").read_bytes().split(b"\0"): raise RuntimeError("Oppstart")
        check(code)
        print("GitHub-tilgang lastet, Newsweb OK. Ingen analyse startet.")
    except BaseException:
        drop.unlink()
        restart()
        print("Forrige oppsett gjenopprettet")
        raise
try: main()
except Exception as e: sys.exit("Kontrollfeil: "+type(e).__name__+(" "+str(e) if type(e)==RuntimeError else ""))
