"""Apply a read-only DB alias to the local Pi web service, with rollback."""
import os,sys,time,subprocess,getpass,logging
from pathlib import Path
from urllib.parse import urlsplit,parse_qsl,urlencode,urlunsplit,quote
import httpx
from psycopg.conninfo import conninfo_to_dict
logging.disable(logging.CRITICAL)
unit="prisanalyse-pi-test.service"
home=Path.home()
drop=home/".config/systemd/user"/(unit+".d")/"91-regnskap-les.conf"
env=home/".local/state/prisanalyse-pi-test/regnskap-les.env"
def ctl(*args):
    return subprocess.check_output(["systemctl","--user",*args],text=True,timeout=100).strip()
def dburl():
    pid=int(ctl("show",unit,"-p","MainPID","--value"))
    entries=Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
    keep={k:v for k,sep,v in (e.partition(b"=") for e in entries) if k in (b"DATABASE_URL",b"REGNSKAP_DATABASE_URL",b"DATABASE_URL_REGNSKAP",b"SKATT_DATABASE_URL")}
    if len(keep)!=1 or not keep.get(b"DATABASE_URL"): sys.exit("Uventet databaseoppsett. Avbrutt.")
    url=keep[b"DATABASE_URL"].decode()
    cfg=conninfo_to_dict(url)
    if not cfg.get("host","").endswith(".rds.amazonaws.com"): sys.exit("Uventet databasevert")
    parts=urlsplit(url)
    if parts.scheme not in ("postgres","postgresql"): sys.exit("Uventet URL-format")
    params=dict(parse_qsl(parts.query,keep_blank_values=True))
    params["options"]=(params.get("options","")+" -c default_transaction_read_only=on -c statement_timeout=30000").strip()
    value=urlunsplit(parts._replace(query=urlencode(params,quote_via=quote)))
    if any(c in value for c in "\n\r"): sys.exit("Uventet format")
    return value
def health():
    for _ in range(35):
        try:
            with httpx.Client(base_url="http://127.0.0.1:8800",trust_env=False,timeout=3) as c:
                if c.get("/regnskap-api/health").json().get("ok") and c.get("/",headers={"Host":"blirdetfint.no"}).status_code==200: return
        except Exception: pass
        time.sleep(1)
    raise RuntimeError("Helsesjekk")
def login(code):
    with httpx.Client(base_url="http://127.0.0.1:8800",trust_env=False,timeout=12,follow_redirects=False) as c:
        if c.get("/skatt/api/status").status_code not in (302,303,401): raise RuntimeError("Tilgangskontroll")
        if c.post("/login",data={"code":code}).status_code not in (302,303): raise RuntimeError("Innlogging")
        return c.get("/skatt/api/status").json().get("status")
def restart():
    ctl("daemon-reload")
    ctl("restart",unit)
    health()
def main():
    if not sys.stdin.isatty() or os.getuid()==0: sys.exit("Bruk ssh -t som robert")
    os.umask(0o077)
    if env.exists() or drop.exists(): sys.exit("Oppsett finnes allerede. Ingen endring.")
    url=dburl()
    health()
    code=getpass.getpass("Adgangskode for lokal Prisanalyse (skjult): ")
    before=login(code)
    print("Skatt før:",before,flush=True)
    drop.parent.mkdir(exist_ok=True,parents=True)
    env.parent.mkdir(exist_ok=True,parents=True)
    with env.open("x") as f:
        f.write('REGNSKAP_DATABASE_URL="'+url.replace("\\","\\\\").replace('"','\\"')+'"\n')
    created=False
    try:
        with drop.open("x") as f:
            created=True
            f.write("[Service]\nEnvironmentFile="+str(env)+"\n")
        restart()
        if login(code)!="klar": raise RuntimeError("Skatt")
        print("Skatt klar etter innlogging. Regnskaps-API og værside OK.")
    except BaseException:
        if created: drop.unlink(missing_ok=True)
        env.unlink(missing_ok=True)
        if created:
            restart()
            print("Forrige oppsett gjenopprettet.")
        raise
try: main()
except Exception as e:
    sys.exit("Kontrollfeil: "+type(e).__name__+(" "+str(e) if type(e)==RuntimeError else ""))
