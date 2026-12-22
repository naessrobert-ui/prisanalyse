"""Install a verified local Handler copy for the Pi web service."""
import os,sys,time,subprocess,getpass,logging,re,sqlite3,tempfile,datetime
from pathlib import Path
import httpx,boto3
logging.disable(logging.CRITICAL)
unit="prisanalyse-pi-test.service"
home=Path.home()
drop=home/".config/systemd/user"/(unit+".d")/"92-handler.conf"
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

def verify(code,day=None):
    with httpx.Client(base_url="http://127.0.0.1:8800",trust_env=False,timeout=90) as c:
        if c.post("/login",data={"code":code}).status_code not in (302,303): raise RuntimeError("Innlogging")
        if c.get("/skatt/api/status").json().get("status")!="klar": raise RuntimeError("Skatt")
        if day:
            r=c.get("/handler-oslo-bors/")
            if r.status_code!=200 or "Database ikke tilgjengelig" in r.text or f"<code>{day}</code>" not in r.text: raise RuntimeError("Handler")
def restart():
    ctl("daemon-reload")
    ctl("restart",unit)
    health()
def main():
    if not sys.stdin.isatty() or os.getuid()==0: sys.exit("Bruk ssh -t som robert")
    os.umask(0o077)
    if drop.exists(): sys.exit("Handler er konfigurert fra før")
    uri=input("HANDLER_DB_S3_URI fra Render: ").strip()
    lists=input("HANDLER_LIST_S3_PREFIX fra Render: ").strip()
    if not lists.startswith("s3://") and re.fullmatch(r"[a-z0-9.-]+/[a-zA-Z0-9._/-]+",lists): lists="s3://"+lists
    for value in (uri,lists):
        if not re.fullmatch(r"s3://[a-z0-9.-]+/[a-zA-Z0-9._/-]+",value): sys.exit("Forventet s3://bucket/sti")
    code=getpass.getpass("Lokal adgangskode for Prisanalyse (skjult): ")
    verify(code)
    bucket,key=uri[5:].split("/",1)
    if key.endswith("/"): key+="topchanges.db"
    s3=boto3.client("s3",region_name=os.getenv("AWS_REGION","eu-north-1"))
    obj=s3.head_object(Bucket=bucket,Key=key)
    if not 0<obj["ContentLength"]<4*1024**3: sys.exit("Uventet størrelse")
    folder=Path(tempfile.mkdtemp(prefix="handler-",dir=home/".local/state"))
    db=folder/"topchanges.db"
    print("Sist lagret:",obj["LastModified"],"MB:",round(obj["ContentLength"]/1e6),flush=True)
    s3.download_file(bucket,key,str(db))
    if obj["ETag"]!=s3.head_object(Bucket=bucket,Key=key)["ETag"]: sys.exit("S3 endret under henting")
    conn=sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)
    try:
        if conn.execute("PRAGMA quick_check").fetchone()!=("ok",): sys.exit("SQLite-kontroll feilet")
        day=datetime.date.fromisoformat(conn.execute("SELECT MAX(date_today) FROM position_change").fetchone()[0]).isoformat()
    finally: conn.close()
    print("Siste dato i Handler:",day,flush=True)
    env=folder/"handler.env"
    env.write_text(f"HANDLER_LOCAL_DB_PATH={db}\nHANDLER_TOP20_DB_PATH={folder}/top20.db\nHANDLER_DB_S3_URI={uri}\nHANDLER_LIST_S3_PREFIX={lists}\n")
    drop.parent.mkdir(parents=True,exist_ok=True)
    with drop.open("x") as f: f.write("[Service]\nEnvironmentFile="+str(env)+"\n")
    try:
        restart()
        verify(code,day)
        print("Handler, skatt, regnskaps-API og værside OK")
    except BaseException:
        drop.unlink()
        restart()
        print("Forrige oppsett gjenopprettet")
        raise
try: main()
except Exception as exc: sys.exit("Kontrollfeil: "+type(exc).__name__+(" "+str(exc) if type(exc)==RuntimeError else ""))
