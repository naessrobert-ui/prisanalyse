import os,sys,time,subprocess,getpass,re,httpx
from pathlib import Path
os.umask(0o077)
unit="prisanalyse-pi-test.service"
home=Path.home()
drop=home/".config/systemd/user"/(unit+".d")/"95-meet.conf"
env=home/".local/state/prisanalyse-pi-test/meet.env"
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

def local(path):
    return httpx.get("http://127.0.0.1:8800"+path,trust_env=False,timeout=8)
if not sys.stdin.isatty() or env.exists() or drop.exists():
    sys.exit("Krever terminal og ubrukt møteoppsett. Ingen endring.")
keys=["NAM_MEET_KODE","CLOUDFLARE_TURN_KEY_ID","CLOUDFLARE_TURN_API_TOKEN"]
values=[getpass.getpass(k+" (skjult): ") for k in keys]
code,kid,token=values
if any(not v or v.strip()!=v or not v.isprintable() or "'" in v for v in values) or not re.fullmatch(r"[a-zA-Z0-9_-]+",kid):
    sys.exit("Ugyldig format. Ingen endring.")
try:
    response=httpx.post(f"https://rtc.live.cloudflare.com/v1/turn/keys/{kid}/credentials/generate-ice-servers",headers={"Authorization":"Bearer "+token},json={"ttl":600},timeout=15,trust_env=False)
    servers=response.raise_for_status().json()["iceServers"]
    if isinstance(servers,dict): servers=[servers]
    if not any(s.get("username") and s.get("credential") and re.search("turns?:",str(s.get("urls"))) for s in servers):
        raise ValueError()
except Exception:
    sys.exit("TURN-test feilet. Ingen endring.")
print("Cloudflare utstedte TURN-nøkler.")
health()
status=local("/meet/status").raise_for_status().json()
if status.get("rom")!=0 or status.get("deltakere")!=0 or any(status.get(k) is not False for k in ("turn","krever_kode")):
    sys.exit("Aktivt møte eller endret oppsett. Ingen endring.")
created=[]
try:
    for path,data in [(env,"".join(f"{k}='{v}'\n" for k,v in zip(keys,values))),(drop,f"[Service]\nEnvironmentFile={env}\n")]:
        path.parent.mkdir(parents=True,exist_ok=True)
        with path.open("x") as f:
            created.append(path)
            f.write(data)
    ctl("daemon-reload")
    ctl("restart",unit)
    health()
    status=local("/meet/status").raise_for_status().json()
    if not (status.get("krever_kode") and status.get("turn") and local("/meet/ice").status_code==401):
        raise RuntimeError()
except BaseException:
    for path in reversed(created): path.unlink(missing_ok=True)
    if drop in created:
        ctl("daemon-reload")
        ctl("restart",unit)
        health()
    sys.exit("Test feilet. Nye filer fjernet.")
print("OK: kodekrav og TURN aktive, anonym ICE avvist. Regnskap og vær OK.")
