"""Local diagnostics only. Report selected key names, never their values."""
import json, subprocess, urllib.request, urllib.parse, os
from pathlib import Path
import httpx
def run(*args):
    return subprocess.check_output(args,text=True,stderr=subprocess.DEVNULL).strip()
def info():
    unit="prisanalyse-pi-test.service"
    pid=int(run("systemctl","--user","show",unit,"-p","MainPID","--value"))
    group=run("systemctl","--user","show",unit,"-p","ControlGroup","--value")
    pids={pid}
    if group.startswith("/") and group!="/":
        pids.update(map(int,(Path("/sys/fs/cgroup"+group)/"cgroup.procs").read_text().split()))
    keys=set()
    for p in pids:
        try:
            for item in Path(f"/proc/{p}/environ").read_bytes().split(b"\0"):
                k,_,v=item.partition(b"=")
                if v: keys.add(k.decode(errors="ignore"))
        except OSError: pass
    expected=set("AISTREAM_API_KEY AIS_COLLECTOR ANTHROPIC_API_KEY ATHENA_DATABASE ATHENA_TABLE AWS_ACCESS_KEY_ID AWS_REGION AWS_SECRET_ACCESS_KEY BW_CLIENT_ID BW_CLIENT_SECRET CLOUDFLARE_TURN_API_TOKEN CLOUDFLARE_TURN_KEY_ID DATABASE_URL DEFAULT_STARTDATE EE_PROJECT EE_USER_CREDENTIALS FAMILY_ORIGIN FROST_CLIENT_ID GEMINI_API_KEY GOOGLE_WEATHER_API_KEY HANDLER_DB_S3_URI HANDLER_LIST_S3_PREFIX HANDLER_LOCAL_DB_PATH HANDLER_VARSEL_FRA HANDLER_VARSEL_TIL JOHNNY_ENABLED MINUTES_PI_ORIGIN MINUTES_SIGNING_KEY NAM_MEET_KODE NEWSWEB_CONSENSUS_BUCKET NEWSWEB_GITHUB_TOKEN OPENAI_API_KEY PUSHOVER_TOKEN PUSHOVER_USER S3_BUCKET_NAME SHAREHOLDER_DATABASE_URL SITE_ACCESS_CODE SKATT_DATABASE_URL SMTP_HOST SMTP_PASSWORD SMTP_PORT SMTP_USER X_BEARER_TOKEN".split())
    print("Prosesser i tjenesten:",len(pids))
    print("Funnet ved oppstart:",", ".join(sorted(expected & keys)))
    print("Ikke sett ved oppstart:",", ".join(sorted(expected-keys)))
    print("Pi-versjon:",run("git","rev-parse","--short","HEAD"))
    print("Lokalt endrede sporbare filer:",len(run("git","status","--porcelain","-uno").splitlines()))
def web():
    with httpx.Client(timeout=15,trust_env=False,follow_redirects=False) as c:
        for host in ("prisanalyse.no","www.prisanalyse.no"):
            for path in ("/","/login","/regnskap-api/health"):
                try:
                    r=c.get("http://127.0.0.1:8800"+path,headers={"Host":host,"X-Forwarded-Proto":"https"})
                    print(host,path,r.status_code,"loginfelt",('type="password"' in r.text or "type='password'" in r.text) if path!="/regnskap-api/health" else "API OK="+str(r.json().get("ok")))
                except Exception as exc: print(host,path,type(exc).__name__)
def dns():
    for name,t in (("prisanalyse.no","NS"),("prisanalyse.no","DS"),("prisanalyse.no","A"),("www.prisanalyse.no","CNAME"),("prisanalyse.no","MX")):
        with urllib.request.urlopen("https://dns.google/resolve?name="+name+"&type="+t,timeout=10) as r:
            q=json.load(r)
        rows=[a["data"] for a in q.get("Answer",[])]
        print(name,t,"status",q.get("Status"),len(rows) if t=="DS" else rows)
for fn in (info,web,dns):
    try: fn()
    except Exception as exc: print(fn.__name__,type(exc).__name__)
