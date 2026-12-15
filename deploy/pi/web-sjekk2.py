"""Local checks before moving the web service. Never show environment values."""
import subprocess,json,urllib.request,urllib.parse
from pathlib import Path
import httpx
def git(*args):
    return subprocess.check_output(["git",*args],text=True).strip()
print("Lokale endringer:",git("diff","HEAD","--name-only").splitlines())
print("Antall endrede filer mot main:",len(git("diff","--name-only","HEAD","FETCH_HEAD").splitlines()))
for name in ("app.py","asgi.py","requirements.txt","Fastapi_Backend.py"):
    print(name,"endret" if git("diff","--name-only","FETCH_HEAD","--",name) else "lik main")
for path in ("/bil/solgt","/bolig/","/regnskap/","/newsweb/","/regnskap-api/health"):
    try:
        with httpx.Client(trust_env=False,timeout=10,follow_redirects=False) as c:
            r=c.get("http://127.0.0.1:8800"+path,headers={"Host":"prisanalyse.no","X-Forwarded-Proto":"https"})
            dest=urllib.parse.urlsplit(r.headers.get("location",""))
            print(path,r.status_code,"til innlogging" if dest.path=="/login" else "uten innloggingsredirect")
    except Exception as ex: print(path,type(ex).__name__)
for name in ("mail.prisanalyse.no","test.prisanalyse.no","autodiscover.prisanalyse.no"):
    try:
        with urllib.request.urlopen("https://dns.google/resolve?name="+name+"&type=A",timeout=8) as r: data=json.load(r)
        print(name,data["Status"],[x["data"] for x in data.get("Answer",[])])
    except Exception as ex: print(name,type(ex).__name__)
for job in ("vaer-treffsikkerhet","weather-station-metrics-refresh","media-arkiv-robert-naess"):
    print(job,subprocess.check_output(["systemctl","--user","show","prisanalyse-"+job+".service","-p","ExecMainExitTimestamp,Result"],text=True).strip())
