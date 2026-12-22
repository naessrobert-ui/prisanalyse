"""Local weather preview only. Run with the Pi test venv."""
import asyncio, os, re, sys, time, subprocess, shutil
from pathlib import Path
from starlette.requests import Request
from starlette.responses import Response
import httpx, yaml

HOST="test.blirdetfint.no"
ROOT=Path.home()/"projects/prisanalyse-pi-test"
STATE=Path.home()/".local/state/vaer-pilot"
UNIT="vaer-pilot.service"
CFG=Path.home()/".cloudflared/robert.yml"
LOCAL="http://127.0.0.1:8802"
PLACE=r"[a-zA-Z0-9æøåÆØÅ_-]{1,60}|p-?[0-9]{1,2}\.[0-9]{3}_-?[0-9]{1,3}\.[0-9]{3}"
paths=re.compile(rf"/(?:varsel|api/(?:varsel|farevarsel|timeserie))/(?:{PLACE})|/api/radar/(?:omraade/)?[a-z0-9_-]{{1,50}}\.gif|/static/ver/ikoner/[a-zA-Z0-9_-]{{1,65}}\.svg")
fixed={"/","/api/sted-sok","/api/rainviewer.json","/static/js/mine_steder.js","/oversikt"}
fixed.update('/'+p for p in """avis klima api/klima/norge api/dagsvarsel historikk/bergen
min-temp temp-sammenlign normaler temp-sammenlign-kart min-temp-kart sno snomengde-kart
nedbor nedbor-data nedbor-kurve nedbor-kart solskinn-kurve solskinn solskinn-kart
vind vind-popup vind-kart aktivt-varsel api/aktivt-varsel ferieplanlegger ferieplanlegger/korttid ferieplanlegger/langtid
varsel-kvamskogen api/snostasjoner api/snovarsel api/snodybde/kvamskogen byvarsel api/byvarsel-data""".split())
extra=re.compile(r"/(?:historikk/[a-z0-9_-]{1,50}|api/historikk/[a-z0-9_-]{1,50}(?:/status)?|(?:nedbor|solskinn)-dogn/(?:19|20)[0-9]{2}|solskinn-normal/[A-Za-z0-9_-]{1,24}|byvarsel/[a-z0-9_-]{1,50})")
allowed=set("q navn klassisk lat lon sted stasjon moh frost_id hoyde startdybde lang fra til grense county mode date ids rank top heat bbox z clat clon id name hours period metric forecast_hours region tags limit from_month to_month".split())
gate=asyncio.Semaphore(5)

async def app(scope,receive,send):
    if scope["type"]!="http":
        return
    req=Request(scope,receive)
    headers={"X-Robots-Tag":"noindex, nofollow","Cache-Control":"no-store","X-Content-Type-Options":"nosniff","X-Vaer-Pilot":"pi"}
    response=Response(status_code=404,headers=headers)
    p=scope["path"]
    if p.startswith("/ver/"):
        p=p[4:]
    if p=="/historikk": p="/historikk/bergen"
    if p=="/varsel": p="/varsel/bergen"
    if req.method in ("GET","HEAD") and req.headers.get("host","").split(":")[0]==HOST:
        if p=="/robots.txt":
            response=Response("User-agent: *\nDisallow: /\n",media_type="text/plain",headers=headers)
        elif p=="/pi-test.txt":
            response=Response("Vaerpilot 2",media_type="text/plain",headers=headers)
        elif p in fixed or paths.fullmatch(p) or extra.fullmatch(p):
            args={k:v for k,v in req.query_params.items() if k in allowed and len(v)<=100}
            if gate.locked():
                response=Response(status_code=503,headers=headers)
            else:
                try:
                    async with gate, httpx.AsyncClient(trust_env=False,timeout=45) as client:
                        r=await client.get("http://127.0.0.1:8800"+p,params=args,headers={"Host":"blirdetfint.no"})
                    if r.status_code in (200,204):
                        response=Response(r.content,headers={**headers,"Content-Type":r.headers.get("content-type","application/octet-stream")})
                    else:
                        response=Response(status_code=r.status_code if r.status_code>=400 else 502,headers=headers)
                except httpx.HTTPError:
                    response=Response(status_code=502,headers=headers)
    await response(scope,receive,send)

def ctl(*a):
    subprocess.run(["systemctl","--user",*a],check=True)

def check():
    with httpx.Client(base_url=LOCAL,headers={"Host":HOST},timeout=55,trust_env=False) as c:
        for i in range(25):
            try:
                if c.get("/pi-test.txt").text=="Vaerpilot 2": break
            except httpx.ConnectError: pass
            time.sleep(1)
        else: raise RuntimeError("Pilot startet ikke")
        for p in ["/","/avis","/oversikt","/ver/varsel/kvamskogen","/ver/api/sted-sok?q=Bergen","/ver/api/varsel/bergen","/ver/api/varsel/kvamskogen"]:
            r=c.get(p)
            print(p, r.status_code,flush=True)
            r.raise_for_status()
            if "/api/varsel/" in p:
                d=r.json()
                h=d.get("detail_hours") or d.get("hours") or []
                if not any(t.get("temp") is not None for t in h): raise RuntimeError("Ingen temperaturdata")
                print(len(h),"timer")
            elif "sted-sok" in p and not r.json().get("items"): raise RuntimeError("Søk mangler treff")
        for p in ["/login","/bil/solgt","/bolig/data","/regnskap-api/health"]:
            if c.get(p).status_code!=404: raise RuntimeError("Uventet rute")
        print("Avgrensning OK")

def install():
    current=STATE/"pilot.py"
    backup=STATE/"pilot-v1.bak"
    if not current.is_file(): sys.exit("Mangler pilot")
    if backup.exists(): sys.exit("Forrige versjon er allerede lagret. Ingen endring.")
    if yaml.safe_load(CFG.read_text())["ingress"][0]["service"]!=LOCAL: sys.exit("Uventet tunnel")
    os.umask(0o077)
    shutil.copyfile(current,backup)
    tmp=STATE/"pilot-next.py"
    shutil.copyfile(__file__,tmp)
    try:
        tmp.replace(current)
        ctl("restart",UNIT)
        check()
    except BaseException:
        backup.replace(current)
        ctl("restart",UNIT)
        print("Tilbake til forrige pilot")
        raise
    for endpoint in ("/klima","/historikk/bergen","/sno","/nedbor","/vind","/solskinn"):
        try:
            r=httpx.get(LOCAL+endpoint,headers={"Host":HOST},trust_env=False,timeout=15)
            print(endpoint, r.status_code, len(r.content),"byte",flush=True)
        except httpx.HTTPError: print(endpoint,"ikke bekreftet")
    print("Testversjon 2 aktiv. Hoveddomenet er uendret.")

if __name__=="__main__":
    if sys.argv[1:]==["serve"]:
        import uvicorn
        uvicorn.run(app,host="127.0.0.1",port=8802,proxy_headers=False,lifespan="off",access_log=False,limit_concurrency=24)
    else: install()
