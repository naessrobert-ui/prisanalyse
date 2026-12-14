"""Weather-only service for the two production hostnames. DNS is managed separately."""
import asyncio, os, re, sys, time, subprocess, shutil
from pathlib import Path
from starlette.requests import Request
from starlette.responses import Response
import httpx, yaml

HOST="blirdetfint.no"
ROOT=Path.home()/"projects/prisanalyse-pi-test"
STATE=Path.home()/".local/state/vaer-web"
UNIT="vaer-web.service"
CFG=Path.home()/".cloudflared/robert.yml"
LOCAL="http://127.0.0.1:8803"
PLACE=r"[a-zA-Z0-9æøåÆØÅ_-]{1,60}|p-?[0-9]{1,2}\.[0-9]{3}_-?[0-9]{1,3}\.[0-9]{3}"
paths=re.compile(rf"/(?:varsel|api/(?:varsel|farevarsel|timeserie))/(?:{PLACE})|/api/radar/(?:omraade/)?[a-z0-9_-]{{1,50}}\.gif|/static/ver/ikoner/[a-zA-Z0-9_-]{{1,65}}\.svg")
fixed={"/","/api/sted-sok","/api/rainviewer.json","/static/js/mine_steder.js","/oversikt"}
fixed.update('/'+p for p in """robots.txt sitemap.xml sammenlign api/sammenlign skiloyper-kvamskogen skiloyper-kvamskogen/stats avis klima api/klima/norge api/dagsvarsel historikk/bergen
min-temp temp-sammenlign normaler temp-sammenlign-kart min-temp-kart sno snomengde-kart
nedbor nedbor-data nedbor-kurve nedbor-kart solskinn-kurve solskinn solskinn-kart
vind vind-popup vind-kart aktivt-varsel api/aktivt-varsel ferieplanlegger ferieplanlegger/korttid ferieplanlegger/langtid
varsel-kvamskogen api/snostasjoner api/snovarsel api/snodybde/kvamskogen byvarsel api/byvarsel-data""".split())
extra=re.compile(r"/(?:skiloyper-kvamskogen/tiles/segments/[0-9]{1,2}/[0-9]{1,7}/[0-9]{1,7}\.pbf|historikk/[a-z0-9_-]{1,50}|api/historikk/[a-z0-9_-]{1,50}(?:/status)?|(?:nedbor|solskinn)-dogn/(?:19|20)[0-9]{2}|solskinn-normal/[A-Za-z0-9_-]{1,24}|byvarsel/[a-z0-9_-]{1,50})")
allowed=set("q navn klassisk lat lon sted stasjon moh frost_id hoyde startdybde lang fra til grense county mode date ids rank top heat bbox z clat clon id name hours period metric forecast_hours region tags limit from_month to_month temp month year year1 year2 change since embed".split())
gate=asyncio.Semaphore(5)

async def app(scope,receive,send):
    if scope["type"]!="http":
        return
    req=Request(scope,receive)
    headers={"Cache-Control":"no-store","X-Content-Type-Options":"nosniff","X-Vaer-Pilot":"pi"}
    response=Response(status_code=404,headers=headers)
    p=scope["path"]
    if p.startswith("/ver/"):
        p=p[4:]
    if p=="/ver": p="/"
    if p=="/historikk": p="/historikk/bergen"
    if p=="/varsel": p="/varsel/bergen"
    if req.method in ("GET","HEAD") and req.headers.get("host","").split(":")[0] in (HOST,"www."+HOST):
        if p=="/pi-status.txt":
            response=Response("Vaerweb fra Pi",media_type="text/plain",headers=headers)
        elif p=="/api/ai-varsel":
            response=Response(status_code=404,headers=headers)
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
        for _ in range(25):
            try:
                if c.get("/pi-status.txt").text=="Vaerweb fra Pi": break
            except httpx.ConnectError: pass
            time.sleep(1)
        else: raise RuntimeError("Værtjenesten startet ikke")
        c.get("/",headers={"Host":"www."+HOST}).raise_for_status()
        for path in ("/","/avis","/oversikt","/robots.txt","/sitemap.xml","/ver/api/varsel/bergen","/ver/api/varsel/kvamskogen","/ver/nedbor-data?county=Vestland&mode=last24h","/ver/min-temp-kart?temp=mean&period=last"):
            r=c.get(path)
            print(path,r.status_code,flush=True)
            r.raise_for_status()
            if "/api/varsel/" in path:
                d=r.json()
                if not any(h.get("temp") is not None for h in d.get("detail_hours") or d.get("hours") or []): raise RuntimeError("Ingen temperatur")
            if "nedbor-data" in path:
                print("Nedbørstasjoner:",len(r.json()))
                if not r.json(): raise RuntimeError("Ingen stasjoner")
            if "min-temp-kart" in path:
                n=len(re.findall(r"L\.marker\s*\(",r.text))
                print("Temperaturmarkører:",n)
                if not n: raise RuntimeError("Ingen temperaturmarkører")
        for path in ("/regnskap-api/health","/bil/solgt","/bolig/data","/login"):
            if c.get(path).status_code!=404: raise RuntimeError("Uventet rute")
        print("Avgrensning OK")

def install():
    if Path.cwd()!=ROOT or os.getuid()==0: sys.exit("Bruk testmappen som robert")
    os.umask(0o077)
    raw=CFG.read_bytes()
    cfg=yaml.safe_load(raw)
    old=[dict(hostname="test."+HOST,service="http://127.0.0.1:8802"),dict(service="http_status:404")]
    new=old[:1]+[dict(hostname=h,service=LOCAL) for h in (HOST,"www."+HOST)]+old[1:]
    if cfg["tunnel"]!="c6d700d3-e39e-4ad4-b051-ffe52ff2f251" or cfg["ingress"] not in (old,new): sys.exit("Uventet tunnel, avbrutt")
    if cfg["ingress"]==new:
        check()
        print("Tunnelen er allerede klargjort.")
        return
    import socket
    with socket.socket() as sock: sock.bind(("127.0.0.1",8803))
    STATE.mkdir(parents=True,exist_ok=True)
    unit=Path.home()/".config/systemd/user"/UNIT
    if unit.exists() and "vaer-web/web.py" not in unit.read_text(): sys.exit("Navnet er opptatt")
    shutil.copyfile(__file__,STATE/"web.py")
    unit.write_text(f"""[Unit]
Description=Blirdetfint weather
[Service]
WorkingDirectory={STATE}
ExecStart={ROOT}/.venv/bin/python {STATE}/web.py serve
Restart=on-failure
RestartSec=5
MemoryMax=350M
NoNewPrivileges=yes
[Install]
WantedBy=default.target
""")
    ctl("daemon-reload")
    ctl("start",UNIT)
    tmp=CFG.with_name("robert-weather.yml")
    updated=False
    try:
        check()
        cfg["ingress"]=new
        tmp.write_text(yaml.safe_dump(cfg))
        subprocess.run(["cloudflared","tunnel","--config",str(tmp),"ingress","validate"],check=True)
        if CFG.read_bytes()!=raw: raise RuntimeError("Konfigurasjon endret")
        (STATE/"before.yml").write_bytes(raw)
        ctl("enable",UNIT)
        tmp.replace(CFG)
        updated=True
        ctl("restart","cloudflared-robert.service")
        for _ in range(8):
            time.sleep(3)
            result=subprocess.run(["curl","-fsS","--max-time","10","--resolve","test.blirdetfint.no:443:188.114.96.1","https://test.blirdetfint.no/pi-test.txt"],capture_output=True)
            if result.stdout==b"Vaerpilot 2" and result.returncode==0:
                print("OK: begge vertsnavn klargjort. DNS uendret.")
                return
        raise RuntimeError("Testdomenet svarer ikke")
    except BaseException:
        if updated:
            tmp.write_bytes(raw)
            tmp.replace(CFG)
            ctl("restart","cloudflared-robert.service")
        ctl("disable","--now",UNIT)
        raise

if __name__=="__main__":
    if sys.argv[1:]==["serve"]:
        import uvicorn
        uvicorn.run(app,host="127.0.0.1",port=8803,proxy_headers=False,lifespan="off",access_log=False,limit_concurrency=24)
    else: install()
