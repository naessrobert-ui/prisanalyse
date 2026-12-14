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
    if req.method in ("GET","HEAD") and req.headers.get("host","").split(":")[0]==HOST:
        if p=="/robots.txt":
            response=Response("User-agent: *\nDisallow: /\n",media_type="text/plain",headers=headers)
        elif p=="/pi-test.txt":
            response=Response("Dynamisk Bergen fra Pi",media_type="text/plain",headers=headers)
        elif p in fixed or paths.fullmatch(p):
            args={k:v for k,v in req.query_params.items() if k in ("q","navn","klassisk") and len(v)<=100}
            if gate.locked():
                response=Response(status_code=503,headers=headers)
            else:
                try:
                    async with gate, httpx.AsyncClient(trust_env=False,timeout=45) as client:
                        r=await client.get("http://127.0.0.1:8800"+p,params=args,headers={"Host":"blirdetfint.no"})
                    if r.status_code==200:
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
                if c.get("/pi-test.txt").text=="Dynamisk Bergen fra Pi": break
            except httpx.ConnectError: pass
            time.sleep(1)
        else: raise RuntimeError("Pilot startet ikke")
        for p in ["/","/ver/varsel/kvamskogen","/ver/api/sted-sok?q=Bergen","/ver/api/varsel/bergen","/ver/api/varsel/kvamskogen"]:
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
    import socket
    if Path.cwd()!=ROOT or os.getuid()==0: sys.exit("Bruk testmappen som robert")
    raw=CFG.read_bytes()
    data=yaml.safe_load(raw)
    rules=data["ingress"]
    if rules!=[{"hostname":HOST,"service":"http://127.0.0.1:8801"},{"service":"http_status:404"}]:
        sys.exit("Uventet tunneloppsett. Ingen endring.")
    with socket.socket() as sock: sock.bind(("127.0.0.1",8802))
    os.umask(0o077)
    STATE.mkdir(parents=True,exist_ok=True)
    shutil.copyfile(__file__,STATE/"pilot.py")
    unit=Path.home()/".config/systemd/user"/UNIT
    if unit.exists() and "vaer-pilot/pilot.py" not in unit.read_text(): sys.exit("Navnet opptatt")
    unit.write_text(f"""[Unit]
Description=Privat lokal vaerformidler for testdomene
[Service]
WorkingDirectory={STATE}
ExecStart={ROOT}/.venv/bin/python {STATE}/pilot.py serve
Restart=on-failure
RestartSec=5
MemoryMax=300M
NoNewPrivileges=yes
[Install]
WantedBy=default.target
""")
    ctl("daemon-reload")
    ctl("start",UNIT)
    tmp=CFG.with_name("robert-pilot.yml")
    updated=False
    try:
        check()
        rules[0]["service"]=LOCAL
        tmp.write_text(yaml.safe_dump(data))
        subprocess.run(["cloudflared","tunnel","--config",str(tmp),"ingress","validate"],check=True)
        if CFG.read_bytes()!=raw: raise RuntimeError("Konfigurasjon endret")
        (STATE/"original.yml").write_bytes(raw)
        ctl("enable",UNIT)
        tmp.replace(CFG)
        updated=True
        ctl("restart","cloudflared-robert.service")
        for i in range(8):
            time.sleep(3)
            r=subprocess.run(["curl","-fsS","--max-time","8","--resolve",HOST+":443:188.114.96.1","https://"+HOST+"/pi-test.txt"],capture_output=True)
            if r.returncode==0 and r.stdout==b"Dynamisk Bergen fra Pi":
                print("OK: dynamisk test.blirdetfint.no")
                return
        raise RuntimeError("Ekstern test ikke bekreftet")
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
        uvicorn.run(app,host="127.0.0.1",port=8802,proxy_headers=False,lifespan="off",access_log=False,limit_concurrency=24)
    else: install()
