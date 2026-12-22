"""Compare weather data through the pilot and Render. Prints no credentials."""
import httpx

def report(name, base):
    with httpx.Client(base_url=base,headers={"Host":name},trust_env=False,timeout=60) as c:
        for path in ("/ver/api/varsel/bergen","/ver/api/varsel/kvamskogen","/ver/nedbor-data?county=Vestland&mode=last24h","/ver/api/klima/norge","/ver/api/radar/bergen.gif"):
            try:
                r=c.get(path)
                print(name,path,r.status_code,end=" ")
                if r.status_code!=200:
                    print("uten data")
                elif path.endswith(".gif"):
                    print("GIF",r.content.startswith(b"GIF"),len(r.content))
                elif "api/varsel/" in path:
                    d=r.json()
                    hours=d.get("detail_hours") or d.get("hours") or []
                    print("timer med temperatur",sum(h.get("temp") is not None for h in hours),"Google",d.get("google_available"))
                elif "nedbor-data" in path:
                    rows=r.json()
                    print("stasjoner",len(rows) if isinstance(rows,list) else "ukjent")
                else:
                    print("klimadata",bool(r.json()))
            except Exception as e:
                print(name,path,type(e).__name__)

if __name__=="__main__":
    report("test.blirdetfint.no","http://127.0.0.1:8802")
    report("blirdetfint.no","https://blirdetfint.no")
