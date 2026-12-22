"""Install the hourly weather job or run it under systemd."""
import os, sys, json, io, subprocess, shutil, time, logging
from pathlib import Path
home=Path.home()
root=home/"projects/render-jobs"
state=home/".local/state/vaer-treff"
env=home/".config/prisanalyse-jobs"
base="prisanalyse-vaer-treffsikkerhet"
timer=base+".timer"
service=base+".service"
override=home/".config/systemd/user"/(service+".d")/"pi.conf"
dest=state/"runner.py"

def run():
    sys.path.insert(0,str(root))
    cfg=json.loads((env/"weathernext.json").read_text())
    os.environ["EE_PROJECT"]=cfg["project"]
    os.environ["EE_USER_CREDENTIALS"]=json.dumps(cfg["credentials"])
    os.environ.pop("EE_SERVICE_ACCOUNT_KEY",None)
    from scripts import weather_scoreboard as ws, weathernext as wn
    import pandas as pd
    from botocore.exceptions import ClientError
    if not all(os.getenv(k) for k in ("FROST_CLIENT_ID","GOOGLE_WEATHER_API_KEY")): sys.exit("Værnøkler mangler")
    bucket,prefix=ws._s3_config()
    client=ws._s3_client()
    conditions={}
    def read(kind,day):
        key=f"{prefix}/{kind}/{day}.parquet"
        try: ob=client.get_object(Bucket=bucket,Key=key)
        except ClientError as e:
            if e.response["Error"]["Code"]!="NoSuchKey": raise
            conditions[key]={"IfNoneMatch":"*"}
            return None
        frame=pd.read_parquet(io.BytesIO(ob["Body"].read()))
        conditions[key]={"IfMatch":ob["ETag"]}
        return frame
    def write(kind,day,frame):
        key=f"{prefix}/{kind}/{day}.parquet"
        client.put_object(Bucket=bucket,Key=key,Body=ws._to_parquet_bytes(frame),
            ContentType="application/octet-stream",**conditions.pop(key))
        return key
    ws._read_day,ws._write_day=read,write
    if not (state/"active").exists():
        if not wn._init_ee().ImageCollection(wn.ASSET).limit(1).size().getInfo(): sys.exit("WeatherNext mangler")
        if not {"IfMatch","IfNoneMatch"}<=set(client.meta.service_model.operation_model("PutObject").input_shape.members): sys.exit("Oppdater boto3")
        if not client.list_objects_v2(Bucket=bucket,Prefix=prefix+"/prognoser/",MaxKeys=1).get("Contents"): sys.exit("Ingen historikk")
        print("Kontroll OK uten opplasting")
        return
    f=ws.snapshot()
    o=ws.collect_observations(hours_back=12)
    w=wn.collect()
    print("Prognoser",f["rows"],"Frost",o["rows"],"WeatherNext",w["scoreboard_rader"])
    if f["errors"] or o["errors"] or w["feil"] or not all((f["rows"],o["rows"],w["scoreboard_rader"])):
        sys.exit("Ufullstendige værdata")

def ctl(*args):
    return subprocess.check_output(["systemctl","--user",*args],text=True).strip()
def install():
    if Path.cwd()!=root or not os.getuid(): sys.exit("Bruk render-jobs som robert")
    if ctl("show",timer,"-p","ActiveState","--value")!="inactive": sys.exit("Timer ikke inaktiv")
    if "*:20:00 UTC" not in ctl("cat",timer) or "scripts.weather_scoreboard_run" not in ctl("cat",service): sys.exit("Uventet oppsett")
    if override.exists() or dest.exists() or (state/"active").exists(): sys.exit("Oppsett finnes allerede")
    os.umask(0o077)
    state.mkdir(parents=True,exist_ok=True)
    override.parent.mkdir(parents=True,exist_ok=True)
    shutil.copyfile(__file__,dest)
    override.write_text(f"""[Service]
EnvironmentFile={env}/bil-daglig-aggregat.env
EnvironmentFile={env}/weather-web.env
ExecStart=
ExecStart={sys.executable} {dest} run
""")
    try:
        ctl("daemon-reload")
        if str(dest) not in ctl("show",service,"-p","ExecStart"): sys.exit("Feil tjeneste")
        ctl("start",service)
        if 5<=time.gmtime().tm_min<=24: sys.exit("Kjør igjen etter 25 minutter over hel time")
        (state/"active").touch()
        ctl("enable","--now",timer)
        print("Kontroll av WeatherNext og S3 OK. Ingen opplasting.")
        print(ctl("list-timers","--all","--full","--no-pager",timer))
    finally:
        if ctl("show",timer,"-p","ActiveState","--value")=="inactive":
            (state/"active").unlink(missing_ok=True)
            dest.unlink()
            override.unlink()
            ctl("daemon-reload")
if __name__=="__main__":
    if sys.argv[1:]==["run"]:
        logging.disable(logging.CRITICAL)
        try: run()
        except Exception as e: sys.exit("Feil: "+type(e).__name__)
    elif len(sys.argv)==1: install()
