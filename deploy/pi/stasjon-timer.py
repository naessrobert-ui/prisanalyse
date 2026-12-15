"""Pi station timer. Use the tested request pace and reject incomplete batches."""
from pathlib import Path
from datetime import datetime,timezone
import os,sys,subprocess,threading,time,shutil
name="prisanalyse-weather-station-metrics-refresh"
home=Path.home()
root=home/"projects/render-jobs"
state=home/".local/state/stasjon-pi"
unit=home/".config/systemd/user"/(name+".service.d")/"pi-stasjon.conf"
def run(publish):
    sys.path.insert(0,str(root))
    from scripts import station_metrics_cache as m
    if m._STATION_LIMIT or not os.getenv("FROST_CLIENT_ID"): sys.exit("Sjekk Frost og stasjonsgrense")
    b,k=m._s3_config()
    if k!="weather-station-metrics/cache.parquet": sys.exit("Uventet S3-fil")
    s=m._s3_client()
    if "IfMatch" not in s.meta.service_model.operation_model("PutObject").input_shape.members: sys.exit("Oppdater boto3")
    obj=s.get_object(Bucket=b,Key=k)
    prev=m._read_parquet_bytes(obj["Body"].read())
    stations=m._stations_for_refresh()
    if not set(prev.sourceId).issubset(set(stations.baseId)) or prev.empty: sys.exit("Stasjonsavvik")
    print("Stasjoner:",len(stations),"S3-rader:",len(prev),flush=True)
    if not publish: return
    now=datetime.now(timezone.utc)
    slot=now.replace(hour=now.hour//3*3,minute=0,second=0,microsecond=0)
    if obj["LastModified"]>=slot:
        print("Perioden allerede oppdatert")
        return
    lock=threading.Lock()
    orig=m._fetch_yr_timeseries
    def paced(*args,**kwargs):
        with lock: time.sleep(.1)
        return orig(*args,**kwargs)
    m._fetch_yr_timeseries=paced
    df=m.build_payload()
    def pairs(d): return set(zip(d.metric,d.period))
    if not pairs(prev)<=pairs(df) or df.sourceId.nunique()<0.98*prev.sourceId.nunique() or len(df)<0.95*len(prev):
        sys.exit("Ufullstendige stasjonsdata. Forrige fil beholdt.")
    blob=m._df_to_parquet_bytes(df)
    s.put_object(Bucket=b,Key=k,Body=blob,IfMatch=obj["ETag"],ContentType="application/octet-stream")
    print("Lagret",len(df),"rader",df.sourceId.nunique(),"stasjoner")
def ctl(*args):
    return subprocess.check_output(["systemctl","--user",*args],text=True).strip()
def install():
    if Path.cwd()!=root or os.getuid()==0: sys.exit("Bruk render-jobs som robert")
    timer=name+".timer"
    service=name+".service"
    if ctl("show",timer,"-p","ActiveState","--value")!="inactive": sys.exit("Timer ikke inaktiv")
    if "00/3:00:00 UTC" not in ctl("cat",timer) or "scripts.refresh_station_metrics" not in ctl("cat",service): sys.exit("Uventet tjeneste")
    now=datetime.now(timezone.utc)
    if (now.hour%3)*60+now.minute>=150: sys.exit("Under 30 min til neste kjøring. Prøv igjen etter hel time.")
    os.umask(0o077)
    state.mkdir(parents=True,exist_ok=True)
    unit.parent.mkdir(parents=True,exist_ok=True)
    dest=state/"run.py"
    if unit.exists() or dest.exists(): sys.exit("Oppsett finnes fra før")
    shutil.copyfile(__file__,dest)
    d=home/".config/prisanalyse-jobs"
    unit.write_text(f"""[Service]
EnvironmentFile={d}/bil-daglig-aggregat.env
EnvironmentFile={d}/weather-web.env
ExecStart=
ExecStart={sys.executable} {dest} publish
""")
    try:
        ctl("daemon-reload")
        args=["systemd-run","--user","--wait","--pipe","--collect","--working-directory="+str(root)]
        for item in ("weather-station-metrics-refresh","bil-daglig-aggregat","weather-web"):
            args+=["-p","EnvironmentFile="+str(d/(item+".env"))]
        subprocess.run(args+[sys.executable,str(dest),"check"],check=True)
        ctl("enable","--now",timer)
        print(ctl("list-timers","--all","--full","--no-pager",timer))
    except BaseException:
        if ctl("show",timer,"-p","ActiveState","--value")=="inactive":
            unit.unlink()
            dest.unlink()
            ctl("daemon-reload")
        raise
if __name__=="__main__":
    if sys.argv[1:]==["check"]: run(False)
    elif sys.argv[1:]==["publish"]: run(True)
    elif len(sys.argv)==1: install()
