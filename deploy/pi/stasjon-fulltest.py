"""Full preflight with no production writes."""
from pathlib import Path
import sys,os,subprocess,threading,time,io
def check():
    from scripts import station_metrics_cache as m
    import pandas as pd
    if m._STATION_LIMIT!=0 or not os.getenv("FROST_CLIENT_ID"): sys.exit("Sjekk stasjonsgrense og Frost")
    bucket,key=m._s3_config()
    prev=pd.read_parquet(io.BytesIO(m._s3_client().get_object(Bucket=bucket,Key=key)["Body"].read()))
    old=set(prev.sourceId)
    if not old or not old.issubset(set(m._stations_for_refresh().baseId)): sys.exit("Avvik i stasjonslisten")
    original=m._fetch_yr_timeseries
    lock=threading.Lock()
    count=0
    def paced(*a,**kw):
        nonlocal count
        with lock:
            time.sleep(.1)
            count+=1
            if count%250==0: print("Yr-stasjoner forsøkt:",count,flush=True)
        return original(*a,**kw)
    m._fetch_yr_timeseries=paced
    print("Starter full test uten opplasting",flush=True)
    data=m._read_parquet_bytes(m._df_to_parquet_bytes(m.build_payload()))
    print("Stasjoner:",data.sourceId.nunique(),"Rader:",len(data),"Tidligere:",len(prev))
    print("Måling / nye / tidligere")
    for name in sorted(set(prev.metric)|set(data.metric)):
        print(name,int((data.metric==name).sum()),int((prev.metric==name).sum()))
    print("Manglende stasjoner:",len(old-set(data.sourceId)))
    print("Manglende målinger og perioder:",len(set(zip(prev.metric,prev.period))-set(zip(data.metric,data.period))))
    print("Ingen opplasting. Timer uendret.")
def main():
    d=Path.home()/".config/prisanalyse-jobs"
    args=["systemd-run","--user","--wait","--pipe","--collect","--working-directory="+os.getcwd(),"-p","Environment=TZ=UTC"]
    for name in ("weather-station-metrics-refresh","bil-daglig-aggregat","weather-web"):
        path=d/(name+".env")
        if not path.is_file(): sys.exit("Mangler "+name)
        args+=["-p","EnvironmentFile="+str(path)]
    sys.exit(subprocess.call(args+[sys.executable,"-u","-c","import runpy; runpy.run_path("+repr(str(Path(__file__).resolve()))+")['check']()"]))
if __name__=="__main__": main()
