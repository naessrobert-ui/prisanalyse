"""Install the six-hour media timer. Only the scheduled mode publishes."""
from pathlib import Path
import io,logging,os,shutil,subprocess,sys,time
home=Path.home()
root=home/"projects/render-jobs"
conf=home/".config/prisanalyse-jobs"
state=home/".local/state/mediearkiv-pi"
runner=state/"run.py"
name="prisanalyse-media-arkiv-robert-naess"
timer=name+".timer"
service=name+".service"
drop=home/".config/systemd/user"/(service+".d")/"pi-arkiv.conf"

def job(publish):
    sys.path.insert(0,str(root))
    import media_arkiv as m, pandas as pd, bs4, anthropic
    if not all(os.getenv(k) for k in ("ANTHROPIC_API_KEY","YOUTUBE_API_KEY","S3_BUCKET_NAME")):
        sys.exit("Mangler miljøvariabler")
    b,k=m._s3_config()
    client=m._s3_client()
    if "IfMatch" not in client.meta.service_model.operation_model("PutObject").input_shape.members:
        sys.exit("Oppdater boto3")
    obj=client.get_object(Bucket=b,Key=k)
    old=pd.read_parquet(io.BytesIO(obj["Body"].read()))
    if old.empty or set(old.columns)!=set(m._COLUMNS): sys.exit("Kontroller arkivet")
    print("Omtaler i S3:",len(old),flush=True)
    if not publish: return
    from media_sources import fetch_all_sources,dedupe_articles
    items,_,errors=fetch_all_sources(3,include_x=False)
    out,new=m.merge_articles(old.copy(),dedupe_articles(items))
    if not set(old.id)<=set(out.id) or len(out)<len(old): sys.exit("Arkivet ville mistet omtaler")
    ai=m._enrich_sentiment_llm(out)
    pages=m._enrich_page_details(out)
    buf=io.BytesIO()
    out.to_parquet(buf,index=False)
    client.put_object(Bucket=b,Key=k,Body=buf.getvalue(),ContentType="application/octet-stream",IfMatch=obj["ETag"])
    print("Nye:",new,"AI:",ai,"Sideoppslag:",pages,"Totalt:",len(out),"Kildefeil:",len(errors))

def ctl(*args):
    return subprocess.check_output(["systemctl","--user",*args],text=True).strip()

def install():
    if Path.cwd()!=root or not os.getuid(): sys.exit("Bruk render-jobs som robert")
    if ctl("show",timer,"-p","ActiveState","--value")!="inactive": sys.exit("Timer ikke inaktiv")
    if "00/6:00:00 UTC" not in ctl("cat",timer) or "scripts.oppdater_media_arkiv" not in ctl("cat",service): sys.exit("Uventet oppsett")
    if drop.exists() or runner.exists(): sys.exit("Oppsett finnes fra før")
    os.umask(0o077)
    state.mkdir(parents=True,exist_ok=True)
    drop.parent.mkdir(parents=True,exist_ok=True)
    shutil.copyfile(__file__,runner)
    try:
        for mode in ("check","publish"):
            drop.write_text(f"""[Service]
EnvironmentFile={conf}/bil-daglig-aggregat.env
EnvironmentFile={conf}/medie-api.env
ExecStart=
ExecStart={sys.executable} {runner} {mode}
""")
            ctl("daemon-reload")
            if str(runner)+" "+mode not in ctl("show",service,"-p","ExecStart"): sys.exit("Feil tjeneste")
            if mode=="check":
                ctl("start",service)
                print("Systemd leste arkivet og fant begge nøklene. Ingen opplasting.")
        if time.time()%21600>19800: sys.exit("Prøv igjen etter neste Render-kjøring")
        ctl("enable","--now",timer)
        print(ctl("list-timers","--all","--full","--no-pager",timer))
    finally:
        if ctl("show",timer,"-p","ActiveState","--value")=="inactive":
            drop.unlink(missing_ok=True)
            runner.unlink(missing_ok=True)
            ctl("daemon-reload")
if __name__=="__main__":
    if len(sys.argv)==1: install()
    elif sys.argv[1] in ("check","publish"):
        logging.disable(logging.CRITICAL)
        try: job(sys.argv[1]=="publish")
        except Exception as exc: sys.exit("Feil: "+type(exc).__name__)
