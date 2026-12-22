set -eu
cd "$HOME/projects/render-jobs"
d="$HOME/.config/prisanalyse-jobs"
systemd-run --user --wait --pipe --collect --working-directory="$PWD" -p "EnvironmentFile=$d/vaer-treffsikkerhet.env" -p "EnvironmentFile=$d/bil-daglig-aggregat.env" -p "EnvironmentFile=$d/weather-web.env" -p Environment=TZ=UTC "$PWD/.venv-render/bin/python" -u - <<'PY'
import json,io,logging,os,sys,contextlib
from pathlib import Path
logging.disable(logging.CRITICAL)
class Preview:
    def __init__(self,s):
        self.s=s
        self.files={}
    def get_object(self,**kw):
        key=(kw["Bucket"],kw["Key"])
        if key in self.files: return {"Body":io.BytesIO(self.files[key])}
        return self.s.get_object(**kw)
    def head_object(self,**kw):
        if (kw["Bucket"],kw["Key"]) in self.files: return {}
        return self.s.head_object(**kw)
    def put_object(self,*,Bucket,Key,Body,**kw):
        self.files[Bucket,Key]=Body
        return {}
def test():
    config=json.loads((Path.home()/".config/prisanalyse-jobs/weathernext.json").read_text())
    os.environ["EE_PROJECT"]=config["project"]
    os.environ["EE_USER_CREDENTIALS"]=json.dumps(config["credentials"])
    os.environ.pop("EE_SERVICE_ACCOUNT_KEY",None)
    from scripts import weather_scoreboard as ws, weather_scoreboard_run as runner
    if not ws._s3_config(): sys.exit("Mangler S3-oppsett")
    mock=Preview(ws._s3_client())
    ws._s3_client=lambda:mock
    output=io.StringIO()
    print("Tester Yr, Google, Frost og WeatherNext 3. Dette kan ta noen minutter.")
    with contextlib.redirect_stdout(output):
        status=runner._log(12)
    result=json.loads(output.getvalue().strip().splitlines()[-1])
    ok=status==0
    for name in ("prognoser","observasjoner"):
        r=result[name]
        print(name,r["rows"],"rader, feil:",len(r["errors"]))
        ok=ok and r["rows"]>0 and not r["errors"]
    wn=result["weathernext"]
    print("WeatherNext-rader:",wn.get("scoreboard_rader",0),"feil:",len(wn.get("feil",{})))
    ok=ok and not wn.get("feil") and wn.get("scoreboard_rader",0)>0
    import pandas as pd
    frames=[pd.read_parquet(io.BytesIO(body)) for (_,key),body in mock.files.items() if "/prognoser/" in key and key.endswith(".parquet")]
    if not frames: sys.exit("Ingen simulerte prognosefiler")
    df=pd.concat(frames)
    run=pd.to_datetime(result["prognoser"]["run_hour"],utc=True)
    current=df[pd.to_datetime(df.run_hour,utc=True)==run]
    for place in ("bergen","kvamskogen"):
        counts=current[current.place==place].provider.value_counts().to_dict()
        print(place,counts,"WeatherNext-timer:",wn.get("steder",{}).get(place,{}).get("timer",0))
        ok=ok and all(counts.get(k,0)>0 for k in ("yr","google","weathernext")) and wn.get("steder",{}).get(place,{}).get("timer",0)>0
    print("Simulerte filer:",len(mock.files),"Ingen opplasting.")
    if not ok: sys.exit("Kontroll ufullstendig")
    print("OK: alle tre modeller og Frost")
try: test()
except Exception as e: sys.exit("Testfeil: "+type(e).__name__)
PY
