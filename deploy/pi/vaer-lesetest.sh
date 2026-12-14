set -eu
cd "$HOME/projects/render-jobs"
dir="$HOME/.config/prisanalyse-jobs"
.venv-render/bin/python -m pip install -q Flask==3.0.3 openpyxl==3.1.5
systemd-run --user --wait --pipe --collect --working-directory="$PWD" -p "EnvironmentFile=$dir/bil-daglig-aggregat.env" -p "EnvironmentFile=$dir/weather-web.env" -p Environment=TZ=UTC "$PWD/.venv-render/bin/python" -u - <<'PY'
import os,io
from datetime import datetime,timezone,timedelta
from scripts import station_metrics_cache as m, weather_scoreboard as w
import pandas as pd
now=datetime.now(timezone.utc).replace(minute=0,second=0,microsecond=0)
def check(label,fn):
    try:
        n=fn()
        print(label,n,"OK" if n else "TOM")
    except Exception as ex:
        code=getattr(ex,"response",None)
        print(label,type(ex).__name__,getattr(code,"status_code",""))
def metrics():
    b,k=m._s3_config()
    ob=m._s3_client().get_object(Bucket=b,Key=k)
    print("Stasjonsdata sist lagret:",ob["LastModified"])
    return len(pd.read_parquet(io.BytesIO(ob["Body"].read())))
check("Lokale stasjoner",lambda:len(m._stations_for_refresh()))
check("Stasjonsrader i S3",metrics)
for kind in (w._FORECASTS,w._OBSERVATIONS):
    for age in (0,1):
        d=(now-timedelta(days=age)).date().isoformat()
        f=w._read_day(kind,d)
        if f is not None and len(f):
            print(kind,d,len(f),"rader")
            if "provider" in f: print("Kilder:",sorted(f.provider.dropna().astype(str).unique()))
            break
    else: print(kind,"ingen lesbare data siste to datoer")
for place in ("bergen","kvamskogen"):
    for provider in w.PROVIDERS:
        check(place+" "+provider+" varseltimer",lambda:len(w.fetch_forecast(place,provider)["hours"]))
    check(place+" Frost",lambda:len(w.fetch_observations(place,now-timedelta(hours=6),now)))
print("WeatherNext-miljø tilgjengelig i testen:",all(os.getenv(k) for k in ("EE_PROJECT","EE_USER_CREDENTIALS")))
PY
