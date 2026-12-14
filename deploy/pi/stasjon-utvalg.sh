set -eu
cd "$HOME/projects/render-jobs"
d="$HOME/.config/prisanalyse-jobs"
systemd-run --user --wait --pipe --collect --working-directory="$PWD" -p "EnvironmentFile=$d/weather-station-metrics-refresh.env" -p "EnvironmentFile=$d/bil-daglig-aggregat.env" -p "EnvironmentFile=$d/weather-web.env" -p Environment=TZ=UTC "$PWD/.venv-render/bin/python" -u - <<'PY'
import os,io
import pandas as pd
from scripts import station_metrics_cache as m
if not os.getenv("FROST_CLIENT_ID"): raise SystemExit("Frost mangler")
b,k=m._s3_config()
stored=pd.read_parquet(io.BytesIO(m._s3_client().get_object(Bucket=b,Key=k)["Body"].read()))
stations=m._stations_for_refresh()
ids=set(stations.baseId.astype(str))
old=set(stored.sourceId.astype(str))
print("Grense:",m._STATION_LIMIT,"Stasjoner på Pi:",len(stations),"Unike:",len(ids))
print("S3: utvalg",stored.station_count.max() if "station_count" in stored else "ukjent","med data",len(old),"mangler lokalt",len(old-ids))
print("Målinger i S3:",sorted(stored.metric.unique()))
sample=stations[stations.baseId.isin(set(stored.loc[stored.period.eq("last"),"sourceId"].astype(str)))]
if len(sample)<8: sample=stations[stations.baseId.isin(old)]
sample=sample.sample(n=min(8,len(sample)),random_state=42)
if sample.empty: raise SystemExit("Ingen felles stasjoner")
for name,fn in [("Frost",m._temp_last_rows),("Yr",m._yr_forecast_rows)]:
    rows=fn(sample)
    print(name,len(rows),"rader fra",len({r["sourceId"] for r in rows}),"av",len(sample),"stasjoner")
print("Ingen opplasting til S3.")
PY
