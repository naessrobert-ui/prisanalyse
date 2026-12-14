set -eu
cd "$HOME/projects/render-jobs"
unit=prisanalyse-global-oil-flow-refresh
file="$HOME/.config/prisanalyse-jobs/global-oil-flow-refresh.env"
systemctl --user cat "$unit.service" | grep -Fx "EnvironmentFile=$file"
systemctl --user cat "$unit.timer" | grep -Fx 'OnCalendar=*-*-* 00/3:17:00 UTC'
if systemctl --user is-active --quiet "$unit.timer"; then echo "Timer allerede aktiv"; exit 1; fi
. "$HOME/projects/kupp_env"
export AWS_REGION S3_BUCKET_NAME
.venv-render/bin/python - "$file" <<'PY'
import os,sys
from pathlib import Path
from dotenv import dotenv_values
cfg=dotenv_values(Path(sys.argv[1]))
for key in ("AWS_REGION","S3_BUCKET_NAME"):
    if cfg.get(key)!=os.environ[key]: sys.exit("Avvik i "+key)
if cfg.get("OIL_TRACKER_S3_PREFIX")!="oil-tanker-data": sys.exit("Avvik i prefiks")
PY
systemd-run --user --wait --pipe --collect --working-directory="$PWD" -p "EnvironmentFile=$file" -p Environment=TZ=UTC "$PWD/.venv-render/bin/python" - <<'PY'
from scripts import oil_flow_collector as oil
import folium, urllib.request
from urllib.parse import urlsplit
rows=oil.read_history(oil.s3_client())
if not rows: raise SystemExit("Historikk mangler")
print("Historikk via systemd:",len(rows),rows[-1]["collected_at"],flush=True)
url=folium.TileLayer("CartoDB positron").tiles
for k,v in {"s":"a","z":"3","x":"6","y":"3","r":""}.items(): url=url.replace("{"+k+"}",v)
if urlsplit(url).scheme!="https" or not urlsplit(url).hostname.endswith(".basemaps.cartocdn.com"): raise SystemExit("Uventet kartadresse")
with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"Prisanalyse map check"}),timeout=15) as r:
    print("Kartflis:", r.status,r.headers.get_content_type())
    if r.read(8)!=bytes.fromhex("89504e470d0a1a0a"): raise SystemExit("Ugyldig kartflis")
print("OK: timer klar, fortsatt inaktiv")
PY
