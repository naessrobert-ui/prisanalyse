set -eu
cd "$HOME/projects/render-jobs"
for name in bil-daglig-aggregat global-oil-flow-refresh newsweb-monitor-klokke; do
  echo "=== $name ==="
  systemctl --user show "prisanalyse-$name.service" -p Result -p ExecMainExitTimestamp -p ExecMainStatus
done
dir="$HOME/.config/prisanalyse-jobs"
for job in bil-daglig-aggregat global-oil-flow-refresh; do
systemd-run --user --wait --pipe --collect --working-directory="$PWD" -p "EnvironmentFile=$dir/$job.env" "$PWD/.venv-render/bin/python" - "$job" <<'PY'
import sys
try:
    if sys.argv[1].startswith('bil'):
        from scripts import bygg_daglig_aggregat as b
        s=b._s3_client()
        d=max(b.list_eksisterende_aggregat_dager(s))
        obj=s.head_object(Bucket=b._bucket(),Key=f"{b.AGGREGAT_PREFIX}dato={d}/data.parquet")
        print("Siste bildato",d,"lagret",obj["LastModified"])
    else:
        from scripts import oil_flow_collector as oil
        times=sorted(set(row["collected_at"] for row in oil.read_history(oil.s3_client())))
        print("Siste sju oljemålinger UTC:",[t[:16] for t in times[-7:]])
except Exception as e:
    print("S3-kontroll",sys.argv[1],type(e).__name__)
PY
done
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
git show c8b6dca10159db1ccc9843e050b4189ddb7b6898:deploy/pi/stasjon-fulltest.py > "$tmp"
.venv-render/bin/python "$tmp"
