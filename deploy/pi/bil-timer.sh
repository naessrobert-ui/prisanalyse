set -eu
umask 077
cd "$HOME/projects/render-jobs"
. "$HOME/projects/kupp_env"
export AWS_REGION S3_BUCKET_NAME
unit=prisanalyse-bil-daglig-aggregat
file="$HOME/.config/prisanalyse-jobs/bil-daglig-aggregat.env"
test -f "$file"
systemctl --user cat "$unit.service" | grep -Fx "EnvironmentFile=$file"
systemctl --user cat "$unit.timer" | grep -Fx 'OnCalendar=*-*-* 04:00:00 UTC'
.venv-render/bin/python - "$file" <<'PY'
import os,sys,pathlib,re,shutil,tempfile
p=pathlib.Path(sys.argv[1])
values={k:os.environ[k] for k in ('AWS_REGION','S3_BUCKET_NAME')}
if not all(re.fullmatch('[A-Za-z0-9.-]+',v) for v in values.values()): sys.exit('Sjekk region og bucket')
if any(l.strip() and not l.strip().startswith('#') and l.partition('=')[0] not in values for l in p.read_text().splitlines()): sys.exit('Egendefinerte innstillinger funnet. Avbrutt.')
shutil.copy2(p,str(p)+'.before-pi')
with tempfile.NamedTemporaryFile(mode='w',dir=p.parent,delete=False) as f:
    for k,v in values.items(): print(k+'='+v,file=f)
os.replace(f.name,p)
PY
systemd-run --user --wait --pipe --collect --working-directory="$PWD" -p "EnvironmentFile=$file" -p Environment=TZ=UTC "$PWD/.venv-render/bin/python" -c 'from scripts import bygg_daglig_aggregat as b; print("Siste aggregat via systemd:", max(b.list_eksisterende_aggregat_dager(b._s3_client())))'
systemctl --user enable --now "$unit.timer"
systemctl --user list-timers --all --no-pager --full "$unit.timer"
