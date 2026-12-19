#!/bin/bash
# Oppdater nedbørskartet og avisens datagrunnlag på Pi-en uten git checkout.
set -euo pipefail
cd "$HOME/projects/prisanalyse-pi-test"
rev=$(git rev-parse --verify "${1:?Mangler versjon}^{commit}")
base=4bab600430aa19b72b24f823993322069ce4e5a6
service=prisanalyse-pi-test.service
files=(scripts/precip_quality.py scripts/precip_view.py scripts/klima_norge.py scripts/vaer_redaksjon.py templates/ver/nedbor.html)
work=$(mktemp -d "$HOME/nedbor-backup-XXXXXXXX")
echo "Sikkerhetskopi i $work"
mkdir -p "$work/ny" "$work/for"
git archive "$rev" -- "${files[@]}" | tar -x -C "$work/ny"
changed=()
for file in "${files[@]}"; do
  if [[ -L "$file" ]]; then echo "Stopper ved symbolsk lenke $file"; exit 1; fi
  if cmp -s "$file" "$work/ny/$file"; then continue; fi
  if git cat-file -e "$base:$file" 2>/dev/null; then
    [[ -f "$file" && "$(git hash-object "$file")" == "$(git rev-parse "$base:$file")" ]] ||
      { echo "Stopper for å bevare lokale endringer i $file"; exit 1; }
    cp -p --parents "$file" "$work/for"
  elif [[ -e "$file" ]]; then
    echo "Stopper for å bevare $file"; exit 1
  fi
  changed+=("$file")
done
.venv/bin/python - "$work/ny" <<'PY'
import sys, py_compile
from pathlib import Path
from datetime import datetime, timezone
from jinja2 import Environment
root = Path(sys.argv[1])
for f in (root / 'scripts').glob('*.py'):
    py_compile.compile(str(f), doraise=True)
Environment().from_string((root / 'templates/ver/nedbor.html').read_text(encoding='utf8'))
import scripts
scripts.__path__ = [str(root / "scripts"), *scripts.__path__]
from scripts import precip_view, precip_quality, klima_norge, vaer_redaksjon
now = datetime.now(timezone.utc)
coords = {i: (59.34, 7.7 + i * 0.05) for i in range(4)}
series = {i: {now: v} for i, v in enumerate([56., 1., 0.4, 0.7])}
assert set(precip_quality.assess(series, coords, hourly=True)) == {0}
assert klima_norge.regntopp([dict(value=109, quality_note='test')], now) is None
PY
check() {
  curl -fsS --max-time 8 -H 'Host: blirdetfint.no' http://127.0.0.1:8803/nedbor -o "$work/kart.html" &&
    grep -q 'id="review-title"' "$work/kart.html" &&
    curl -fsS --max-time 12 -H 'Host: blirdetfint.no' http://127.0.0.1:8803/avis -o "$work/avis.html" &&
    grep -q 'id="quiz"' "$work/avis.html" &&
    curl -fsS --max-time 25 -H 'Host: blirdetfint.no' 'http://127.0.0.1:8803/nedbor-data?county=Telemark&mode=last24h&date=' -o "$work/data.json" &&
    .venv/bin/python - "$work/data.json" <<'PY'
import sys,json
with open(sys.argv[1]) as f:
    rows = json.load(f)
assert rows and all('quality_note' in r and 'value' in r for r in rows)
print("Telemark:", len(rows), "stasjoner,", sum(bool(r["quality_note"]) for r in rows), "usikre målinger.")
PY
}
if (( ! ${#changed[@]} )) && check; then echo 'Kontrollen er allerede aktiv.'; exit 0; fi
installed=()
rollback() {
  trap - ERR INT TERM
  set +e
  echo "Kontrollen feilet. Tilbakestiller fra $work/for"
  for file in "${installed[@]}"; do
    if cmp -s "$file" "$work/ny/$file"; then
      if [[ -f "$work/for/$file" ]]; then cp -p "$work/for/$file" "$file"; else rm -f -- "$file"; fi
    fi
  done
  systemctl --user restart "$service"
  exit 1
}
trap rollback ERR INT TERM
for file in "${changed[@]}"; do
  if [[ -e "$work/for/$file" ]]; then
    cmp -s "$file" "$work/for/$file" || rollback
  elif [[ -e "$file" ]]; then rollback; fi
  tmp=$(mktemp "$file.XXXXXXXX")
  cp -p "$work/ny/$file" "$tmp"
  installed+=("$file")
  mv -f "$tmp" "$file"
done
systemctl --user restart "$service"
for i in {1..24}; do
  sleep 3
  if check 2>"$work/kontroll.log"; then
    trap - ERR INT TERM
    echo "Nedbørskontroll aktiv på Pi-en. Kart, data og væravis svarer."
    exit 0
  fi
  if (( SECONDS > 150 )); then break; fi
done
cat "$work/kontroll.log"
rollback
