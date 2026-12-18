#!/bin/bash
# Oppdater kun avismalen på en Pi som allerede har kartutgaven fra 18. desember.
set -euo pipefail
cd "$HOME/projects/prisanalyse-pi-test"
rev=$(git rev-parse --verify "${1:?Oppgi versjonen som skal publiseres}^{commit}")
file=templates/ver/vaeravis.html
service=prisanalyse-pi-test.service
old=$(git hash-object "$file")
new=$(git rev-parse "$rev:$file")
if [[ "$old" != "$(git rev-parse "8b0d2b83ff8deaad9a3f6fd4361d3f0c0146cd59:$file")" && "$old" != "$new" ]]; then
  echo "Avissiden har andre endringer. Ingen filer er endret."
  exit 1
fi
backup=$(mktemp -d "$HOME/avis-backup-XXXXXXXX")
echo "Sikkerhetskopi i $backup"
cp -p "$file" "$backup/vaeravis.html"
git show "$rev:$file" > "$backup/ny.html"
.venv/bin/python - "$backup/ny.html" <<'PY'
from pathlib import Path
from jinja2 import Environment, FileSystemLoader
import sys
env = Environment(loader=FileSystemLoader("templates"))
env.from_string(Path(sys.argv[1]).read_text(encoding="utf-8"))
for name in ("ver/avisfoto.html", "ver/aviskart.html"):
    env.get_template(name)
PY
kontroll() {
  curl -fs --max-time 8 -H 'Host: blirdetfint.no' http://127.0.0.1:8803/avis -o "$backup/kontroll.html" &&
    grep -q 'href="#helarsvaer-bergen"' "$backup/kontroll.html" &&
    grep -q 'id="read-helarsvaer-bergen"' "$backup/kontroll.html" &&
    grep -q 'id="vaerkart"' "$backup/kontroll.html" &&
    grep -q 'id="quiz"' "$backup/kontroll.html"
}
if [[ "$old" == "$new" ]] && kontroll; then echo 'Saken ligger allerede ute på Pi-en.'; exit 0; fi
tmp=$(mktemp "$file.XXXXXXXX")
trap 'rm -f -- "$tmp"' EXIT
cp "$backup/ny.html" "$tmp"
chmod --reference="$file" "$tmp"
[[ $(git hash-object "$file") == "$old" ]] || { echo "Malen er endret underveis. Avbryter."; exit 1; }
tilbakestill() {
  trap - ERR INT TERM
  if [[ $(git hash-object "$file") == "$new" && "$old" != "$new" ]]; then
    echo "Kontrollen feilet. Gjenoppretter den forrige avismalen."
    cp -p "$backup/vaeravis.html" "$tmp"
    mv -f "$tmp" "$file"
    systemctl --user restart "$service"
  fi
  exit 1
}
trap tilbakestill ERR INT TERM
mv -f "$tmp" "$file"
if ! kontroll; then
  systemctl --user restart "$service"
  for i in {1..36}; do
    sleep 3
    if kontroll; then break; fi
    if [[ $i == 36 ]]; then tilbakestill; fi
  done
fi
trap - ERR INT TERM
echo 'Helårsvær publisert og kontrollert på Pi-en. https://blirdetfint.no/avis#helarsvaer-bergen'
