#!/bin/bash
set -euo pipefail
cd "$HOME/projects/prisanalyse-pi-test"
rev=$1
svc=prisanalyse-pi-test.service
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git archive "$rev" -- historikk_v2.py test_historikk_v2.py templates/historikk_v2.html | tar -x -C "$tmp"
.venv/bin/python "$tmp/test_historikk_v2.py"
if grep -q 'historikk_v2.history_view' regnskap_routes.py; then
  .venv/bin/python "$tmp/historikk_v2.py"
  echo "Analysekopi oppdatert"
  exit 0
fi
for f in regnskap_routes.py templates/regnskap_hub.html; do
  git diff --quiet a1f6d202 -- "$f" || { echo "Lokal endring i $f. Stopper."; exit 1; }
done
for f in historikk_v2.py templates/historikk_v2.html; do
  [[ ! -e $f ]] || { echo "$f finnes fra før. Stopper."; exit 1; }
done
cp --parents regnskap_routes.py templates/regnskap_hub.html "$tmp/"
.venv/bin/python - "$tmp" <<'PY'
from pathlib import Path
import sys
from jinja2 import Environment
d=Path(sys.argv[1])
r=d/'regnskap_routes.py'
r.write_text(r.read_text()+"""
import historikk_v2
regnskap_bp.add_url_rule('/historikk', 'historikk_v2', historikk_v2.history_view, methods=['GET'])
""")
compile(r.read_text(),str(r),'exec')
h=d/'templates/regnskap_hub.html'
t=h.read_text()
key='<div class="hero-copy">'
assert key in t
t=t.replace(key,key+'\n<p><a href="/regnskap/historikk">Regnskap over tid · vekst, margin og soliditet →</a></p>',1)
Environment().parse(t)
h.write_text(t)
PY
.venv/bin/python "$tmp/historikk_v2.py"
backup=$(mktemp -d "$HOME/regnskap-web-backup-XXXXXXXX")
cp --parents regnskap_routes.py templates/regnskap_hub.html "$backup/"
echo "Sikkerhetskopi: $backup"
rollback(){
 trap - ERR INT TERM
 cp "$backup/regnskap_routes.py" .
 cp "$backup/templates/regnskap_hub.html" templates/
 rm -f historikk_v2.py templates/historikk_v2.html
 systemctl --user restart "$svc"
 echo "Tidligere versjon lagt tilbake"
 exit 1
}
trap rollback ERR INT TERM
for f in historikk_v2.py templates/historikk_v2.html regnskap_routes.py templates/regnskap_hub.html; do cp "$tmp/$f" "$f"; done
systemctl --user restart "$svc"
for i in {1..30}; do
  sleep 3
  code=$(curl -s --max-time 8 -o "$tmp/result" -w '%{http_code}' -H 'Host: prisanalyse.no' http://127.0.0.1:8800/regnskap/historikk) || continue
  if [[ $code == 302 || $code == 303 ]] || { [[ $code == 200 ]] && grep -q 'Regnskap over tid' "$tmp/result"; }; then
    trap - ERR INT TERM
    echo "Nettjenesten svarer ($code). Kontroller etter innlogging på https://prisanalyse.no/regnskap/historikk"
    exit 0
  fi
done
rollback
