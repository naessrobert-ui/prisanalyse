#!/bin/bash
set -euo pipefail
cd "$HOME/projects/prisanalyse-pi-test"
rev=$1
service=prisanalyse-pi-test.service
files=(scripts/klima_norge.py templates/ver/{vaeravis,avisfoto,aviskart}.html)
for f in "${files[@]}"; do
  if git cat-file -e "c606d5ba:$f" 2>/dev/null; then
    git diff --quiet c606d5ba -- "$f" || { echo "Lokal endring i $f. Stopper."; exit 1; }
  elif [[ -e $f ]]; then echo "$f finnes allerede. Stopper."; exit 1; fi
done
backup=$(mktemp -d "$HOME/avis-backup-XXXXXXXX")
echo "Sikkerhetskopi: $backup"
cp --parents "${files[@]:0:2}" "$backup"
mkdir "$backup/test"
git archive "$rev" -- "${files[@]}" | tar -x -C "$backup/test"
.venv/bin/python - "$backup/test" <<'PY'
import sys,py_compile
from jinja2 import Environment, FileSystemLoader
from pathlib import Path
root=Path(sys.argv[1])
py_compile.compile(str(root/'scripts/klima_norge.py'),doraise=True)
e=Environment(loader=FileSystemLoader(root/'templates'))
for t in e.list_templates():e.get_template(t)
PY
rollback(){
 trap - ERR INT TERM
 echo "Tilbakestiller væravisen"
 cp -p "$backup/scripts/klima_norge.py" scripts/
 cp -p "$backup/templates/ver/vaeravis.html" templates/ver/
 rm -f templates/ver/{avisfoto,aviskart}.html
 systemctl --user restart "$service"
 exit 1
}
trap rollback ERR INT TERM
for f in "${files[2]}" "${files[3]}" "${files[0]}" "${files[1]}"; do cp "$backup/test/$f" "$f"; done
systemctl --user restart "$service"
for i in {1..36}; do
 sleep 3
 if curl -fs --max-time 8 -H 'Host: blirdetfint.no' http://127.0.0.1:8803/avis -o "$backup/ny.html" && grep -q 'id="vaerkart"' "$backup/ny.html" && grep -q 'id="quiz"' "$backup/ny.html"; then
 trap - ERR INT TERM
 echo 'Ny væravis OK på Pi-en. Kartet fylles etter neste datainnhenting.'
 exit 0
 fi
done
rollback
