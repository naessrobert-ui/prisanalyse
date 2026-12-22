#!/bin/bash
set -euo pipefail
umask 077
cd "$HOME/projects/prisanalyse-pi-test"
cfg="$HOME/.cloudflared/robert.yml"
dir="$HOME/.local/state/bergen-preview"
mkdir -p "$dir"
tmp=$(mktemp -d "$dir/run.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
.venv/bin/python - "$tmp" "$cfg" <<'PY'
import sys, json, re, yaml, httpx
from pathlib import Path
out, cfg = map(Path,sys.argv[1:])
conf=yaml.safe_load(cfg.read_text())
assert conf['tunnel']=='c6d700d3-e39e-4ad4-b051-ffe52ff2f251'
assert conf['ingress']==[dict(hostname='test.blirdetfint.no',service='hello_world'),dict(service='http_status:404')], 'Uventet tunneloppsett. Ingen endring.'
conf['ingress'][0]['service']='http://127.0.0.1:8801'
(out/'next.yml').write_text(yaml.safe_dump(conf))
site=out/'site'
site.mkdir()
with httpx.Client(base_url='http://127.0.0.1:8800',headers={'Host':'blirdetfint.no'},trust_env=False,timeout=60) as c:
    def fetch(path,kind,dest=None):
        r=c.get(path)
        r.raise_for_status()
        assert r.headers['content-type'].startswith(kind),path
        target=site/(dest or path.lstrip('/'))
        target.parent.mkdir(parents=True,exist_ok=True)
        target.write_bytes(r.content)
        return r
    page=fetch('/','text/html','index.html')
    assert '/ver/api/varsel/' in page.text and 'bergen' in page.text.lower()
    d=fetch('/ver/api/varsel/bergen','application/json').json()
    hours=d.get('detail_hours') or d.get('hours') or []
    assert any(h.get('temp') is not None for h in hours), 'Mangler temperatur'
    print('Bergen:',len(hours),'timer')
    for path,kind in [('/static/js/mine_steder.js',''),('/ver/api/farevarsel/bergen','application/json'),('/ver/api/radar/bergen.gif','image/gif')]:
        try: fetch(path,kind)
        except (httpx.HTTPError,AssertionError): print('Utelatt:',path)
    for sym in {h.get('symbol') for h in hours}:
        if isinstance(sym,str) and re.fullmatch('[a-zA-Z0-9_-]+',sym):
            try: fetch('/static/ver/ikoner/'+sym+'.svg','image/svg+xml')
            except (httpx.HTTPError,AssertionError): pass
(site/'robots.txt').write_text('User-agent: *\\nDisallow: /\\n')
(site/'pi-test.txt').write_text('Bergen fra Raspberry Pi')
PY
cloudflared tunnel --config "$tmp/next.yml" ingress validate
test ! -e "$dir/original.yml"
test ! -e "$dir/site"
if ss -lntH "sport = :8801" | grep -q .; then echo "Port 8801 opptatt"; exit 1; fi
cp "$cfg" "$dir/original.yml"
mv "$tmp/site" "$dir/site"
cat > "$dir/serve.py" <<'PY'
from http.server import ThreadingHTTPServer,SimpleHTTPRequestHandler
class Preview(SimpleHTTPRequestHandler):
    def list_directory(self,path):
        self.send_error(404)
    def end_headers(self):
        self.send_header('X-Robots-Tag','noindex, nofollow')
        self.send_header('Cache-Control','no-store')
        super().end_headers()
    def guess_type(self,path):
        if path.endswith('/bergen'): return 'application/json'
        return super().guess_type(path)
ThreadingHTTPServer(('127.0.0.1',8801),Preview).serve_forever()
PY
rollback() {
  cp "$dir/original.yml" "$cfg"
  systemctl --user restart cloudflared-robert.service || true
  systemctl --user stop bergen-preview.service || true
  mv "$dir/site" "$tmp/site"
  mv "$dir/original.yml" "$tmp/original.yml"
  echo 'Tidligere tunneloppsett gjenopprettet'
}
trap rollback ERR
systemd-run --user --unit=bergen-preview --collect --working-directory="$dir/site" /usr/bin/python3 "$dir/serve.py"
sleep 2
curl -fsS http://127.0.0.1:8801/pi-test.txt | grep -F 'Bergen fra Raspberry Pi'
cp "$tmp/next.yml" "$cfg"
systemctl --user restart cloudflared-robert.service
curl -fsS --retry 5 --retry-delay 3 --retry-all-errors --max-time 12 --resolve test.blirdetfint.no:443:188.114.96.1 https://test.blirdetfint.no/pi-test.txt | grep -F 'Bergen fra Raspberry Pi'
trap - ERR
echo 'OK: test.blirdetfint.no viser et øyeblikksbilde av Bergen'
