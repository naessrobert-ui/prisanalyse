#!/usr/bin/env bash
# Ingen endring av DNS, tjenester eller nettverk.
set -eu
echo "=== Privat tilgang ==="
if tailscale serve status 2>/dev/null | grep -q ':9443 .*tailnet only'; then
  echo "9443: privat Serve registrert"
else
  echo "9443: privat tilgang ikke bekreftet"
fi
echo "=== Værdomene på Pi ==="
python3 - <<'PY'
from urllib.request import Request,build_opener,ProxyHandler,HTTPRedirectHandler
from urllib.error import HTTPError
import re,html,json
class Local(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None
client=build_opener(ProxyHandler({}), Local())
for path in ('/','/oversikt','/varsel/bergen','/robots.txt','/sitemap.xml'):
    try:
        req=Request('http://127.0.0.1:8800'+path,headers={'Host':'blirdetfint.no','Accept':'text/html'})
        with client.open(req,timeout=45) as r:
            data=r.read(2000000).decode('utf-8','replace')
            title=re.search(r'<title[^>]*>(.*?)</title>',data,re.S|re.I)
            print(path,r.status,len(data),'tegn',(' '.join(html.unescape(title.group(1)).split())[:90] if title else ''))
    except HTTPError as e:
        print(path,'HTTP',e.code)
    except Exception as e:
        print(path,type(e).__name__)
print('=== Offentlig DNS ===')
for name,kind in [('blirdetfint.no','NS'),('blirdetfint.no','DS'),('test.blirdetfint.no','A'),('test.blirdetfint.no','AAAA'),('test.blirdetfint.no','CNAME')]:
    try:
        with client.open('https://dns.google/resolve?name='+name+'&type='+kind,timeout=8) as r:
            result=json.load(r)
        records=result.get('Answer',[])
        print(name,kind,'DNS-status',result.get('Status'),[a['data'] for a in records] if kind=='NS' else len(records))
    except Exception as e:
        print(name,kind,type(e).__name__)
PY
echo "=== Tunnelprogram ==="
if command -v cloudflared >/dev/null; then cloudflared --version; else echo "Ikke installert"; fi
