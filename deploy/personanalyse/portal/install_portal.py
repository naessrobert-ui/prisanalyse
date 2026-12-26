"""Separate test portal installation. No writes to PostgreSQL; legacy /skatt/ unchanged."""
from pathlib import Path
import argparse, os, subprocess as sp, sys, tempfile,time,hashlib
from jinja2 import Environment
SRC=Path(__file__).resolve().parent
ROOT=Path.cwd()
UNIT="prisanalyse-pi-test.service"
MARK="from skatt_portal_api import register as register_skatt_portal\nregister_skatt_portal(skatt_bp)"
EXPECTED={"skatt_portal_api.py":"cb1e76b86bb48cc50e825a460b709048f79a1406562622b5761f7ecd06d40b8e","skatt_portal.html":"6fd7a8ef69a86128dcf411e1c53b104c709d566320e3f12dc4047e437fa943f3","search_table.py":"1062511d623e1564c97c38f8abb59eab24e55b803c48cba4e50b229c83bc3eff","nhh_matching.py":"4e810d2e2a4d79e484a3f5b9ecd747ae02f1aabbc20aab4ba6ce2ad748c9eaf0","storting_2025_2029.json":"44974fae5b0cca0248a2fc9a371b34067375d38943f9eac7be319133bedfb9eb"}

def plan():
    route=ROOT/"skatt_routes.py"
    html=ROOT/"templates/skatt_portal.html"
    src=route.read_text()
    if "register_norges_eiere_2025(skatt_bp)" not in src or not (ROOT/"templates/skatt.html").is_file():raise RuntimeError("Feil prosjekt eller mangler ny eiermodul")
    if MARK not in src:
        if "register_skatt_portal" in src:raise RuntimeError("Ufullstendig tidligere installasjon")
        src+="\n"+MARK+"\n"
    py=(SRC/"skatt_portal_api.py").read_bytes()
    search=(SRC/"search_table.py").read_bytes()
    matching=(SRC/"nhh_matching.py").read_bytes()
    wage=(SRC/"portal_wage.py").read_bytes()
    template=(SRC/"skatt_portal.html").read_bytes()
    roster=(SRC/"storting_2025_2029.json").read_bytes()
    Environment().parse(template.decode())
    compile(src,str(route),"exec");compile(py,"skatt_portal_api.py","exec");compile(search,"search_table.py","exec");compile(matching,"nhh_matching.py","exec");compile(wage,"portal_wage.py","exec")
    files={route:src.encode(),html:template,ROOT/"skatt_portal_api.py":py,ROOT/"storting_2025_2029.json":roster,ROOT/"search_table.py":search,ROOT/"nhh_matching.py":matching,ROOT/"portal_wage.py":wage}
    for path,data in files.items():
        if path.name=="portal_wage.py" and path.exists() and path.read_bytes()!=data:raise RuntimeError("En annen portal_wage.py finnes allerede.")
        if path.name in EXPECTED and path.exists():
            oldhash=hashlib.sha256(path.read_bytes()).hexdigest()
            if oldhash not in (EXPECTED[path.name],hashlib.sha256(data).hexdigest()):
                raise RuntimeError("Testportalen er endret siden forrige versjon: "+path.name+". Avbrutt.")
    return files

def ctl(*args,check=True):return sp.run(["systemctl","--user",*args,UNIT],check=check)

def env():
    pid=sp.check_output(["systemctl","--user","show",UNIT,"-p","MainPID","--value"],text=True).strip()
    if not pid.isdigit() or int(pid)<=0:raise RuntimeError("Webtjenesten kjører ikke")
    return {**os.environ,**dict(x.split("=",1) for x in Path("/proc",pid,"environ").read_bytes().decode().split("\0") if "=" in x)}

def probe():
    # Real read-only source checks, but only summary/coverage output, no person's values.
    code=r"""
import sys
sys.path.insert(0,sys.argv[1])
import skatt_portal_api as m
from flask import Flask,Blueprint
app=Flask('portal-test',template_folder=sys.argv[1])
bp=Blueprint('skatt',__name__,url_prefix='/skatt')
m.register(bp);app.register_blueprint(bp)
client=app.test_client()
def ok(url,json=None):
    r=client.get(url) if json is None else client.post(url,json=json)
    if r.status_code!=200:raise RuntimeError(f'{url.split("?")[0]}: HTTP {r.status_code}')
    return r
assert b'portal' in ok('/skatt/portal').data.lower()
a=ok('/skatt/api/portal/sok?q=kjell%20inge%20r%C3%B8kke').json
print('Personsøk: ',len(a['hits']),'treff (Røkke-kontroll)')
if not a['hits']:raise RuntimeError('Personsøk ga ingen treff')
for hit in a['hits'][:3]:
    from urllib.parse import urlencode
    u='/skatt/api/portal/person?'+urlencode({k:hit[k] for k in ('kind','id','birth')})
    detail=ok(u).json
    print('Personvisning:',hit['kind'],len(detail['tax_history']),'skatterader,',len(detail['holdings']),'eierposter')
# Check real NHH search across all pages, including numeric sort and stable total.
from urllib.parse import urlencode
def table(q,sort,direction,page=0):
    return ok("/skatt/api/portal/sok?"+urlencode({"q":q,"sort":sort,"dir":direction,"page":page})).json
def ordered(rows,key,reverse):
    values=[r[key] for r in rows if r[key] is not None]
    assert values==sorted(values,reverse=reverse), "Sortering avviker"
    assert all(r[key] is None for r in rows[len(values):]), "Ukjente verdier må ligge sist"
rank=table("nhh","share_value","desc")
wages=table("nhh","wage","desc")
assert rank["total"]>0 and rank["total"]==wages["total"]
ordered(rank["hits"],"share_value",True);ordered(wages["hits"],"wage",True)
assert 0<wages["wage_count"]<=wages["total"]
print("Lønnsdekning NHH:",wages["wage_count"],"av",wages["total"])
candidate=next((r for r in wages["hits"] if r["wage_method"] in ("calculated","uncertain")),None)
if candidate:
    d=ok("/skatt/api/portal/person?"+urlencode({k:candidate[k] for k in ("kind","id","birth") if candidate[k] is not None})).json
    assert d["metrics"]["wage"]==candidate["wage"],"Lønn i tabell og profil avviker"
    print("Nytt lønnsestimat kontrollert i både tabell og profil")
if rank["more"]:
    second=table("nhh","share_value","desc",1)
    assert second["total"]==rank["total"] and second["page"]==1
    assert not ({(r["id"],r["birth"]) for r in rank["hits"]}&{(r["id"],r["birth"]) for r in second["hits"]})
    ordered(rank["hits"]+second["hits"],"share_value",True)
print("NHH:",rank["total"],"treff totalt, sortert aksjeverdi og estimert lønn (hele søkeutvalget)")
with m.db() as c:
    m.start(c)
    aliases=m.nhh_matching.load(c,m)
    oldkeys=m.search_table.search_keys(c,m,["nhh"])
    visible,lookup=m.nhh_matching.canonical_keys(oldkeys,aliases)
    assert aliases and len(visible)<len(oldkeys),"Ingen sikre NHH-dubletter identifisert"
    assert rank["total"]==len(visible),"Antall avviker fra kanoniske grupper"
    print("NHH-navnevarianter:",len(oldkeys),"rader før,",len(visible),"grupper etter.",len(oldkeys)-len(visible),"ekstra rader fjernet fra visningen.")
    aa,bb=next(iter(aliases.items()))
    prof=m.person(c,"group",bb[0],bb[1])
    assert prof["occupations"] and "navnevariant" in prof["match_note"]
    print("Sammenslått NHH-profil kontrollert; opprinnelige kilder beholdt")
rema=table("rema 1000","income","desc")
assert rema["total"]>0
ordered(rema["hits"],"income",True)
print("REMA-søk:",rema["total"],"treff totalt, sortert inntekt. Lønnsdekning:",rema["wage_count"],"av",rema["total"])
rformue=table("nhh","real_wealth","desc")
assert rformue["total"]==rank["total"]
ordered(rformue["hits"],"real_wealth",True)
# Compare calculation with the existing rikekart formula on identical owner IDs.
ids=[int(r["owner_id"]) for r in rformue["hits"] if r["owner_id"] and r["real_wealth"] is not None]
with m.db() as c:
    m.start(c)
    old=c.execute("SELECT id,CASE WHEN wealth IS NOT NULL THEN wealth+coalesce(gain,0) ELSE val END AS formue FROM eierskap.person_arsdata_2025 WHERE id=ANY(%s)",(ids,)).fetchall()
    by={str(r["id"]):r["formue"] for r in old}
    checks=[abs(float(by[r["owner_id"]])-r["real_wealth"])<=1 for r in rformue["hits"] if r["owner_id"] in by and by[r["owner_id"]] is not None and r["real_wealth"] is not None]
    assert checks and all(checks),"Formuesanslag avviker fra rikekartet"
print("Reell formue: sortering og eksisterende rikekartformel bekreftet for",len(checks),"eierkandidater")
# Validate occupation fallback on a real unlinked REMA row without emitting its identity.
with m.db() as c:
    m.start(c)
    remo=c.execute("SELECT navn_sok,fodselsaar FROM skatt.yrkesoek_2025 WHERE yrke='Kjøpmann REMA 1000' AND NOT coalesce(koblet,false) AND fodselsaar IS NOT NULL LIMIT 1").fetchone()
    if remo:
        d=m.person(c,'occupation',remo['navn_sok'],remo['fodselsaar'])
        print('Yrkesprofil uten skatteindeks:',len(d['occupations']),'yrkesoppføringer')
st=ok('/skatt/api/portal/storting').json
assert len(st['rows'])==169
print('Stortinget:',len(st['rows']),'representanter;',sum(x['reg_interest'] for x in st['rows']),'med §9 ved årsskiftet')
try:
    tree=ok('/skatt/api/portal/eiertre',{'org':'930217638','after':'','kurs':'2025'}).json
except RuntimeError as e:
    if "HTTP 503" not in str(e):raise
    print("Eiertre: midlertidig 503, prøver én gang til")
    tree=ok('/skatt/api/portal/eiertre',{'org':'930217638','after':'','kurs':'2025'}).json
print('Eiertre: UMA AS,',len(tree['children']),'direkte underposter')
assert tree['children']
assert client.post('/skatt/api/portal/eiertre',json={'org':'invalid'}).status_code==400
print('Alle API-kontroller OK.')
"""
    sp.run([sys.executable,"-c",code,str(SRC)],cwd=ROOT,env=env(),check=True,timeout=180)

def http_status(path,post=None):
    args=["curl","-s","-o","/dev/null","-w","%{http_code}","--max-time","6"]
    if post:args+=["-H","Content-Type: application/json","-d",post]
    return sp.run(args+["http://127.0.0.1:8800"+path],capture_output=True).stdout

def auth_check():
    # Non-authenticated local access must be denied, not expose personal data.
    paths=[("/skatt/",None),("/skatt/portal",None),("/skatt/api/portal/sok?q=astrup",None),
           ("/skatt/api/portal/person?kind=owner&id=1&birth=1978",None),("/skatt/api/portal/storting",None),
           ("/skatt/api/portal/eiertre",'{"org":"930217638","after":"","kurs":"2025"}')]
    for path,post in paths:
        code=http_status(path,post)
        if code not in (b"302",b"303",b"401",b"403"):raise RuntimeError("Tilgangskontroll ikke bekreftet: "+path.partition("?")[0]+" "+code.decode())

def put(path,data):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:f.write(data)
    os.chmod(f.name,path.stat().st_mode&0o777 if path.exists() else 0o600)
    os.replace(f.name,path)

def apply(files):
    ctl("is-active","--quiet")
    old={p:p.read_bytes() if p.exists() else None for p in files}
    if all(old[p]==data for p,data in files.items()):print("Testportalen er allerede installert.");return
    state=Path.home()/".local/state";state.mkdir(parents=True,exist_ok=True)
    backup=Path(tempfile.mkdtemp(prefix="skatt-portal-",dir=state))
    for p,data in old.items():
        if data is not None:(backup/p.name).write_bytes(data)
    print("Sikkerhetskopi:",backup,flush=True)
    if any((p.read_bytes() if p.exists() else None)!=data for p,data in old.items()):raise RuntimeError("Filer endret under kontroll")
    # Fingerprint legacy template. It must not be written.
    legacy=ROOT/"templates/skatt.html";legacy_before=legacy.read_bytes()
    try:
        for p,data in files.items():put(p,data)
        sp.run([sys.executable,"-c","import skatt_routes; from flask import Flask; a=Flask('t');a.register_blueprint(skatt_routes.skatt_bp); r={x.rule for x in a.url_map.iter_rules()}; assert '/skatt/' in r and '/skatt/portal' in r and '/skatt/api/portal/storting' in r"],env=env(),cwd=ROOT,check=True)
        ctl("restart")
        for _ in range(35):
            time.sleep(1)
            if http_status("/skatt/portal") in (b"302",b"303",b"401",b"403"):break
        else:raise RuntimeError("Testportalen svarer ikke med tilgangskontroll.")
        auth_check()
        ctl("is-active","--quiet")
        if legacy.read_bytes()!=legacy_before:raise RuntimeError("Den eksisterende skattesiden ble endret av en annen prosess.")
    except BaseException:
        for p,data in old.items():
            if data is None:p.unlink(missing_ok=True)
            else:put(p,data)
        ctl("restart",check=False);raise
    print("Testportal installert: https://prisanalyse.no/skatt/portal")
    print("Uinnlogget tilgang avvist for alle nye ruter. Eksisterende skattesidemal er uendret.")

def main():
    p=argparse.ArgumentParser(description=__doc__)
    a=p.add_mutually_exclusive_group(required=True);a.add_argument("--check",action="store_true");a.add_argument("--apply",action="store_true")
    args=p.parse_args()
    files=plan()
    probe()
    if args.check:print("Kontroll OK. Ingen filer, data eller tjenester endret.")
    else:apply(files)
if __name__=="__main__":main()
