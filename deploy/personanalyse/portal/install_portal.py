"""Separate test portal installation. No writes to PostgreSQL; legacy /skatt/ unchanged."""
from pathlib import Path
import argparse, os, subprocess as sp, sys, tempfile,time,hashlib
from jinja2 import Environment, FileSystemLoader
SRC=Path(__file__).resolve().parent
ROOT=Path.cwd()
UNIT="prisanalyse-pi-test.service"
MARK="from skatt_portal_api import register as register_skatt_portal\nregister_skatt_portal(skatt_bp)"
EXPECTED={"nhh_matching.py":["4e810d2e2a4d79e484a3f5b9ecd747ae02f1aabbc20aab4ba6ce2ad748c9eaf0"],"portal_wage.py":["b60615aa64f092c660d976bbeee0a5845b1abd43314c99f0e17de7635cc851d4"],"search_table.py":["eadd740744f27894e267cbe7dfb5ca954e2a4aa4fc40c3daad2a6094c585829a","1062511d623e1564c97c38f8abb59eab24e55b803c48cba4e50b229c83bc3eff"],"skatt_portal.html":["d771931cf45b232c5f9d9b080c887981a86f78937ff30c6fcae4e83a0a2f54d1","6fd7a8ef69a86128dcf411e1c53b104c709d566320e3f12dc4047e437fa943f3"],"skatt_portal_api.py":["824a9d51e315f2d369532e4a2d8ab3fdedbadfc28825a01141503f29fd175059","cb1e76b86bb48cc50e825a460b709048f79a1406562622b5761f7ecd06d40b8e"],"storting_2025_2029.json":["44974fae5b0cca0248a2fc9a371b34067375d38943f9eac7be319133bedfb9eb"]}

EXPECTED.setdefault('skatt_portal.html',[]).append('3536bda02b2c6ba6a21d41352878e05f581880c2b94840e52af2dfcac02ea778')
EXPECTED.setdefault('skatt_portal_api.py',[]).append('aada2f740dbad45eb945ec334e2b97a39c4b3570f22f047a2e13a31896758cf1')
EXPECTED.setdefault('search_table.py',[]).append('eadd740744f27894e267cbe7dfb5ca954e2a4aa4fc40c3daad2a6094c585829a')
EXPECTED.setdefault('portal_advanced.html',[]).append('2ebf303a62228416ddee31aa9f2d8b57bf14c6d8581799e5725d63a232c5c472')

EXPECTED.setdefault('portal_advanced.html',[]).append('faed105bf4660d94e03a2c9c1f07ff3a4d3d0bc02ac01a92e72a8b3a6fa6feb7')

EXPECTED.setdefault('portal_advanced_rank.py',[]).append('18796c7431ba51ef58b8cd5170058fe74188bf9bbcb325c23f939cb211f0a7bf')

EXPECTED.setdefault('portal_advanced.html',[]).append('80fab1dca3c46c01599ce11858cba2c45fecf31b0d768530ba25b43f76db7b00')

EXPECTED.setdefault('portal_advanced_rank.py',[]).append('8696770d06c37bbff2ab92582913c1710a45fed67d77f5012e3a2fafdf40e588')

EXPECTED.setdefault('portal_advanced.html',[]).append('9825b343eb7c58165a22e0e99d3eec1ce84b33941acce382bd8099d0b569ed06')

EXPECTED.setdefault('portal_advanced_rank.py',[]).append('8da5d5e1d9e6ff38609d22c59cbe9b8fb32a71bc13a4c9394a296245b1306ff6')

EXPECTED.setdefault('skatt_portal.html',[]).append('2f881b8c271729f92ecaedff8f5f59e9d8f5290dbf01573f60db25e3a5e4a9fa')
EXPECTED.setdefault('skatt_portal_api.py',[]).append('88d985fcf0bd93dfe00f9819e76a2944de41bdb407fedb8fc5735d95bfa0ca3a')
EXPECTED.setdefault('portal_advanced.html',[]).append('9b27e013c1e77f17caa33b70a23f493a894442db1d83c0554f1087175ea39dd3')
EXPECTED.setdefault('portal_advanced_rank.py',[]).append('9d360293d3aab449e575fe428f88a2f81acb891a3119070c82d125c2db2e7260')

EXPECTED.setdefault('skatt_portal.html',[]).append('608456b93de1dfda02ec2b46f536ad7beaceda7e9c08eb6b94bd2e24733d00ca')

EXPECTED.setdefault('skatt_portal.html',[]).append('67fbc73ebc8cafb18a70a6b104384ff6fefee4420b1c4e70b48734c305c02039')
EXPECTED.setdefault('skatt_portal_api.py',[]).append('bcb7ee5289ded25f4de73b9cfda3e0c1f87a56f7839225a51e041cd40b52116d')

EXPECTED.setdefault('portal_tax_select.py',[]).append('6800e136271ba1c39d5e89428c7510d0913ece15b200ebbf976cf577acea7240')
EXPECTED.setdefault('portal_tax_select.html',[]).append('101499c025e25d026fbe962a9f27caab5a43750484dd7661c075a2922d4e7414')

EXPECTED.setdefault('portal_tax_select.py',[]).append('7c00ab1462259fe763620f122a6eabbde7181fce86cc314dd5f0e254c1f94497')
EXPECTED.setdefault('portal_tax_select.html',[]).append('11f6310d42c7104abb6b8b1ec64140cfed3510cc59052844fa773a8f4c7a6eb9')

STAT_FILES=('portal_kommune.html','portal_company_stats.py','portal_company_stats.html','portal_owner_stats.py','portal_owner_stats.html','portal_tax_select.py','portal_tax_select.html')

def plan():
    if not (ROOT/"static/geo/Kommuner-S.geojson").is_file():raise RuntimeError("Mangler eksisterende kommunekart.")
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
    advanced=(SRC/"portal_advanced.html").read_bytes()
    advanced_rank=(SRC/"portal_advanced_rank.py").read_bytes()
    compile(advanced_rank,"portal_advanced_rank.py","exec")
    company_html=(SRC/"portal_companies.html").read_bytes()
    company_py=(SRC/"portal_companies.py").read_bytes()
    jinja=Environment(loader=FileSystemLoader(SRC))
    for fname in ("skatt_portal.html","portal_kommune.html","portal_advanced.html","portal_companies.html","portal_company_stats.html","portal_owner_stats.html"):
        jinja.get_template(fname)
    jinja.get_template("skatt_portal.html").render()
    compile(company_py,"portal_companies.py","exec")
    compile(src,str(route),"exec");compile(py,"skatt_portal_api.py","exec");compile(search,"search_table.py","exec");compile(matching,"nhh_matching.py","exec");compile(wage,"portal_wage.py","exec")
    files={route:src.encode(),html:template,ROOT/"skatt_portal_api.py":py,ROOT/"storting_2025_2029.json":roster,ROOT/"search_table.py":search,ROOT/"nhh_matching.py":matching,ROOT/"portal_wage.py":wage,ROOT/"portal_companies.py":company_py,ROOT/"templates/portal_companies.html":company_html,ROOT/"templates/portal_advanced.html":advanced,ROOT/"portal_advanced_rank.py":advanced_rank}
    for fname in STAT_FILES:
        data=(SRC/fname).read_bytes()
        if fname.endswith(".py"):
            compile(data,fname,"exec")
            path=ROOT/fname
        else:
            path=ROOT/"templates"/fname
        files[path]=data
    for path,data in files.items():
        if path.name in ("portal_companies.py","portal_companies.html",*STAT_FILES) and path.name not in EXPECTED and path.exists() and path.read_bytes()!=data:raise RuntimeError("En annen "+path.name+" finnes allerede.")
        if path.name in EXPECTED and path.exists():
            oldhash=hashlib.sha256(path.read_bytes()).hexdigest()
            if oldhash not in (*EXPECTED[path.name],hashlib.sha256(data).hexdigest()):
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
m.register(bp)
from norges_eiere_2025 import register as register_norges_eiere_2025
register_norges_eiere_2025(bp)
app.register_blueprint(bp)
client=app.test_client()
def ok(url,json=None):
    r=client.get(url) if json is None else client.post(url,json=json)
    if r.status_code!=200:raise RuntimeError(f'{url.split("?")[0]}: HTTP {r.status_code}')
    return r
page=ok('/skatt/portal').data
assert b'id="avansert"' in page and b'id="bedrifter"' in page and b'id="bedrift"' in page
assert b'PortalAdvanced.show' in page and b'PortalCompanies.show' in page
assert b'id="kommune"' in page and b'PortalKommune.show' in page
assert b'id="bedriftskart"' in page and b'id="eierstatistikk"' in page
assert b'portalCompanyStats.show' in page and b'PortalOwnerStats.show' in page
assert b'id="skatteutvalg"' in page and b'PortalTaxSelect.show' in page
print("Portal: person- og bedriftssøk samt begge nye statistikksider er rendret")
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

gap=table("nhh","wealth_gap","desc")
pct=table("nhh","wealth_gap_pct","asc")
assert gap["total"]==rank["total"]==pct["total"]
ordered(gap["hits"],"wealth_gap",True);ordered(pct["hits"],"wealth_gap_pct",False)
for row in gap["hits"]+pct["hits"]:
    if row["wealth_gap"] is not None:
        assert row["wealth_gap"]==row["real_wealth"]-row["wealth"]
        if row["wealth"]>0:assert abs(row["wealth_gap_pct"]-100*row["wealth_gap"]/row["wealth"])<0.000001
        else:assert row["wealth_gap_pct"] is None
filtered=ok("/skatt/api/portal/sok?"+urlencode({"q":"nhh","sort":"wealth_gap","dir":"desc","gap_min":0})).json
assert all(row["wealth_gap"] is not None and row["wealth_gap"]>=0 for row in filtered["hits"])
g=next((r for r in gap["hits"] if r["wealth_gap"] is not None),None)
if g:
    d=ok("/skatt/api/portal/person?"+urlencode({k:g[k] for k in ("kind","id","birth") if g[k] is not None})).json
    assert d["metrics"]["wealth_gap"]==g["wealth_gap"],"Formuesavvik avviker mellom tabell og profil"
print("Formuesavvik: kr/prosent, sortering og filter OK.",gap["gap_count"],"av",gap["total"],"NHH-treff med sammenlignbart grunnlag")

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
payload={'sort':'formue','term':'kjell inge røkke','page':0,'minimum':0,'areas':True,'kurs':'2025'}
advanced=ok('/skatt/api/portal/avansert',payload).json
assert isinstance(advanced['rows'],list) and advanced['areas']['counties']
overview=ok('/skatt/api/portal/avansert',{**payload,'oversikt':True}).json
assert overview['antall']>=len(advanced['rows']) and 'steder' in overview
oldoverview=ok('/skatt/api/norges-eiere-2025',{**payload,'oversikt':True}).json
assert overview['antall']==oldoverview['antall'] and abs(float(overview['belop'])-float(oldoverview['belop']))<=1,"Vanlig rangering må gi samme antall og verdi som før"

print("Avansert personsøk: filtrert rangering, fylkesvalg og geografisk oversikt OK")

# Same full-cohort wage model as the ordinary personsøk.
wage_payload={'sort':'wage','dir':'desc','term':'nhh','page':0,'minimum':0,'kurs':'2025'}
nw=[]
for page_num in range(10):
    part=ok('/skatt/api/portal/avansert',{**wage_payload,'page':page_num}).json
    nw.extend(part['rows'])
    if not part['more']:break
else:raise RuntimeError("NHH-test uventet stor")
known=[float(x['wage']) for x in nw if x['wage'] is not None]
assert known==sorted(known,reverse=True)
assert all(x['wage'] is None for x in nw[len(known):])
assert len(nw)>90 and len(known)>=len(nw)-5,"Lønnsdekning i avansert NHH-søk er fortsatt ufullstendig"
print("Avansert NHH-lønnsdekning:",len(known),"av",len(nw),"med lønn, sortert over hele utvalget")
simple_nhh=[]
for page_num in range(10):
    simple_page=table("nhh","wage","desc",page_num)
    simple_nhh.extend(simple_page["hits"])
    if not simple_page["more"]:break
simple_by={(m.norm(r["id"]),m.birth(r["birth"])):r["wage"] for r in simple_nhh}
matched_wages=[]
for r in nw:
    k=(m.norm(r["n"]),m.birth(r.get("ident")))
    if k in simple_by and simple_by[k] is not None and r["wage"] is not None:
        matched_wages.append(abs(float(r["wage"])-float(simple_by[k]))<=1)
assert len(matched_wages)>80 and sum(matched_wages)>=len(matched_wages)-3
print("NHH samme modell i begge søk:",sum(matched_wages),"av",len(matched_wages),"direkte sammenlignbare navne-/årstreff")

filtered_wages=ok('/skatt/api/portal/avansert',{**wage_payload,'belop_min':1000000}).json
assert all(x['wage'] is not None and float(x['wage'])>=1000000 for x in filtered_wages['rows'])
national_wage=ok('/skatt/api/portal/avansert',{'sort':'wage','dir':'desc','page':0,'minimum':0,'kurs':'2025'}).json
nwages=[float(x['wage']) for x in national_wage['rows'] if x['wage'] is not None]
assert len(nwages)==50 and nwages==sorted(nwages,reverse=True),"Hele registerets lønnsrangering må fungere"
print("Nasjonal lønnsrangering: 50 første treff kontrollert")



# Confirm new ranking, filtering and weighted totals against known real owner samples.
gp={'sort':'gap_pct','dir':'desc','term':'astrup','page':0,'minimum':0,'areas':True,'kurs':'2025'}
for direction in ('asc','desc'):
    data=ok('/skatt/api/portal/avansert',{**gp,'dir':direction}).json
    rows=data['rows'];v=[float(x['gap_pct']) for x in rows if x['gap_pct'] is not None]
    assert v==sorted(v,reverse=direction=='desc')
    assert all(x['gap_pct'] is None for x in rows[len(v):])
    for x in rows:
        if x['gap_pct'] is not None:
            assert float(x['wealth'])>0
            assert abs(float(x['gap_pct'])-100*float(x['gap_kr'])/float(x['wealth']))<1e-5
summary=ok('/skatt/api/portal/avansert',{**gp,'oversikt':True}).json
if summary.get('grunnlag') is not None and float(summary['grunnlag'])>0:
    assert abs(float(summary['belop'])-100*float(summary['avvik'])/float(summary['grunnlag']))<1e-5
filtered=ok('/skatt/api/portal/avansert',{**gp,'belop_min':0}).json
assert all(x['gap_pct'] is not None and float(x['gap_pct'])>=0 for x in filtered['rows'])
national=ok('/skatt/api/portal/avansert',{'sort':'gap_kr','dir':'desc','page':0,'minimum':0,'kurs':'2025'}).json
values=[float(x['gap_kr']) for x in national['rows'] if x['gap_kr'] is not None]
assert values and values==sorted(values,reverse=True),"Nasjonal avviksrangering mangler sammenlignbare tall"
print("Avansert formuesavvik: begge retninger, prosentfilter og vektet total kontrollert.")
print("Nasjonal rangering: ",len(values),"første treff med sammenlignbare kroneavvik")
from decimal import Decimal
totals=ok('/skatt/api/portal/avansert',{'sort':'gap_kr','dir':'desc','page':0,'minimum':0,'kurs':'2025','oversikt':True}).json
assert totals['sammenlignbare']>0
taxable=Decimal(str(totals['grunnlag']));difference=Decimal(str(totals['avvik']))
real=taxable+difference
assert real>0 and taxable>0
assert Decimal(str(totals['skattbar_formue']))==taxable
assert Decimal(str(totals['reell_formue']))==real
assert abs(Decimal(str(totals['avvik_pct']))-100*difference/taxable)<Decimal('0.00001')
assert abs(Decimal(str(totals['skattbar_andel_pct']))-100*taxable/real)<Decimal('0.00001')
print("Formuestotaler:",totals['sammenlignbare'],"treff; skattbar",round(taxable/Decimal(1e9),1),"mrd.; reell",round(real/Decimal(1e9),1),"mrd.; avvik",round(difference/Decimal(1e9),1),"mrd.; mer",round(100*difference/taxable,1),"%; skattbar andel",round(100*taxable/real,1),"%")
# Reproduce the exact filtered view from the user screenshot, not a gap ranking.
filtered_totals=ok('/skatt/api/portal/avansert',{'sort':'formue','dir':'desc','page':0,'minimum':0,'kurs':'2025','oversikt':True,'belop_min':100000000}).json
assert filtered_totals['antall']>=filtered_totals['sammenlignbare']>0
legacy_filtered=ok('/skatt/api/norges-eiere-2025',{'sort':'formue','dir':'desc','page':0,'minimum':0,'kurs':'2025','oversikt':True,'belop_min':100000000}).json
assert filtered_totals['antall']==legacy_filtered['antall'] and abs(Decimal(str(filtered_totals['belop']))-Decimal(str(legacy_filtered['belop'])))<=1

ft=Decimal(str(filtered_totals['skattbar_formue']))
fr=Decimal(str(filtered_totals['reell_formue']))
fd=Decimal(str(filtered_totals['avvik']))
assert fr-ft==fd
if ft>0:assert abs(Decimal(str(filtered_totals['avvik_pct']))-100*fd/ft)<Decimal('0.00001')
if fr>0:assert abs(Decimal(str(filtered_totals['skattbar_andel_pct']))-100*ft/fr)<Decimal('0.00001')
print("Reell formue over 100 mill.:",filtered_totals['antall'],"treff;",filtered_totals['sammenlignbare'],"sammenlignbare. Skattbar",round(ft/Decimal(1e9),1),"mrd.; reell",round(fr/Decimal(1e9),1),"mrd.")



companies=ok('/skatt/api/portal/bedrifter?q=930217638&scope=registry&sort=name&dir=asc&page=0').json
assert any(x['org']=='930217638' for x in companies['hits']) and companies['total']>=1
company=ok('/skatt/api/portal/bedrift?org=930217638&page=0').json
assert company['company']['org']=='930217638' and isinstance(company['owners'],list)
assert company['ranking']['val']==tree['ranking']['val'],"Bedriftsverdi avviker fra eiertreet"
assert company['owners'] and company.get('owner_warning') is None, "Direkte eiere ikke bekreftet: "+str(company.get('owner_warning'))
print("Bedriftssøk: UMA AS, samme modellverdi og",company['owner_total'],"direkte eiergrupper")
child_org=tree['children'][0]['org']
indirect=ok('/skatt/api/portal/bedrift/indirekte?org='+child_org).json
assert isinstance(indirect['paths'],list)
print("Indirekte eiere: oppslag OK,",len(indirect['paths']),"stier med kjent eierandel")
# Aggregate maps: compare actual database cohort, selected area and shared model arithmetic.
from decimal import Decimal
def dd(x): return Decimal(str(x)) if x is not None else None
co=ok('/skatt/api/portal/bedriftsstatistikk').json
assert co['year']==2025 and co['scope']=='selskapsverdi_2025'
assert sum(r['companies'] for r in co['rows'])==co['national']['companies']>0
assert co['national']==co['totals']
with m.db() as db:
    m.start(db)
    assert co['national']['companies']==db.execute("SELECT count(*) AS n FROM eierskap.selskapsverdi_2025").fetchone()['n']
for r in (co['national'],*co['rows']):
    assert all(0<=r[k]<=r['companies'] for k in ('metadata_n','sales_n','ebit_n','value_n','model_n','margin_n'))
    if r['margin_n'] and r['margin_sales']>0:
        assert abs(dd(r['margin'])-100*dd(r['margin_ebit'])/dd(r['margin_sales']))<Decimal('0.01')
bc=ok('/skatt/api/portal/bedriftsstatistikk?county=46&municipality=4601&industry=68').json
bergen=next(r for r in bc['rows'] if r['code']=='4601')
assert bergen['companies']>0
assert all(bc['totals'][k]==bergen[k] for k in bc['totals'])
assert client.get('/skatt/api/portal/bedriftsstatistikk?industry=invalid').status_code==422
print('Bedriftskart:',co['national']['companies'],'selskaper;',len(co['rows']),'geografiske grupper. Bergen/næringsfilter og vektet margin OK.')
ow=ok('/skatt/api/portal/eierstatistikk?scope=owners').json
assert ow['year']==2025 and ow['scope']=='owners'
total=ow['total']
assert total['count']==total['owner_count']>0 and total['n_real_wealth']<=total['count']
assert any(r['key']=='4601' for r in ow['municipalities'])
assert total['n_gap']==total['n_compare_real']==total['n_compare_wealth']>0
assert dd(total['compare_real'])==dd(total['compare_wealth'])+dd(total['gap'])
if dd(total['compare_wealth'])>0:
    assert abs(dd(total['gap_pct'])-100*dd(total['gap'])/dd(total['compare_wealth']))<Decimal('0.00001')
if dd(total['compare_real'])>0:
    assert abs(dd(total['taxable_share_pct'])-100*dd(total['compare_wealth'])/dd(total['compare_real']))<Decimal('0.00001')
for r in (*ow['municipalities'],*ow['counties'],*ow['other'],*(row for rows in ow['postcodes'].values() for row in rows)):
    assert not {'id','n','ident','person','navn','address'} & set(r)
    if r['suppressed']:
        assert r['count'] is None and r['share_value'] is None and r['wealth'] is None
    elif r['count'] is not None:
        assert r['count']==0 or r['count']>=ow['min_cell']
print('Eierkart:',total['count'],'eierkandidater;',len(ow['municipalities']),'kommuner;',total['n_gap'],'sammenlignbar formue. Formuesavvik, dekning og postnummergrupper OK.')
# Skatt: exercise the exact blueprint POST (isolated Flask test client) with real read-only data.
from portal_tax_select import regression_sql
with m.db() as c:
    m.start(c)
    regression_sql(c)
def check_tax(q):
    j=ok('/skatt/api/portal/skatteutvalg',q).json
    s=j['summary']; n=s['antall']
    assert n>0 and 0<=s['betaler_formuesskatt']<=s['n_formuesskatt']<=n
    assert 0<=s['n_sammenlignbar_skatt']<=s['n_formuesskatt']
    assert 0<=s['n_modell']<=s['n_virkelig']<=n
    assert 0<=s['n_utland']<=s['n_land']<=n
    assert sum(r['antall'] for r in j['formuesbånd'])==n
    assert sum(r['antall'] for r in j['aldersbånd'])==n
    assert sum(r['n_formuesskatt'] for r in j['formuesbånd'])==s['n_formuesskatt']
    vals=[dd(r['skatt']) for r in j['rows'] if r['skatt'] is not None]
    assert vals==sorted(vals,reverse=True)
    col='virkelig' if q.get('grunnlag')=='virkelig' else 'formue'
    assert all(r[col] is not None and dd(r[col])>=q['formue_min'] for r in j['rows'])
    if col=='virkelig':
        assert j['virkelig_tilgjengelig'] and s['n_virkelig']==n
    if q['aar']!=2025:
        assert not j['virkelig_tilgjengelig'] and s['n_virkelig']==0
    return n,s['n_virkelig'],s['n_formuesskatt']
for q in (
    {'aar':2025,'grunnlag':'ligning','formue_min':100000000,'sort':'skatt'},
    {'aar':2025,'grunnlag':'virkelig','formue_min':1000000000,'sort':'skatt'},
    {'aar':2024,'grunnlag':'ligning','formue_min':100000000,'sort':'skatt'},
):
    print('Skatt:',q['aar'],q['grunnlag'], 'treff / virkelig formue / formuesskattanslag:',check_tax(q))
assert client.post('/skatt/api/portal/skatteutvalg',json={'aar':2024,'grunnlag':'virkelig'}).status_code==400
# Exact cohort reviewed with Robert, verify nonempty country coverage and sorted output.
a=ok('/skatt/api/portal/skatteutvalg',{'aar':2025,'grunnlag':'ligning','formue_min':0,'formue_max':0,'inntekt_min':100000001,'sort':'bosted','dir':'asc'}).json
assert a['summary']['antall']>0 and a['summary']['n_land']>0
codes=[r['country'] for r in a['rows'] if r['country'] is not None]
assert codes==sorted(codes) and all(r['country'] is None for r in a['rows'][len(codes):])
print('Skatt nullformue / inntekt over 100 mill.:',a['summary']['antall'],'treff;',a['summary']['n_land'],'med land;',a['summary']['n_utland'],'registrert i utlandet.')
print('Skatt: syntetiske eierkoblinger, faktisk POST, dekningskontroll og eldre år OK.')
print('Alle API-kontroller OK.')
"""
    sp.run([sys.executable,"-c",code,str(SRC)],cwd=ROOT,env=env(),check=True,timeout=660)

def http_status(path,post=None):
    args=["curl","-s","-o","/dev/null","-w","%{http_code}","--max-time","6"]
    if post:args+=["-H","Content-Type: application/json","-d",post]
    return sp.run(args+["http://127.0.0.1:8800"+path],capture_output=True).stdout

def auth_check():
    # Non-authenticated local access must be denied, not expose personal data.
    paths=[("/skatt/",None),("/skatt/portal",None),("/skatt/api/portal/sok?q=astrup",None),
           ("/skatt/api/portal/person?kind=owner&id=1&birth=1978",None),("/skatt/api/portal/storting",None),
           ("/skatt/api/norges-eiere-2025",'{"term":"uma","page":0}'),
           ("/skatt/api/portal/avansert",'{"term":"uma","page":0}'),
           ("/skatt/api/portal/bedrifter?q=uma",None),("/skatt/api/portal/bedrift?org=930217638",None),
           ("/skatt/api/portal/bedrift/indirekte?org=930217638",None),
           ("/skatt/api/portal/bedriftsstatistikk",None),("/skatt/api/portal/eierstatistikk",None),
           ("/skatt/api/portal/eiertre",'{"org":"930217638","after":"","kurs":"2025"}'),
           ("/skatt/api/portal/skatteutvalg",'{"aar":2025,"grunnlag":"virkelig","formue_min":1000000000}')]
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
    if all(old[p]==data for p,data in files.items()):
        auth_check();print("Testportalen er allerede installert; tilgangskontroll OK.");return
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
        sp.run([sys.executable,"-c","import skatt_routes; from flask import Flask; a=Flask('t');a.register_blueprint(skatt_routes.skatt_bp); r={x.rule for x in a.url_map.iter_rules()}; assert '/skatt/' in r and '/skatt/portal' in r and '/skatt/api/portal/storting' in r and '/skatt/api/portal/bedrifter' in r and '/skatt/api/portal/bedrift' in r and '/skatt/api/portal/bedrift/indirekte' in r and '/skatt/api/portal/avansert' in r and '/skatt/api/portal/bedriftsstatistikk' in r and '/skatt/api/portal/eierstatistikk' in r and '/skatt/api/portal/skatteutvalg' in r"],env=env(),cwd=ROOT,check=True)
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
