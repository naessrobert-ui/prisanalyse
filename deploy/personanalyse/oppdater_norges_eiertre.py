"""Install exact-value owner drill-down for the existing private national ranking.

Run from the Prisanalyse project's root: .venv/bin/python oppdater_norges_eiertre.py --check
Then --apply. No database writes or changes to scheduled jobs.
"""
import argparse, os, pathlib, subprocess as sp, sys, tempfile, time, json
from jinja2 import Environment
ROOT=pathlib.Path.cwd()
UNIT="prisanalyse-pi-test.service"
MARK="from norges_eiertre import register as register_norges_eiertre\nregister_norges_eiertre(skatt_bp)"

PYTHON = '"""Read-only drill-down of the national owner ranking, exact ranking snapshot."""\nfrom contextlib import closing\nfrom pathlib import Path\nimport math, os, re, sqlite3\nfrom flask import request, jsonify, abort, current_app\n\nORG=re.compile(r"[0-9]{9}")\nPAGE=100\nMONEY=("profit","equity","sales","ebit","divs","avg3","val","val3","val_naa")\nRAW=("driftsinntekter","driftsresultat","aarsresultat","egenkapital","bank","investeringer","langsiktig_gjeld")\n\ndef number(x):\n    try:\n        n=float(x)\n        return n if math.isfinite(n) else None\n    except (TypeError,ValueError,OverflowError):\n        return None\n\ndef snapshot(c,orgs):\n    from psycopg.rows import dict_row\n    with c.cursor(row_factory=dict_row) as cur:\n        cur.execute("""SELECT org, profit,equity,sales,ebit,divs,avg3,val,val3,val_naa,\n                       modell,bors,enhetsjustert FROM eierskap.selskapsverdi_2025\n                       WHERE org=ANY(%s)""",(list(orgs),))\n        return {r["org"]: {**{k:number(r[k]) for k in MONEY},\n                            **{k:r[k] for k in ("modell","bors","enhetsjustert")}} for r in cur.fetchall()}\n\ndef accounts(org,path=None):\n    """Independent cached financial statements, not a claim about which was used."""\n    if path is None:\n        from balanse import DB\n        path=DB\n    path=Path(path)\n    if not path.is_file():return None\n    try:\n        with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True,timeout=2)) as c:\n            c.row_factory=sqlite3.Row\n            rows=c.execute("SELECT aar,type,"+",".join(RAW)+" FROM regnskap WHERE org=? AND aar BETWEEN 2023 AND 2025 AND type IN (\'SELSKAP\',\'KONSERN\') ORDER BY aar DESC,type",(org,)).fetchall()\n            return [dict(r) for r in rows]\n    except sqlite3.Error:return None\n\ndef load(org,after,kurs):\n    from eiertre import direkte,metadata\n    from aksjonaer_routes import connect_db\n    from verdimodell import eierandel\n    import psycopg\n    with connect_db() as c:\n        rows=direkte(c,org,2025,after)\n        orgs=[r[0] for r in rows[:PAGE]]\n        meta=metadata(c,orgs)\n    url=next(os.environ[k] for k in ("SKATT_DATABASE_URL","REGNSKAP_DATABASE_URL","DATABASE_URL_REGNSKAP") if os.environ.get(k))\n    with psycopg.connect(url,connect_timeout=5) as c:\n        c.read_only=True\n        c.isolation_level=psycopg.IsolationLevel.REPEATABLE_READ\n        c.execute("SET LOCAL statement_timeout=\'8s\'")\n        version=str(c.execute("SELECT updated FROM eierskap.status_2025").fetchone()[0])\n        values=snapshot(c,[org,*orgs])\n    children=[]\n    for o,title,count,owned,total in rows[:PAGE]:\n        share=eierandel([(owned,total)]) if count==1 else None\n        k,n=meta.get(o,(None,None))\n        children.append(dict(org=o,title=title or o,share=share,industry=k,industry_name=n,ranking=values.get(o)))\n    return dict(org=org,ranking=values.get(org),accounts=accounts(org) if not after else None,\n                children=children,next=children[-1]["org"] if len(rows)>PAGE else None,version=version,kurs=kurs)\n\ndef register(bp,loader=load):\n    @bp.post("/api/norges-eiertre")\n    def norges_eiertre():\n        q=request.get_json(silent=True)\n        if not isinstance(q,dict):abort(400)\n        org=q.get("org");after=q.get("after","");kurs=q.get("kurs","2025")\n        if not isinstance(org,str) or not ORG.fullmatch(org) or not isinstance(after,str) or (after and not ORG.fullmatch(after)) or kurs not in ("2025","naa"):abort(400)\n        try:result=loader(org,after,kurs)\n        except Exception as exc:\n            current_app.logger.warning("Norges eiertre utilgjengelig (%s)",type(exc).__name__)\n            result={"error":"Kunne ikke hente eierstruktur og verdier."}\n        response=jsonify(result)\n        response.headers["Cache-Control"]="private, no-store"\n        if "error" in result:response.status_code=503\n        return response'

JAVA = "// Separate national ranking tree. It uses the exact ranking values, not /api/eierverdi.\nfunction n25Tre(root,branch,kurs) {\n const fmt=v=>typeof v==='number'&&Number.isFinite(v)?new Intl.NumberFormat('nb-NO',{maximumFractionDigits:0}).format(v)+' kr':'–';\n const n=v=>v!==null&&v!==undefined&&v!==''&&Number.isFinite(Number(v))?Number(v):null;\n const andel=v=>{const x=n(v);return x!==null&&x>0&&x<=1?x:null;};\n const mul=(a,b)=>a===null||b===null?null:a*b;\n const pct=v=>v===null?'ukjent':v.toLocaleString('nb-NO',{style:'percent',maximumFractionDigits:4});\n const val=r=>r?(kurs==='naa'&&n(r.val_naa)!==null?n(r.val_naa):n(r.val)):null;\n const el=(tag,t)=>{const x=document.createElement(tag);if(t!=null)x.textContent=t;return x};\n const p=(box,t)=>box.append(el('p',t));\n let version=null;\n function model(box,r,eff,expected=null){\n   if(!r){p(box,'Ingen verdi i rikekartets selskapsgrunnlag. Ikke tolket som null.');return;}\n   const v=val(r);\n   p(box,'Rikekartets selskapsverdi: '+fmt(v)+' · '+(r.bors?'Børsverdi':r.modell===false?'Bokført EK / verdi uten full modell':r.modell===true?'Modellverdi':'Verdimetode ikke oppgitt'));\n   p(box,'Andel langs denne eierkjeden: '+fmt(mul(eff,v)));\n   if(expected!==null&&v!==null&&Math.abs(expected-v)>1)p(box,'OBS: Verdien avviker fra tabellen du åpnet. Oppdater personsiden før du sammenligner.');\n   p(box,'Regnskapsgrunnlag i rangeringen: Omsetning '+fmt(n(r.sales))+' · Driftsresultat '+fmt(n(r.ebit))+' · Årsresultat '+fmt(n(r.profit))+' · Bokført EK '+fmt(n(r.equity)));\n   if(r.enhetsjustert)p(box,'Tallene er enhetsjustert i rangeringen.');\n }\n function raw(box,rows){\n   if(!rows?.length){p(box,'Ingen tilgjengelig selskaps-/konsernregnskapskopi for 2023–2025.');return;}\n   const det=el('details');det.append(el('summary','Regnskap: selskap og konsern (lokal regnskapskopi)'));\n   p(det,'Separat regnskapskilde, ikke dokumentasjon på hvilket regnskap verdimodellen faktisk valgte. Netto gjeld er anslått som langsiktig gjeld minus bank og investeringer når alle tre er kjent.');\n   for(const r of rows){\n     const debt=[r.langsiktig_gjeld,r.bank,r.investeringer].map(n);\n     p(det,r.aar+' · '+(r.type==='KONSERN'?'Konsernregnskap':'Selskapsregnskap')+' — Omsetning '+fmt(n(r.driftsinntekter))+' · Driftsresultat '+fmt(n(r.driftsresultat))+' · Årsresultat '+fmt(n(r.aarsresultat))+' · EK '+fmt(n(r.egenkapital))+' · Anslått netto gjeld '+fmt(debt.every(x=>x!==null)?debt[0]-debt[1]-debt[2]:null));\n   }\n   box.append(det);\n }\n async function page(box,org,path,eff,depth,after='',state=null,expected=null){\n   const loading=el('p','Henter eierstruktur …');box.append(loading);\n   try{\n     const r=await fetch('/skatt/api/norges-eiertre',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({org,after,kurs})});\n     if(!r.ok)throw Error();const data=await r.json();\n     if(!Array.isArray(data.children))throw Error();\n     if(!box.isConnected)return;\n     if(version===null)version=data.version;\n     if(data.version!==version){loading.textContent='Datagrunnlaget ble oppdatert. Lukk og åpne eierstrukturen på nytt.';return;}\n     loading.remove();\n     if(!after){\n       model(box,data.ranking,eff,expected);raw(box,data.accounts);\n       p(box,'Direkte eide selskaper i aksjonærregisteret, eierår 2025. Verdiene under overlapper med morselskapets verdi.');\n       state={sum:0,missing:0,count:0,parent:val(data.ranking),summary:el('p')};box.append(state.summary);\n     }\n     for(const c of data.children){\n       const a=andel(c.share),effective=mul(eff,a),v=val(c.ranking),cycle=path.includes(c.org);\n       state.count++;if(v===null||a===null||cycle)state.missing++;else state.sum+=v*a;\n       const card=el('div');card.style.cssText='border-left:2px solid #54738a;margin:8px 0;padding:5px 10px;white-space:normal;overflow-wrap:anywhere';\n       const label=c.title+' ('+c.org+')',can=!cycle&&depth<8;\n       const title=el(can?'button':'strong',can?'▸ '+label:label);if(can){title.type='button';title.setAttribute('aria-expanded','false');}card.append(title);\n       p(card,[c.industry_name,c.industry].filter(Boolean).join(' · ')||'Næring ikke oppgitt');\n       p(card,'Direkte eierandel: '+pct(a)+' · Personens effektive andel langs denne stien: '+pct(effective));\n       p(card,'Hele selskapet: '+fmt(v)+' · Direkte eierpost: '+fmt(cycle?null:mul(a,v))+' · Personens andel: '+fmt(cycle?null:mul(effective,v)));\n       if(cycle)p(card,'Sirkeleierskap. Grenen stoppes. Ikke tell verdien igjen.');\n       else if(depth>=8)p(card,'Åtte nivåer vist. Dypere struktur hentes ikke.');\n       if(can){const child=el('div');child.hidden=true;card.append(child);let started=false;\n         title.onclick=()=>{const open=child.hidden;child.hidden=!open;title.textContent=(open?'▾ ':'▸ ')+label;title.setAttribute('aria-expanded',String(open));if(open&&!started){started=true;page(child,c.org,[...path,c.org],effective,depth+1);}};}\n       box.append(card);\n     }\n     state.summary.textContent=state.count?'Sum kjente direkte eierposter: '+fmt(state.sum)+(state.missing?' · '+state.missing+' poster uten sikkert grunnlag':'')+(data.next?' · foreløpig delsum':'')+'. Til sammenligning med morselskapet, ikke et tillegg: konsern, minoriteter, gjeld og modellforutsetninger kan endre bidraget.':'Ingen direkte eide norske selskaper funnet. Det utelukker ikke andre eller utenlandske eiendeler.';\n     if(data.next){const more=el('button','Vis flere selskaper');more.type='button';box.append(more);more.onclick=()=>{more.remove();page(box,org,path,eff,depth,data.next,state,expected);};}\n   }catch{if(!box.isConnected)return;loading.textContent='Kunne ikke hente eierstrukturen. ';const retry=el('button','Prøv igjen');retry.type='button';loading.append(retry);retry.onclick=()=>{loading.remove();page(box,org,path,eff,depth,after,state,expected);};}\n }\n p(branch,'Verdikontroll · '+(kurs==='naa'?'dagens kurs (der tilgjengelig)':'31.12.2025')+'. Alle modellverdier kommer fra samme tabell som rikekartet. De enkelte beregningskomponentene er ikke lagret i den tabellen; denne visningen er derfor ikke en full avstemming av modellformelen.');\n page(branch,root.org,[root.org],andel(root.share),1,'',null,n(root.companyValue));\n}\nfunction bindN25Tre(d){\n d.addEventListener('click',e=>{\n   const b=e.target.closest('button[data-n25tree]');if(!b||!d.contains(b))return;\n   let root;try{root=JSON.parse(b.dataset.n25tree)}catch{return;}\n   if(!/^[0-9]{9}$/.test(root.org))return;\n   const tr=b.closest('tr');if(!tr)return;\n   const open=b.getAttribute('aria-expanded')!=='true';\n   b.setAttribute('aria-expanded',String(open));b.textContent=(open?'▾ ':'▸ ')+'Eierstruktur og verdigrunnlag';\n   if(b._n25row){b._n25row.hidden=!open;return;}\n   const row=document.createElement('tr'),cell=document.createElement('td'),branch=document.createElement('div');\n   row.className='n25tree-row';cell.colSpan=tr.cells.length;cell.style.cssText='position:static;text-align:left;white-space:normal;background:#102031;max-width:none';\n   branch.style.cssText='padding:8px;white-space:normal;overflow-wrap:anywhere';cell.append(branch);row.append(cell);tr.after(row);b._n25row=row;\n   n25Tre(root,branch,d.querySelector('[data-kurs]')?.value==='naa'?'naa':'2025');\n });\n}"

OLD = 'function companyTable(rows){\n const head=accounts.map(([,name])=>\'<th scope="col">\'+name+\'</th>\').join(\'\');\n const body=rows.map(x=>{\n   const info=[esc(x.org),x.eier?\'Eier: \'+esc(x.eier):\'\',x.owns_other?\'Eier aksjer i andre selskap\':\'\',x.classes>1?\'Flere klasser\':\'\',x.enhetsjustert?\'Enhetsjustert\':\'\'].filter(Boolean).join(\' · \');\n   const cells=accounts.map(([k])=>{\n     if(k===\'margin\')return \'<td>\'+(x.margin==null?\'–\':margin.format(x.margin))+\'</td>\';\n     return \'<td>\'+kr(x[\'company_\'+k])+\'<small>\'+kr(x[k])+\'</small>\'+(k===\'val\'&&x.modell===false&&x.company_val!=null?\'<span class="n25part">Bokført EK</span>\':\'\')+(k===\'val\'&&x.bors?\'<small>Børskurs</small>\':\'\')+(k===\'val\'&&x.partner?\'<span class="n25part">Partnerverdi, kan ikke selges</span>\':\'\')+(k===\'val\'&&x.anslag?\'<span class="n25part">Anslag: \'+esc(x.anslag)+\'</span>\':\'\')+\'</td>\';\n   }).join(\'\');\n   return \'<tr><td><b>\'+selskapLenke(x.org,x.title)+\'</b><small>\'+info+\'</small></td>\'+\n     \'<td>Hele selskapet<small>Eierandel \'+pct(x.share)+\'</small></td>\'+cells+\'</tr>\';\n }).join(\'\');\n return \'<table class="n25accounts"><thead><tr><th scope="col">Selskap</th><th scope="col">Grunnlag</th>\'+head+\'</tr></thead><tbody>\'+body+\'</tbody></table>\';\n}'

NEW = 'function companyTable(rows){\n const head=accounts.map(([,name])=>\'<th scope="col">\'+name+\'</th>\').join(\'\');\n const body=rows.map(x=>{\n   const info=[esc(x.org),x.eier?\'Eier: \'+esc(x.eier):\'\',x.owns_other?\'Eier aksjer i andre selskap\':\'\',x.classes>1?\'Flere klasser\':\'\',x.enhetsjustert?\'Enhetsjustert\':\'\'].filter(Boolean).join(\' · \');\n   const cells=accounts.map(([k])=>{\n     if(k===\'margin\')return \'<td>\'+(x.margin==null?\'–\':margin.format(x.margin))+\'</td>\';\n     return \'<td>\'+kr(x[\'company_\'+k])+\'<small>\'+kr(x[k])+\'</small>\'+(k===\'val\'&&x.modell===false&&x.company_val!=null?\'<span class="n25part">Bokført EK</span>\':\'\')+(k===\'val\'&&x.bors?\'<small>Børskurs</small>\':\'\')+(k===\'val\'&&x.partner?\'<span class="n25part">Partnerverdi, kan ikke selges</span>\':\'\')+(k===\'val\'&&x.anslag?\'<span class="n25part">Anslag: \'+esc(x.anslag)+\'</span>\':\'\')+\'</td>\';\n   }).join(\'\');\n   const tree=/^[0-9]{9}$/.test(String(x.org||\'\'))?\'<button type="button" class="n25tree-button" aria-expanded="false" data-n25tree="\'+esc(JSON.stringify({org:String(x.org),title:x.title,share:x.share,companyValue:x.company_val,ownerValue:x.val,modell:x.modell,bors:x.bors,partner:x.partner,anslag:x.anslag}))+\'">▸ Eierstruktur og verdigrunnlag</button>\':\'\';\n   return \'<tr><td><b>\'+selskapLenke(x.org,x.title)+\'</b><small>\'+info+\'</small>\'+tree+\'</td>\'+\n     \'<td>Hele selskapet<small>Eierandel \'+pct(x.share)+\'</small></td>\'+cells+\'</tr>\';\n }).join(\'\');\n return \'<table class="n25accounts"><thead><tr><th scope="col">Selskap</th><th scope="col">Grunnlag</th>\'+head+\'</tr></thead><tbody>\'+body+\'</tbody></table>\';\n}'

def patch(html):
    if "function bindN25Tre(d)" in html:
        if html.count("bindN25Tre(d);")!=1 or 'data-n25tree=' not in html:raise ValueError("Delvis installert, avbrutt.")
        return html
    if html.count(OLD)!=1:
        raise ValueError("Uventet versjon av companyTable. Ingen endringer.")
    anchor='d.id="norge25";document.body.append(d);'
    if html.count(anchor)!=1:raise ValueError("Uventet eierdialog. Ingen endringer.")
    html=html.replace(OLD,JAVA+"\n"+NEW,1).replace(anchor,anchor+"bindN25Tre(d);",1)
    css='#norge25 .n25accounts td:first-child small{color:#a8bed1}'
    if html.count(css)!=1:raise ValueError("Uventet eierdialogstil. Ingen endringer.")
    html=html.replace(css,css+'\n #norge25 .n25tree-button{display:block;white-space:normal;font-size:12px;margin-top:7px;color:#b7e9ff;text-align:left}\n #norge25 .n25tree-row td:first-child{position:static;max-width:none}\n #norge25 .n25tree-row td>div{max-width:min(87vw,1100px)}',1)
    Environment().parse(html)
    return html

def plan():
    route=ROOT/"skatt_routes.py"; template=ROOT/"templates/skatt.html"
    src=route.read_text()
    if "register_norges_eiere_2025(skatt_bp)" not in src or "register_eiertre(skatt_bp)" not in src:raise ValueError("Mangler eksisterende eier-API.")
    if not all((ROOT/p).is_file() for p in ("norges_eiere_2025.py","eiertre.py")):raise ValueError("Feil prosjektrot.")
    if MARK not in src:
        if "register_norges_eiertre" in src:raise ValueError("Delvis installert.")
        src+="\n"+MARK+"\n"
    compile(src,str(route),"exec");compile(PYTHON,"norges_eiertre.py","exec")
    return {route:src.encode(),template:patch(template.read_text()).encode(),ROOT/"norges_eiertre.py":(PYTHON+"\n").encode()}

def ctl(*args,check=True):return sp.run(["systemctl","--user",*args,UNIT],check=check)

def env():
    pid=sp.check_output(["systemctl","--user","show",UNIT,"-p","MainPID","--value"],text=True).strip()
    if not pid.isdigit() or int(pid)<=0:raise ValueError("Tjenesten kjører ikke.")
    return {**os.environ,**dict(x.split("=",1) for x in pathlib.Path("/proc",pid,"environ").read_bytes().decode().split("\0") if "=" in x)}

def probe():
    # Loads only corporate records, no changes. Do not print the DB connection.
    code=PYTHON+"""
q=load('930217638','','2025')
r=q['ranking']
if r is None:raise RuntimeError('Ingen verdi for kontrollselskapet.')
print('KONTROLL: UMA AS, rangert selskapsverdi:',round(r['val']) if r['val'] is not None else 'mangler')
print('Direkte eide selskaper på første side:',len(q['children']))
for x in q['children'][:5]:
    print(' ',x['title'],x['share'],(x['ranking'] or {}).get('val'))
"""
    sp.run([sys.executable,"-c",code],env=env(),cwd=ROOT,check=True,timeout=35)

def put(path,data):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:f.write(data)
    os.chmod(f.name,path.stat().st_mode&0o777 if path.exists() else 0o600)
    os.replace(f.name,path)

def apply(files):
    ctl("is-active","--quiet")
    old={p:p.read_bytes() if p.exists() else None for p in files}
    if all(old[p]==data for p,data in files.items()):print("Allerede installert.");return
    state=pathlib.Path.home()/".local/state";state.mkdir(exist_ok=True,parents=True)
    backup=pathlib.Path(tempfile.mkdtemp(prefix="norges-eiertre-",dir=state))
    for p,data in old.items():
        if data is not None:(backup/p.name).write_bytes(data)
    print("Sikkerhetskopi:",backup,flush=True)
    if any((p.read_bytes() if p.exists() else None)!=data for p,data in old.items()):raise RuntimeError("Filer endret under kontroll.")
    try:
        for p,data in files.items():put(p,data)
        sp.run([sys.executable,"-c","import skatt_routes; from flask import Flask; app=Flask('kontroll'); app.register_blueprint(skatt_routes.skatt_bp); assert '/skatt/api/norges-eiertre' in {r.rule for r in app.url_map.iter_rules()}"],cwd=ROOT,check=True)
        ctl("restart")
        for _ in range(35):
            time.sleep(1)
            r=sp.run(["curl","-s","-o","/dev/null","-w","%{http_code}","--max-time","3","-H","Content-Type: application/json","-d",'{"org":"930217638"}',"http://127.0.0.1:8800/skatt/api/norges-eiertre"],capture_output=True)
            if r.stdout in (b"302",b"303",b"401",b"403"):break
        else:raise RuntimeError("Kunne ikke verifisere tilgangskontrollen.")
        ctl("is-active","--quiet")
    except BaseException:
        for p,data in old.items():
            if data is None:p.unlink(missing_ok=True)
            else:put(p,data)
        ctl("restart",check=False)
        raise
    print("Installert. Oppdater /skatt og åpne Personer og eiere eller Rikingkart.")

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check",action="store_true")
    mode.add_argument("--apply",action="store_true")
    args=parser.parse_args();files=plan();probe()
    if args.check:print("Kontroll OK. Ingen filer, data eller tjenester endret.")
    else:apply(files)

if __name__=="__main__":main()
