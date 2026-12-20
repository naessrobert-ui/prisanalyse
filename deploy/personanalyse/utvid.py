"""Oppgrader installert personanalyse, behold eksisterende regnskapskopi."""
from pathlib import Path
import sys
src=Path(__file__).resolve().parent
sys.path.insert(0,str(src))
from install import put, ctl, run, root, service
import tempfile,subprocess as sp,time

def patch(html):
    def edit(old,new):
        nonlocal html
        if html.count(old)!=1:
            raise SystemExit("Annen versjon av personsøket. Ingen filer endret. Sjekk: "+old[:35])
        html=html.replace(old,new)
    edit('  let sokNr = 0;', (src/'owners.js').read_text()+'\n  let sokNr = 0;')
    edit('      const nr = ++sokNr;', '')
    edit('    clearTimeout(sokTimer);','''    clearTimeout(sokTimer);
    const nr=++sokNr;
    sokTreff.style.display="none";''')
    edit('      sokTreff.innerHTML = html ||', '''      const includeOwners=(q.match(/\\p{L}/gu)||[]).length>=3;
      if(includeOwners)html+='<div class="gruppe">Aksjonærregisteret</div><div id="ownerPending">Søker etter aksjonærer …</div>';
      sokTreff.innerHTML = html ||''')
    edit('      sokTreff.style.display = "block";','''      sokTreff.style.display = "block";
      if(includeOwners)setTimeout(()=>ownerSearch(q,nr,document.getElementById("ownerPending")),220);''')
    edit('div[data-niva], div[data-n]', 'div[data-niva], div[data-n], div[data-owner]')
    edit('  tabs.forEach((title,i)=>{','  tabs.forEach((title,i)=>{\n    if(p.owner&&(i===0||i===4))return;')
    edit('i===index?"#226ab9"', 'Number(b.dataset.tab)===index?"#226ab9"')
    edit('String(i===index)', 'String(Number(b.dataset.tab)===index)')
    edit('b.type="button";b.textContent=title;', 'b.type="button";b.dataset.tab=i;b.textContent=title;')
    edit('fetch("/skatt/api/personanalyse",','fetch(p.owner?"/skatt/api/aksjonaersok":"/skatt/api/personanalyse",')
    edit('JSON.stringify({name:p.navn,birth:p.fodselsaar})','JSON.stringify(p.owner||{name:p.navn,birth:p.fodselsaar})')
    edit('  });\n  show();\n}', '  });\n  if(p.owner)nav.firstElementChild.click();else show();\n}')
    edit('let html=note("Mulig treff','let html=p.owner?note("Direkte eierposter fra aksjonærregisteret. Velg selskaper for analyse. Skattetall er ikke koblet til dette treffet."):note("Mulig treff')
    edit("+' selskaper med grunnlag. Personlig nettoinntekt i skattelisten samme år er '+money(a.tax?.inntekt)+' kr.'", "+' selskaper med grunnlag.'+(a.tax?' Personlig nettoinntekt i skattelisten samme år er '+money(a.tax.inntekt)+' kr.':' Ingen tilknyttede skattetall for dette året.')")
    html=html.replace('Søk på kommune, postnummer eller person …','Søk på sted, person eller aksjonær …').replace('class="gruppe">Personer</div>', 'class="gruppe">Skattelistene</div>')
    from jinja2 import Environment
    Environment().parse(html)
    return html

def prepare():
    route=root/'skatt_routes.py'
    tpl=root/'templates/skatt.html'
    mod=root/'personanalyse_eier.py'
    py=route.read_text()
    if mod.exists() or 'register_owners' in py or 'register_personanalyse(skatt_bp' not in py:
        sys.exit('Krever installert personanalyse uten aksjonærutvidelsen.')
    py+='\nfrom personanalyse_eier import register_owners\nregister_owners(skatt_bp)\n'
    code=(src/'owners.py').read_bytes()
    compile(code,str(mod),'exec')
    compile(py,str(route),'exec')
    return {mod:code,route:py.encode(),tpl:patch(tpl.read_text()).encode()}

if __name__=='__main__':
    files=prepare()
    ctl('is-active','--quiet')
    state=Path.home()/'.local/state'
    backup=Path(tempfile.mkdtemp(prefix='personanalyse-',dir=state))
    print('Sikkerhetskopi',backup,flush=True)
    old={p:p.read_bytes() if p.exists() else None for p in files}
    for p,v in old.items():
        if v is not None:
            (backup/p.name).write_bytes(v)
    try:
        for p,v in files.items():
            put(p,v)
        run(sys.executable,'-c','import skatt_routes; from flask import Flask; a=Flask("test"); a.register_blueprint(skatt_routes.skatt_bp); assert any(r.rule=="/skatt/api/aksjonaersok" for r in a.url_map.iter_rules())')
        ctl('restart')
        for _ in range(25):
            time.sleep(1)
            r=sp.run(['curl','-s','-o','/dev/null','-w','%{http_code}','--max-time','3','http://127.0.0.1:8800/skatt/'],capture_output=True)
            if r.stdout in (b'302',b'303',b'401',b'403'):
                break
        else:
            raise RuntimeError('Kunne ikke bekrefte tilgangskontrollen')
        ctl('is-active','--quiet')
    except BaseException:
        for p,v in old.items():
            if v is None:
                p.unlink(missing_ok=True)
            else:
                put(p,v)
        ctl('restart')
        raise
    print('Aksjonærsøk installert. Last inn siden på nytt.')
