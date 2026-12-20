from pathlib import Path
import os,sys,subprocess as sp,tempfile,shutil,time
src=Path(__file__).resolve().parent
root=Path.cwd()
service='prisanalyse-pi-test.service'
def run(*cmd):
    sp.run(cmd,check=True)
def ctl(*args):
    run('systemctl','--user',*args,service)
def put(path,content):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
        f.write(content)
    os.chmod(f.name,path.stat().st_mode & 0o777 if path.exists() else 0o600)
    os.replace(f.name,path)

def prepare():
    route=root/'skatt_routes.py'
    tpl=root/'templates/skatt.html'
    py=route.read_text()
    html=tpl.read_text()
    def sub(s,a,b):
        if s.count(a)!=1:
            sys.exit('Uventet eller allerede oppdatert versjon. Ingen endring. Sjekk '+a[:45])
        return s.replace(a,b)
    if '_yrketreff_2025' in py:
        sys.exit('Yrkeslister allerede installert.')
    py=sub(py,'return jsonify({"treff": treff})','return jsonify({"treff": treff, "yrker": _yrketreff_2025(deler)})')
    py=sub(py,'"vg": vg_rader, "ba": ba_rader','"vg": vg_rader, "ba": ba_rader, "yrker": _yrkedata_2025(nokkel, fodselsaar)')
    py+='\n'+(src/'visning.py').read_text()
    html=sub(html,'.then(j => j.treff, e =>', '.then(j => Object.assign(j.treff,{yrker:j.yrker}), e =>')
    anchor='      const includeOwners=' if '      const includeOwners=' in html else '      sokTreff.innerHTML = html ||'
    html=sub(html,anchor,(src/'sok.js').read_text()+anchor)
    anchor='      sokTreff.style.display = "block";'
    html=sub(html,anchor,anchor+'\n'+(src/'modal.js').read_text())
    html=sub(html,'div[data-niva], div[data-n]', 'div[data-niva], div[data-n], div[data-yrke]')
    anchor='      personPanel(m,p);'
    html=sub(html,anchor,anchor+'''
      if(p.yrker?.length){
        const detail=document.createElement("p");
        detail.textContent="Yrkeslister 2025 · "+p.yrker.join(" / ");
        detail.style.color="#90cfed";
        m.querySelector(".meta").after(detail);
      }''')
    compile(py,str(route),'exec')
    from jinja2 import Environment
    Environment().parse(html)
    return {route:py.encode(),tpl:html.encode()}

def deploy(files):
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
        run(sys.executable,'-c','import skatt_routes; from flask import Flask; a=Flask("test"); a.register_blueprint(skatt_routes.skatt_bp); assert any(r.rule=="/skatt/api/sok" for r in a.url_map.iter_rules())')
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
    print('Yrkeslister installert. Last inn siden på nytt.')
