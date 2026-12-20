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

def patch():
    from jinja2 import Environment
    route=root/'skatt_routes.py'
    tpl=root/'templates/skatt.html'
    py=route.read_text()
    html=tpl.read_text()
    if '_yrke_eierdata' in py:
        sys.exit('Yrkeslistene er allerede koblet til eiertall.')
    a="@skatt_bp.route('/api/yrkesliste',methods=['GET','POST'])"
    b='    return answer'
    start='  function visYrke(start){'
    if py.count(a)!=1 or html.count(start)!=1:
        sys.exit('Fant ikke forventet yrkesliste. Ingen endring.')
    i=py.index(a)
    j=py.index(b,i)+len(b)
    if 'def yrkesliste_2025():' not in py[i:j] or py[i:j].count('def yrkesliste_2025')!=1 or len(py[i:j])>3200:
        sys.exit('Annen versjon av yrkeslisten.')
    py=py[:i]+(src/'yrke_api.py').read_text()+py[j:]
    i=html.index(start)
    j=html.index('\n    draw();\n  }',i)+len('\n    draw();\n  }')
    if j-i>8500 or 'data-step' not in html[i:j]:
        sys.exit('Ukjent mal.')
    html=html[:i]+(src/'yrke_panel.js').read_text()+html[j:]
    Environment().parse(html)
    compile(py,str(route),'exec')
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
        run(sys.executable,'-c','import skatt_routes; from flask import Flask; a=Flask("test"); a.register_blueprint(skatt_routes.skatt_bp); assert any(r.rule=="/skatt/api/yrkesliste" for r in a.url_map.iter_rules())')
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
    print('Yrkeslister med eiertall installert. Last inn siden på nytt.')

if __name__=='__main__':
    patch()
    module=root/'eiertall.py'
    if not module.exists():
        print('Installerer eierjobben først. Dette kan ta noen minutter.',flush=True)
        run(sys.executable,str(src/'eiertall.py'),'install')
    if 'register_eiertall' not in (root/'skatt_routes.py').read_text():
        sys.exit('Ufullstendig installasjon av eiertall. Stoppet.')
    from pathlib import Path
    import sqlite3,pwd
    from contextlib import closing
    db=Path(pwd.getpwuid(os.getuid()).pw_dir)/'.local/state/eiertall/2025.sqlite'
    if not db.is_file():
        run('systemctl','--user','start','eiertall2025.service')
    with closing(sqlite3.connect(db.as_uri()+'?mode=ro',uri=True)) as c:
        print('Personer med yrke, med resultatandel, med aksjeverdi',c.execute(
          "SELECT count(*),count(profit),count(value) FROM resultat WHERE job<>''").fetchone())
        c.execute("SELECT scenario,combined,gain,coverage FROM resultat LIMIT 1")
    deploy(patch())
