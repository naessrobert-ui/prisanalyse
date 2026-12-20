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
    mod=root/'personanalyse.py'
    py=route.read_text()
    html=tpl.read_text()
    marker='      if (persongraf) persongraf.destroy();'
    anchor='  async function visPerson(navn, fodselsaar) {'
    if marker not in html or html.count(anchor)!=1 or 'personPanel(' in html or mod.exists() or 'personanalyse' in py:
        sys.exit('Uventet versjon eller allerede installert. Ingen kode endret.')
    if 'skatt_bp = Blueprint(' not in py or 'def _sporring(' not in py:
        sys.exit('Annen skatteversjon.')
    js=(src/'panel.js').read_text()
    html=html.replace(anchor,js+'\n'+anchor).replace(marker,'      personPanel(m,p);\n'+marker,1)
    py+='\nfrom personanalyse import register as register_personanalyse\nregister_personanalyse(skatt_bp, _sporring)\n'
    compile(py,str(route),'exec')
    from jinja2 import Environment
    Environment().parse(html)
    return {mod:(src/'personanalyse.py').read_bytes(),route:py.encode(),tpl:html.encode()}

if __name__=='__main__':
    files=prepare()
    ctl('is-active','--quiet')
    run(sys.executable,str(src/'test_person.py'))
    run(sys.executable,str(src/'personanalyse.py'))
    state=Path.home()/'.local/state'
    db=state/'regnskap-analyse/personregnskap.sqlite'
    alias=state/'prisanalyse-pi-test/home/.local/state/regnskap-analyse/personregnskap.sqlite'
    alias.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    if alias.resolve()!=db.resolve():
        if alias.exists() or alias.is_symlink():
            sys.exit('Kontroller eksisterende kobling til regnskapskopi.')
        alias.symlink_to(db)
    backup=Path(tempfile.mkdtemp(prefix='personanalyse-',dir=state))
    print('Sikkerhetskopi',backup,flush=True)
    old={p:p.read_bytes() if p.exists() else None for p in files}
    for p,v in old.items():
        if v is not None:
            (backup/p.name).write_bytes(v)
    try:
        for p,v in files.items():
            put(p,v)
        run(sys.executable,'-c','import skatt_routes; from flask import Flask; a=Flask("test"); a.register_blueprint(skatt_routes.skatt_bp); assert any(r.rule=="/skatt/api/personanalyse" for r in a.url_map.iter_rules())')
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
    print('Personanalyse installert. Test med et kjent eierskap etter innlogging.')
