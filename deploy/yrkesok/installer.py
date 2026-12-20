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
    if 'yrkesliste_2025' in py or 'function visYrke(' in html:
        sys.exit('Yrkesøk allerede installert.')
    if '_yrketreff_2025' not in py:
        sys.exit('Yrkesimporten må være installert først.')
    def edit(a,b):
        nonlocal html
        if html.count(a)!=1:
            sys.exit('Uventet sideversjon ved '+a[:40]+'. Ingen filer endret.')
        html=html.replace(a,b)
    edit('  let sokNr = 0;', (src/'yrker.js').read_text()+'\n  let sokNr = 0;')
    edit('      let html = "";\n      if (st.kommuner.length)', '      await yrkeLast; if(nr!==sokNr)return;\n      let html = yrkeListe(q);\n      if (st.kommuner.length)')
    anchor='  sokTreff.addEventListener("click", ev => {'
    edit(anchor,anchor+'\n    const job=ev.target.closest("div[data-job]");if(job){visYrke(job.dataset.job);return;}')
    edit('sokTreff.querySelector("div[data-niva]', 'sokTreff.querySelector("div[data-job], div[data-niva]')
    edit('</style>',(src/'yrker.css').read_text()+'\n</style>')
    py+='\n'+(src/'rute.py').read_text()
    compile(py,str(route),'exec')
    Environment().parse(html)
    return {tpl:html.encode(),route:py.encode()}

def setup():
    import psycopg
    pid=sp.check_output(['systemctl','--user','show',service,'-p','MainPID','--value'],text=True).strip()
    env=dict(x.split('=',1) for x in Path('/proc',pid,'environ').read_bytes().decode().split('\0') if '=' in x)
    url=next(env[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if env.get(k))
    with psycopg.connect(url,connect_timeout=5,autocommit=True) as c:
        role,port,local=c.execute("SELECT current_user,current_setting('port'),inet_server_addr() IS NULL OR inet_server_addr() IN ('127.0.0.1','::1')").fetchone()
        if not local or c.info.dbname!='regnskap' or role=='postgres' or c.info.host not in ('localhost','127.0.0.1','::1','/var/run/postgresql',''):
            sys.exit('Avbrutt. Kontroller lokal nettrolle og PostgreSQL.')
        run('sudo','-v')
        sp.run(['sudo','-n','-u','postgres','psql','-Xq','-h','/var/run/postgresql','-p',str(int(port)),
               '-d','regnskap','-v','ON_ERROR_STOP=1','-v','webrole='+role],input=(src/'yrker.sql').read_bytes(),check=True)
        print('Yrker, oppføringer, forvaltere:',c.execute("SELECT count(distinct yrke),count(*),count(*) filter(where yrke='forvalter') FROM skatt.yrkesoek_2025").fetchone())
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
    print('Yrkessøk installert. Last inn siden på nytt.')

if __name__=='__main__':
    files=patch()
    setup()
    deploy(files)
