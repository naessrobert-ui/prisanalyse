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
    a="@skatt_bp.route('/api/yrkesliste',methods=['GET','POST'])"
    b='    return answer'
    start='  function visYrke(start){'
    if 'yrker_med_aar' not in py or py.count(a)!=1 or html.count(start)!=1:
        sys.exit('Fant ikke forventet yrkesliste. Ingen endring.')
    i=py.index(a)
    j=py.index(b,i)+len(b)
    if 'def yrkesliste_2025():' not in py[i:j] or py[i:j].count('def yrkesliste_2025')!=1 or len(py[i:j])>5500:
        sys.exit('Annen versjon av yrkeslisten.')
    py=py[:i]+(src/'api.py').read_text()+py[j:]
    i=html.index(start)
    j=html.index('\n    draw();\n  }',i)+len('\n    draw();\n  }')
    if j-i>12500 or 'data-step' not in html[i:j]:
        sys.exit('Ukjent mal.')
    html=html[:i]+(src/'panel.js').read_text()+html[j:]
    Environment().parse(html)
    compile(py,str(route),'exec')
    return {route:py.encode(),tpl:html.encode()}

def deploy(files):
    ctl('is-active','--quiet')
    module=root/'yrkeaar.py'
    units=Path.home()/'.config/systemd/user'
    units.mkdir(parents=True,exist_ok=True)
    unit=units/'yrkeaar.service'
    timer=units/'yrkeaar.timer'
    files[module]=(src/module.name).read_bytes()
    compile(files[module],str(module),'exec')
    files[unit]=f'''[Unit]
Description=Yrkeslister med direkte eierskap 2025

[Service]
Type=oneshot
WorkingDirectory={root}
ExecStart={root}/.venv/bin/python -u {module}
TimeoutStartSec=90min
Nice=10
UMask=0077
'''.encode()
    files[timer]=b'''[Timer]
OnCalendar=*-*-* 05:25:00
Persistent=true

[Install]
WantedBy=timers.target
'''
    state=Path.home()/'.local/state'
    backup=Path(tempfile.mkdtemp(prefix='personanalyse-',dir=state))
    print('Sikkerhetskopi',backup,flush=True)
    old={p:p.read_bytes() if p.exists() else None for p in files}
    for p,v in old.items():
        if v is not None:
            (backup/p.name).write_bytes(v)
    try:
        for p in (module,unit,timer):put(p,files[p])
        run('systemctl','--user','daemon-reload')
        print('Bygger eiertall for alle yrker. Dette kan ta noen minutter.',flush=True)
        run('systemctl','--user','start',unit.name)
        run(sys.executable,'-c', "from yrkeaar import DB;import sqlite3;print('Navnetreff, resultat, verdi, treårsverdi, med 2024',sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True).execute(\"SELECT count(*),count(json_extract(j,'$.profit')),count(json_extract(j,'$.value')),count(json_extract(j,'$.value3')),sum(j LIKE '%2024 (%') FROM owner\").fetchone())")
        changed=[]
        for p in files:
            if p in (module,unit,timer):continue
            if p.read_bytes()!=old[p]:raise RuntimeError('Nettsiden endret under bygging')
            put(p,files[p])
            changed.append(p)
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
        run('systemctl','--user','enable','--now',timer.name)
    except BaseException:
        if old[timer] is None:sp.run(['systemctl','--user','disable','--now',timer.name])
        for p,v in old.items():
            if p not in (module,unit,timer) and p not in locals().get('changed',[]):continue
            if v is None:
                p.unlink(missing_ok=True)
            else:
                put(p,v)
        run('systemctl','--user','daemon-reload')
        if locals().get('changed'):ctl('restart')
        raise
    print('Yrkeslister med eiertall installert. Last inn siden på nytt.')

if __name__=='__main__':
    if not (root/'eiertall.py').exists():sys.exit('Mangler eiertall.py i prosjektet.')
    if 'yrker_med_aar' not in (root/'skatt_routes.py').read_text():
        archive=Path.home()/'skattedata-ny.zip'
        if not archive.exists():sys.exit('Kopier det nye arkivet til ~/skattedata-ny.zip først.')
        archive.chmod(0o600)
        run(sys.executable,str(src.parent/'helseyrker/oppdater.py'),str(archive))
    deploy(patch())
