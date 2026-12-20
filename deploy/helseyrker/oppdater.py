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

from les import read,groups,payload
from collections import Counter
import psycopg
import re

def apply_db(conn,path,run_sql):
    original,new,links=read(path)
    if conn.execute('SELECT count(*) FROM skatt.yrkesoek_2025 WHERE id<100000').fetchone()[0]!=5995:
        sys.exit('Uventet versjon av første yrkesparti. Ingen endringer.')
    profiles=groups(new,conn)
    sql=(src/'last.sql').read_text()
    for token,rows in [('@RAW@',new),('@LINKS@',links),('@GROUPS@',profiles)]:
        sql=sql.replace(token,payload(rows))
    run_sql(sql)
    summary=conn.execute("SELECT yrke,count(*),count(*) FILTER (WHERE koblet) FROM skatt.yrker_med_aar WHERE yrke IN ('lege · 2024','tannlege · 2024','tannlege · 2023','fastlege','forvalter') GROUP BY yrke ORDER BY 1").fetchall()
    print('Yrkesliste, oppføringer, treff med like skattetall',*summary,sep='\n')
    if len(summary)!=5:raise RuntimeError('Avvik etter import')
    print('Alle år, oppføringer og yrke/år',conn.execute('SELECT count(*),count(distinct yrke) FROM skatt.yrker_med_aar').fetchone())

def setup():
    pid=sp.check_output(['systemctl','--user','show',service,'-p','MainPID','--value'],text=True).strip()
    env=dict(x.split('=',1) for x in Path('/proc',pid,'environ').read_bytes().decode().split('\0') if '=' in x)
    url=next(env[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if env.get(k))
    with psycopg.connect(url,connect_timeout=5,autocommit=True) as c:
        c.read_only=True
        role,port,local=c.execute("SELECT current_user,current_setting('port'),inet_server_addr() IS NULL OR inet_server_addr() IN ('127.0.0.1','::1')").fetchone()
        if not local or c.info.dbname!='regnskap' or role=='postgres' or c.info.host not in ('localhost','127.0.0.1','::1','/var/run/postgresql',''):
            sys.exit('Uventet PostgreSQL-forbindelse')
        def send(sql):
            run('sudo','-v')
            sp.run(['sudo','-n','-u','postgres','psql','-Xq','-h','/var/run/postgresql','-p',str(int(port)),
               '-d','regnskap','-v','ON_ERROR_STOP=1','-v','webrole='+role],input=sql.encode(),check=True)
        apply_db(c,Path(sys.argv[1]).expanduser(),send)

def patch():
    route=root/'skatt_routes.py'
    tpl=root/'templates/skatt.html'
    py=route.read_text()
    html=tpl.read_text()
    if 'yrker_med_aar' in py:
        sys.exit('Utvidelsen er allerede installert.')
    def edit(s,a,b):
        if s.count(a)!=1:raise SystemExit('Annen versjon ved '+a[:65]+' (ingen endringer)')
        return s.replace(a,b)
    py=edit(py,'FROM skatt.yrkesoek_2025 GROUP BY yrke','FROM skatt.yrker_med_aar GROUP BY yrke')
    py=edit(py,'firma,rolle,kilder,koblet,avvik FROM skatt.yrkesoek_2025 WHERE yrke=?',
        "coalesce(firma,kommune) AS firma,rolle,kilder,koblet,avvik FROM skatt.yrker_med_aar WHERE yrke=?")
    if "if mode!='skatt':" in py:
        py=edit(py,"if mode!='skatt':","if mode!='skatt' and ' · ' in q.get('yrke',''): abort(400)\n        if mode!='skatt':")
    py=edit(py,"return rader[0]['detaljer'] if rader else []",'''extra=_sporring("SELECT DISTINCT aar,yrke,firma,kilder FROM skatt.yrke_parti2 WHERE koblet AND navn_sok=? AND fodselsaar=? ORDER BY aar DESC",(nokkel,fodselsaar)) or []
        base=[str(t)+" (2025)" for t in rader[0]['detaljer']] if rader else []
        return base+[" · ".join(str(x) for x in [r["yrke"],r["firma"],r["kilder"],r["aar"]] if x) for r in extra]''')
    py=edit(py,"SELECT navn,fodselsaar,detaljer,status,inntekt,formue,skatt FROM skatt.yrke_profiler_2025 WHERE status<>'treff' AND ",
        """SELECT navn,fodselsaar,detaljer,status,inntekt,formue,skatt,aar FROM (SELECT id,navn_sok,navn,fodselsaar,detaljer,status,inntekt,formue,skatt,aar FROM skatt.yrke_profiler_2025 WHERE status<>'treff' UNION ALL SELECT id,navn_sok,navn,fodselsaar,jsonb_build_array(concat_ws(' · ',yrke,firma,kommune,kilder)),CASE WHEN avvik THEN 'kilderad' ELSE 'tillegg' END,inntekt,formue,skatt,aar FROM skatt.yrke_parti2 WHERE NOT koblet) samlet WHERE """)
    py=edit(py,'ORDER BY (navn_sok=?) DESC,navn_sok,fodselsaar,id LIMIT 20','ORDER BY (navn_sok=?) DESC,navn_sok,fodselsaar,aar DESC,id LIMIT 20')
    html=html.replace('Yrkeslister 2025 · "+p.yrker','Yrkeslister · "+p.yrker').replace("Yrkeslister 2025 · '+(t.fodselsaar","Yrkeslister '+esc(t.aar)+' · '+(t.fodselsaar")
    html=html.replace('Yrkeslister · 2025','Yrkeslister').replace('Yrker · 2025','Yrker').replace('yrkeKnapp.textContent="Yrker 2025"','yrkeKnapp.textContent="Yrker"')
    html=edit(html,'esc(t.detaljer[0])','esc(t.aar)+" · "+esc(t.detaljer[0])')
    html=edit(html,'const yrkeTittel=s=>s.charAt(0).toUpperCase()+s.slice(1);','const yrkeTittel=s=>s.charAt(0).toUpperCase()+s.slice(1)+(s.includes(" · ")?"":" · 2025");')
    html=edit(html,'const ord=q.toLowerCase().trim();','const ord=q.toLowerCase().trim().replace(/leger$/,"lege");')
    html=edit(html,'const treff=yrkesvalg.filter','const treff=yrkesvalg.slice().sort((a,b)=>Number(b.yrke.startsWith(ord))-Number(a.yrke.startsWith(ord))).filter')
    html=html.replace('Navn, firma, rolle eller fødselsår','Navn, firma, kommune eller fødselsår')
    html=html.replace('["firma","Firma"]','["firma","Firma / kommune"]')
    html=edit(html,'const token=++seq;', '''const token=++seq;''' + ('''
      if(sel.value.includes(" · ") && mode!=="skatt"){mode="skatt";sort="inntekt";desc=true;page=0;}''' if 'extra.style.display=sel.value' in html else ''))
    html=html.replace('extra.style.display=sel.value?', 'extra.style.display=sel.value&&!sel.value.includes(" · ")?')
    html=edit(html,'Utvalgte medielister.', '''Utvalgte medielister. '+(sel.value.startsWith("lege · 2024")?"E24s 2 000 høyeste inntekter i legeutvalget. ":sel.value.startsWith("tannlege · ")?"E24s utvalg over to millioner i inntekt. ":sel.value==="fastlege"?"Lokalt utvalg fra Oppegård Avis. ":"")+' ''')
    from jinja2 import Environment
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
    print('Yrkeslister med flere år installert. Last inn siden på nytt.')

if __name__=='__main__':
    if len(sys.argv)!=2: sys.exit('Angi én ZIP-fil.')
    files=patch()
    before={p:p.read_bytes() for p in files}
    setup()
    if any(p.read_bytes()!=v for p,v in before.items()):sys.exit('Nettsiden ble endret under import. Kjør på nytt.')
    deploy(files)
    if (root/'eiertall.py').exists():
        sp.run(['systemctl','--user','start','--no-block','eiertall2025.service'])
