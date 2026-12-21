"""Bygg 2025-registeret i lokal PostgreSQL i én transaksjon."""
import sys,os,json,subprocess as sp,secrets,tempfile,time
from pathlib import Path
ROOT=Path(__file__).resolve().parent
STATE=Path.home()/'.local/state/norges-eiere-2025'
KEY=STATE/'jobb.key'
ROLE='eierjobb_2025'
WEB='prisanalyse-pi-test.service'
def ctl(*args):
    sp.run(['systemctl','--user',*args],check=True)
def put(p,b):
    with tempfile.NamedTemporaryFile(dir=p.parent,delete=False) as tmp:tmp.write(b)
    os.chmod(tmp.name,p.stat().st_mode&0o777 if p.exists() else 0o600)
    os.replace(tmp.name,p)
def setup():
    if KEY.exists():return
    key=secrets.token_hex(32)
    # Kun den lokale jobben får skriverett i det nye skjemaet.
    sql=f"""
BEGIN;
SET LOCAL password_encryption='scram-sha-256';
CREATE ROLE {ROLE} LOGIN PASSWORD '{key}' CONNECTION LIMIT 2;
CREATE SCHEMA eierskap AUTHORIZATION {ROLE};
REVOKE ALL ON SCHEMA eierskap FROM PUBLIC;
GRANT USAGE ON SCHEMA public,skatt,regnskap_v2 TO {ROLE};
GRANT SELECT ON public.shareholder_orgnr_import,public.regnskap_siste,
regnskap_v2.entydige,skatt.skatt_vg,skatt.skatt_ba TO {ROLE};
GRANT TEMP,CONNECT ON DATABASE regnskap TO {ROLE};
GRANT USAGE ON SCHEMA eierskap TO prisanalyse_web;
COMMIT;
"""
    sp.run(['sudo','-v'],check=True)
    # Oppbevar nøkkelen før transaksjonen i tilfelle forbindelsen brytes etter COMMIT.
    pending=STATE/'jobb.pending'
    if pending.exists():
        raise SystemExit('Uavklart tidligere oppsett. Kontroller jobbrollen før nytt forsøk.')
    put(pending,key.encode())
    result=sp.run(['sudo','-n','-u','postgres','psql','-Xq','-v','ON_ERROR_STOP=1','-d','regnskap'],input=sql,text=True,stderr=sp.PIPE)
    if result.returncode:
        if result.returncode==3:pending.unlink()
        raise SystemExit(result.stderr.replace(key,'[skjult]'))
    os.replace(pending,KEY)
def metrics():
    expr={k:'v.'+k for k in 'equity profit sales ebit divs avg3 val val3'.split()}
    expr['gain']='(v.val-greatest(0,v.equity))'
    return ',\n'.join(f'round(sum(o.share*{v})) AS {k}, count(o.share*{v}) AS n_{k}' for k,v in expr.items())
def build(rebuild=False):
    import psycopg
    from psycopg.rows import dict_row
    with psycopg.connect(dbname='regnskap',host='127.0.0.1',user=ROLE,password=KEY.read_text().strip(),row_factory=dict_row,connect_timeout=8) as c:
        def one(sql):return c.execute(sql).fetchone()
        def exists(table):return one("SELECT to_regclass('eierskap."+table+"') IS NOT NULL AS ok")['ok']
        def script(filename):
            queries=[q.strip() for q in (ROOT/filename).read_text().replace('METRICS',metrics()).split(';') if q.strip()]
            for i,q in enumerate(queries,1):
                stamp=time.monotonic()
                print(f'{filename} {i}/{len(queries)}  {q.splitlines()[0][:100]}',flush=True)
                if q.startswith(('CREATE TABLE eierskap.poster_2025 AS','CREATE TABLE eierskap.ny_personsum AS')):
                    plan=c.execute('EXPLAIN (COSTS ON) '+q).fetchall()
                    for step in plan:
                        print(step['QUERY PLAN'][:220],flush=True)
                result=c.execute(q)
                print(f'  OK {time.monotonic()-stamp:.1f} s  {result.statusmessage}',flush=True)
        c.execute("SET SESSION search_path=pg_catalog,pg_temp")
        c.execute("SET SESSION jit=off")
        c.execute("SET SESSION work_mem='32MB'")
        c.execute("SET SESSION max_parallel_workers_per_gather=1")
        c.execute("SET SESSION lock_timeout='10s'")
        c.execute("SET SESSION statement_timeout='75min'")
        if not one('SELECT pg_try_advisory_lock(2025123102) AS ok')['ok']:raise RuntimeError('Jobben kjører')
        prev=one('SELECT * FROM eierskap.status_2025') if exists('status_2025') else None
        if rebuild or not exists('kilde_2025'):
            print('Beregner direkte eierandeler',flush=True)
            for t in ('kilde_2025','poster_2025','person_2025'):
                if exists(t):c.execute('DROP TABLE eierskap.'+t)
            c.execute('SET LOCAL enable_nestloop=off')
            script('base.sql')
            check=one('''SELECT (SELECT count(*) FROM candidates) AS src,
                        (SELECT count(*) FROM eierskap.poster_2025) AS dst,
                        (SELECT count(*) FROM eierskap.person_2025) AS people,
                        (SELECT max(id) FROM candidates) AS max_id''')
            print('Kontroll av eierposter',dict(check),flush=True)
            if not check['people'] or check['people']!=check['max_id'] or check['src']!=check['dst']:
                raise RuntimeError('Avvik i antall personer eller poster')
            if not prev and not rebuild:
                # Ingen tidligere publisert versjon. Behold kontrollert grunnlag ved feil i neste fase.
                c.commit()
                print('Eiergrunnlag lagret. Kan gjenbrukes ved omstart.',flush=True)
            else:
                c.execute('SET LOCAL enable_nestloop=on')
        k=one('SELECT * FROM eierskap.kilde_2025')
        if k['nrows']!=one('SELECT count(*) AS n FROM public.shareholder_orgnr_import WHERE aar=2025')['n']:
            raise RuntimeError('Aksjonærgrunnlaget er endret. Kjør full oppdatering.')
        print('Rader i aksjonærregisteret',k['nrows'],flush=True)
        print('Beregner selskapsverdier og kobler skatt',flush=True)
        script('financial.sql')
        from kobling import build_links
        expected_links=build_links(c)
        quality=one('''SELECT count(*) FILTER(WHERE wrong_year) AS periodemiks,
            count(*) FILTER(WHERE scale_balance OR scale_source OR large_jump) AS sjekk_skala,
            count(*) FILTER(WHERE enhetsjustert) AS justerte FROM eierskap.ny_avvik''')
        print('Kildekontroll',quality,flush=True)
        print('PAAHOLDING',one("SELECT profit,equity,val,enhetsjustert FROM eierskap.ny_verdi WHERE org='931198920'"),flush=True)
        if exists('avvik_2025'):c.execute('DROP TABLE eierskap.avvik_2025')
        c.execute('ALTER TABLE eierskap.ny_avvik RENAME TO avvik_2025')
        c.execute('SET LOCAL enable_nestloop=off')
        script('totals.sql')
        c.execute('SET LOCAL enable_nestloop=on')
        script('fleks.sql')
        import utenaar
        utenaar.build(c)
        report=one("""SELECT count(*) FILTER(WHERE tier=1) AS sannsynlige,
            count(*) FILTER(WHERE tier=2) AS mulige,
            count(wageplus) FILTER(WHERE tier=1) AS ekstra_begge_sannsynlige,
            count(wageplus) FILTER(WHERE tier=2) AS ekstra_begge_mulige,
            count(*) AS rader,count(taxmatch) AS treff,
            (SELECT count(*) FROM alternatives) AS forventet FROM eierskap.ny_fleks""")
        print('Utvidet kobling',report,flush=True)
        if report['rader']!=report['forventet'] or report['treff']!=report['rader']:
            raise RuntimeError('Feil i alternative koblinger')
        print('Mangler i standardutvalget',one("""SELECT
            count(*) FILTER(WHERE wage IS NULL AND n_profit=posts) AS kun_lonn_mangler,
            count(*) FILTER(WHERE wage IS NOT NULL AND n_profit<posts) AS kun_resultat_mangler,
            count(*) FILTER(WHERE wage IS NULL AND n_profit<posts) AS begge_mangler
            FROM eierskap.ny_personsum WHERE taxmatch IS NOT NULL"""),flush=True)
        stats=one('SELECT * FROM eierskap.ny_status')
        if stats['skatt']!=expected_links:raise RuntimeError('Avvik i koblinger')
        print('Inntjeningsdekning',one('''SELECT count(wageplus) AS begge_tall,
            count(wageplus) FILTER(WHERE taxmatch LIKE 'Mulig treff%') AS nye_med_begge
            FROM eierskap.ny_personsum'''),flush=True)
        print('Kontroll',json.dumps(stats,default=str),flush=True)
        if min(stats[x] for x in ['persons','companies','complete','earnings','majority'])<1:raise RuntimeError('Ufullstendig grunnlag')
        if prev and any(5*stats[x] < 4*prev[x] for x in ['persons','complete','earnings','companies']):
            raise RuntimeError('Dekningen falt mer enn 20 prosent. Beholder forrige versjon.')
        if one('SELECT EXISTS(SELECT FROM eierskap.ny_personsum WHERE val<0 OR val3<0 OR gain<0 OR biggest>1 OR n_val>posts) AS bad')['bad']:
            raise RuntimeError('Ugyldige verdier')
        if not stats['known_positions'] or 2*stats['known_positions'] < stats['positions']:
            raise RuntimeError('Kontroller nevnerne i aksjeregisteret før publisering.')
        if one('SELECT EXISTS(SELECT FROM eierskap.poster_2025 WHERE share IS NOT NULL GROUP BY org HAVING sum(share)>1.000001) AS bad')['bad']:
            raise RuntimeError('Summert eierandel overstiger 100 prosent.')
        for key in 'val profit equity sales ebit val3 gain scenario wageplus avg3 divs'.split():
            print('Indekserer',key,flush=True)
            c.execute(f'CREATE INDEX ON eierskap.ny_personsum ({key} DESC NULLS LAST,id)')
        c.execute('ANALYZE eierskap.ny_personsum')
        for a,b in [('ny_verdi','selskapsverdi_2025'),('ny_personsum','person_arsdata_2025'),('ny_status','status_2025'),('ny_fleks','fleks_2025'),('ny_utenaar','utenaar_2025')]:
            if exists(b):c.execute('DROP TABLE eierskap.'+b)
            c.execute(f'ALTER TABLE eierskap.{a} RENAME TO {b}')
            c.execute(f'GRANT SELECT ON eierskap.{b} TO prisanalyse_web')
        c.execute('GRANT SELECT ON eierskap.poster_2025 TO prisanalyse_web')
    print('Registeret er oppdatert')
    for label,key in [('Personkandidater','persons'),('Minst 50 prosent','majority'),('Heleide selskaper, antall eiere','sole'),('Eier selskap med andre aksjeposter','via'),('Selskaper med verdi','covered'),('Selskaper totalt','companies'),('Full verdidekning','complete'),('Delvis verdidekning','partial'),('Mulige skattetreff','skatt')]:
        print(label,stats[key])
def geography(site):
    import urllib.request
    source=site/'data/skatt'
    towns=json.loads((source/'kommune_aggregater.json').read_bytes())['kommuner']
    codes={k:v['kommune'] for k,v in json.loads((source/'postnr_aggregater.json').read_bytes())['postnr'].items()
           if v.get('kommune') in towns}
    # Små kommuner uten postnummer i skattekartet.
    for post,k in [('8064','1856'),('8976','1816')]:
        if k in towns:codes.setdefault(post,k)
    # Supplement the tax map with the postal register, including small locations.
    url=('https://www.bring.no/tjenester/adressetjenester/postnummer/_/attachment/download/'
         '7f0186f6-cf90-4657-8b5b-70707abeb789%3Aed8459a73f8910dec4850d7529cf8ac3d122c5ad/Postnummerregister-ansi.txt')
    try:
        with urllib.request.urlopen(url,timeout=12) as response:
            lines=response.read(2000000).decode('latin1').splitlines()
        extra={v[0]:v[2] for v in (line.split('\t') for line in lines)
               if len(v)>=4 and len(v[0])==4 and v[0].isascii() and v[0].isdigit() and v[2] in towns}
        if len(extra)<3000 or extra.get('5019')!='4601':raise ValueError('Ukjent postnummerformat')
        codes.update(extra)
    except (OSError,ValueError) as err:
        print('Bring utilgjengelig, bruker skattekart og eventuell lokal kopi',type(err).__name__)
        cache=site/'norges_eiere_post.json'
        if cache.exists():
            for k,v in json.loads(cache.read_bytes()).items():
                if k in towns:codes.update(dict.fromkeys(v[1],k))
    areas={}
    for post,k in sorted(codes.items()):
        areas.setdefault(k,[towns[k]['navn'],[]])[1].append(post)
    if not areas:raise RuntimeError('Mangler postnummer')
    print('Geografi:',len(codes),'postnumre,',len(areas),'kommuner. Mangler:',[towns[k]['navn'] for k in towns.keys()-areas.keys()])
    return json.dumps(areas,ensure_ascii=False).encode()

def activate():
    from jinja2 import Environment
    site=Path.cwd()
    mod=site/'norges_eiere_2025.py'
    route=site/'skatt_routes.py'
    tpl=site/'templates/skatt.html'
    code=route.read_text()
    html=tpl.read_text()
    js=(ROOT/'eiere.js').read_text()
    anchor='  let sokNr = 0;'
    existing='register_norges_eiere_2025' in code
    if existing:
        import hashlib
        first=';(()=>{\nconst start=document.createElement("button");\nstart.type="button";start.textContent="Norges eiere 2025";'
        if not mod.exists() or html.count(first)!=1:raise RuntimeError('Ukjent installasjon')
        i=html.index(first)
        end='\n};\n})();\n'
        j=html.index(end,i)+len(end)
        if (html[i:j]!=js and hashlib.sha256(html[i:j].encode()).hexdigest() not in ('e4273a6dfc899e692936ca051f26c346c52aa2a2a125ca6a96ed7c3ea07b44a9','450eeeb84a100d155664cd643bb2544355ed97866e7b1c317bf5e1ade4e9a916','d6609e2e3bba817194b489c04f494285fa3bc0dc2a1396ee8a8c075c9646cf5f')
            or mod.read_bytes()!=(ROOT/'api.py').read_bytes() and hashlib.sha256(mod.read_bytes()).hexdigest() not in ('2479fd101b35d22449918ec44797fca4c1ffd132c755148b5ff2788c7b7944fe','1ce171a9ee0a409998c97369c0816151a422bfe1a11e609c10654de2d422bbb8','52a5403db74ec09fa70f0cb03f0736f0166becbec26b42bed9d46ba872d164e3')):
            raise RuntimeError('Lokale endringer i Norges eiere. Avbryter.')
        html=html[:i]+js+html[j:]
    else:
        if mod.exists() or html.count(anchor)!=1 or 'register_eiertall' not in code or 'function esc(' not in html:
            raise RuntimeError('Annen skatteversjon. Registeret er klart, selve nettet er uendret.')
        code+='\nfrom norges_eiere_2025 import register as register_norges_eiere_2025\nregister_norges_eiere_2025(skatt_bp)\n'
        html=html.replace(anchor,anchor+'\n'+js)
    Environment().parse(html)
    compile(code,str(route),'exec')
    files={site/'norges_eiere_post.json':geography(site),mod:(ROOT/'api.py').read_bytes(),tpl:html.encode()}
    if not existing:files[route]=code.encode()
    backup=Path(tempfile.mkdtemp(prefix='backup-',dir=STATE))
    old={p:p.read_bytes() if p.exists() else None for p in files}
    for p,v in old.items():
        if v is not None:(backup/p.name).write_bytes(v)
    print('Sikkerhetskopi',backup,flush=True)
    def status(api=False):
        return sp.run(['curl','--max-time','4','-s','-o','/dev/null','-w','%{http_code}']+
            (['-H','Content-Type: application/json','-d','{}'] if api else [])+
            ['http://127.0.0.1:8800/skatt/'+('api/norges-eiere-2025' if api else '')],capture_output=True).stdout
    denied=(b'302',b'303',b'401',b'403',b'307',b'308')
    if status() not in denied:raise RuntimeError('Kunne ikke verifisere tilgangskontroll før installasjon')
    try:
        for p,v in files.items():put(p,v)
        sp.run([sys.executable,'-c','import skatt_routes; from flask import Flask; a=Flask("test"); a.register_blueprint(skatt_routes.skatt_bp); assert any(r.rule=="/skatt/api/norges-eiere-2025" for r in a.url_map.iter_rules())'],check=True)
        ctl('restart',WEB)
        for _ in range(40):
            time.sleep(1)
            if status() in denied and status(True) in denied:break
        else:raise RuntimeError('Kunne ikke bekrefte tilgangskontroll på siden og API-et')
        ctl('is-active','--quiet',WEB)
    except BaseException:
        for p,v in old.items():
            if not p.exists() or p.read_bytes()!=files[p]:continue
            if v is None:p.unlink()
            else:put(p,v)
        ctl('restart',WEB)
        raise
    print('Norges eiere 2025 er aktivert',flush=True)

def install():
    import psycopg,jinja2
    sp.run([sys.executable,str(ROOT/'test_register.py')],check=True)
    site=Path.cwd()
    if not (site/'eiertall.py').exists() or not (site/'skatt_routes.py').exists():
        raise SystemExit('Kjør fra prisanalyse-pi-test')
    ctl('is-active','--quiet',WEB)
    setup()
    units=Path.home()/'.config/systemd/user'
    units.mkdir(exist_ok=True,parents=True)
    job='norges-eiere-2025.service'
    timer='norges-eiere-2025.timer'
    put(units/job,f"""[Unit]
Description=Norges eiere 2025
After={WEB}
[Service]
Type=oneshot
WorkingDirectory={site}
ExecStart={site}/.venv/bin/python -u {ROOT}/job.py run
UMask=0077
Nice=12
TimeoutStartSec=3h
""".encode())
    put(units/timer,b"""[Unit]
Description=Nattlig beregning av eiertall for alle
[Timer]
OnCalendar=*-*-* 05:45:00
Persistent=true
[Install]
WantedBy=timers.target
""")
    ctl('daemon-reload')
    ctl('start','--no-block',job)
    print('Beregning startet. Se journalctl --user -u norges-eiere-2025.service -f')

if __name__=='__main__':
    os.umask(0o077)
    STATE.mkdir(mode=0o700,parents=True,exist_ok=True)
    if sys.argv[1:]==['install']:install()
    elif sys.argv[1:]==['run']:
        build()
        if not (STATE/'aktivert').exists():
            activate()
            ctl('enable','--now','norges-eiere-2025.timer')
            put(STATE/'aktivert',b'2025')
        print('Klar. Nattlig oppdatering kl. 05.45.')
    elif sys.argv[1:]==['web']:activate()
    elif sys.argv[1:]==['full']:build(True)
    else:raise SystemExit('Velg install, run, web eller full')
