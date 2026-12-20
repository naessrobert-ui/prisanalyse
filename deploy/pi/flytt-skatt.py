"""Engangsimport til Pi. Kjør som vanlig bruker med prosjektets Python."""
import re
import subprocess as sp
from pathlib import Path
import psycopg
from psycopg.conninfo import conninfo_to_dict

TABLES = {
    "vg": [
        ("aar", "smallint"), ("kommune", "text"), ("navn", "text"), ("fodselsaar", "smallint"),
        ("inntekt", "bigint"), ("formue", "bigint"), ("skatt", "bigint"), ("formuesskatt", "bigint"),
        ("personinntekt_est", "bigint"), ("finansinntekt_est", "bigint"), ("effektiv_skatt", "real"),
        ("profil", "text"), ("p_inntekt", "smallint"), ("p_formue", "smallint"), ("p_skatt", "smallint"),
        ("navn_sok", "text"),
    ],
    "ba": [
        ("aar", "smallint"), ("postnummer", "text"), ("plass", "smallint"), ("navn", "text"),
        ("fodselsaar", "smallint"), ("inntekt", "bigint"), ("formue", "bigint"), ("skatt", "bigint"),
        ("formuesskatt", "bigint"), ("personinntekt_est", "bigint"), ("finansinntekt_est", "bigint"),
        ("effektiv_skatt", "real"), ("profil", "text"), ("navn_sok", "text"),
    ],
    "personer": [
        ("navn_sok", "text"), ("fodselsaar", "smallint"), ("navn", "text"), ("forste_aar", "smallint"),
        ("siste_aar", "smallint"), ("antall", "integer"), ("kommune", "text"), ("postnummer", "text"),
    ],
}
PG_INDEKSER = (
    ("vg_aar_kommune", "vg", "(aar, kommune)"),
    ("vg_person", "vg", "(navn_sok, fodselsaar)"),
    ("ba_aar_postnr", "ba", "(aar, postnummer)"),
    ("ba_person", "ba", "(navn_sok, fodselsaar)"),
    ("personer_navn", "personer", "(navn_sok text_pattern_ops)"),
)



def check(ok, message):
    if not ok:
        raise SystemExit(message)

def diagnose(e):
    msg=str(e).lower()
    for words,reason in [
        (('could not translate','getaddrinfo','name or service','name resolution','nodename'),'DNS-oppslag feilet'),
        (('timeout','timed out'),'Tidsavbrudd ved tilkobling'),
        (('refused',),'Tilkoblingen ble avvist'),
        (('unreachable','no route'),'Ingen nettverksrute'),
        (('no password','password authentication','authentication failed','password failed'),'Innlogging feilet eller passord mangler'),
        (('pg_hba','permission denied'),'Tilgang nektet'),
        (('certificate','ssl','tls'),'Feil i kryptert forbindelse'),
        (('does not exist',),'Ukjent database eller rolle'),
        (('starting up','shutting down','recovery mode'),'Databasen er under oppstart eller stans'),
        (('closed','reset by peer'),'Serveren lukket forbindelsen')]:
        if any(w in msg for w in words):
            return reason
    return 'Uklassifisert feil'

def status(host):
    import shutil,json
    if not shutil.which('aws'):
        print('AWS CLI mangler. RDS-status er ukjent.')
        return
    region=host.split('.')[-4]
    if not re.fullmatch(r'[a-z]{2}-[a-z]+-\d+',region):
        return
    try:
        raw=sp.check_output(['aws','rds','describe-db-instances','--region',region,'--output','json'],
              timeout=15,stderr=sp.DEVNULL,stdin=sp.DEVNULL)
        for entry in json.loads(raw)['DBInstances']:
            if entry.get('Endpoint',{}).get('Address')==host:
                state=entry['DBInstanceStatus']
                if re.fullmatch('[a-z-]+',state):
                    print('RDS-status:',state)
                return
        print('Fant ikke adressen i RDS-oversikten for denne AWS-kontoen.')
    except Exception:
        print('Kunne ikke lese RDS-status med AWS CLI.')

def backups(home):
    import os
    found=0
    for root,dirs,files in os.walk(home):
        dirs[:]=[d for d in dirs if d not in ('.git','.venv','.cache','node_modules','venv','__pycache__') and not os.path.ismount(Path(root)/d)]
        for name in files:
            if re.search(r'^(skatt_personer|skatt_dekomp)\.sqlite(\.gz)?$|(?:skatt|regnskap).*\.(dump|backup|pgdump|sql)(\.gz)?$',name,re.I):
                found+=1
                if found<=10:
                    print('Mulig lokal kopi',repr(str((Path(root)/name).relative_to(home))))
    print('Antall mulige lokale kopier:',found)

def source():
    home = Path.home()
    files = list((home/'regnskap-web-backup-g3CfMeaP').rglob('*'))
    files += list((home/'.local/state/prisanalyse-pi-test').glob('*.env*'))
    seen = set()
    hosts = set()
    for f in files:
        if f.is_symlink() or not f.is_file() or f.stat().st_size > 2000000:
            continue
        try:
            lines = f.read_text().splitlines()
        except (OSError, UnicodeError):
            continue
        for line in lines:
            m = re.match(r'^\s*(?:export\s+)?(?:SKATT_|REGNSKAP_)?DATABASE_URL(?:_REGNSKAP)?\s*=\s*(.+)$',line)
            if not m:
                continue
            url = m[1].strip().strip('"\'')
            if url in seen or not url.startswith(('postgres://','postgresql://')):
                continue
            seen.add(url)
            try:
                db = None
                cfg = conninfo_to_dict(url)
                if not re.fullmatch(r'[A-Za-z0-9.-]+\.rds\.amazonaws\.com',cfg.get('host','')):
                    continue
                hosts.add(cfg["host"])
                print("Prøver AWS via",f.name,flush=True)
                db = psycopg.connect(**{k:v for k,v in cfg.items() if k in
                    ('host','port','dbname','user','password')}, sslmode='require',
                    connect_timeout=15, client_encoding='UTF8')
                db.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
                db.read_only = True
                print('AWS-tilkobling OK')
                for schema in ['skatt','public']:
                    if all(db.execute('SELECT to_regclass(%s)',(schema+'.skatt_'+t,)).fetchone()[0]
                           for t in TABLES):
                        for t in TABLES:
                            db.execute(f"SELECT 1 FROM {schema}.skatt_{t} LIMIT 1")
                        return db, schema
                print("Fant ikke alle tre tabellene i skatt eller public.")
                db.close()
            except psycopg.Error as e:
                if db is not None:
                    db.close()
                print('AWS:',type(e).__name__,diagnose(e),e.sqlstate or '')
    for host in hosts:
        status(host)
    backups(home)
    raise SystemExit('Fant ingen tilgjengelig AWS-kilde med alle tre tabellene. Ingen import.')

def transfer(db, schema, cmd, role, oid):
    check(re.fullmatch('[a-zA-Z_][a-zA-Z_0-9]*',role) and role!='postgres','Uventet nettbruker')
    with sp.Popen(cmd,stdin=sp.PIPE,stderr=sp.DEVNULL) as p:
        def sql(s):
            p.stdin.write((s+'\n').encode())
        try:
            sql("BEGIN; SET LOCAL lock_timeout='5s'; SET LOCAL client_encoding='UTF8';")
            sql(f"""DO $$ BEGIN IF (SELECT oid FROM pg_database WHERE datname=current_database()) <> {int(oid)}
            OR EXISTS (SELECT 1 FROM pg_class WHERE relname IN ('skatt_vg','skatt_ba','skatt_personer'))
            THEN RAISE EXCEPTION 'Feil mål eller eksisterende data'; END IF; END $$;""")
            sql('CREATE SCHEMA IF NOT EXISTS skatt;')
            sql(f'GRANT USAGE ON SCHEMA skatt TO "{role}";')
            for t, cols in TABLES.items():
                src = schema+'.skatt_'+t
                dst = 'skatt.skatt_'+t
                n = db.execute(f'SELECT count(*) FROM {src}').fetchone()[0]
                check(n>0, 'Tom kildetabell '+t)
                print(src,n,'rader',flush=True)
                with db.cursor() as cur:
                    cur.execute(f'SELECT * FROM {src} LIMIT 0')
                    check([c.name for c in cur.description]==[k for k,_ in cols], 'Uventede kolonner i '+src)
                    sql(f'CREATE TABLE {dst} ('+', '.join(k+' '+v for k,v in cols)+');')
                    sql(f'REVOKE ALL ON {dst} FROM PUBLIC;')
                    sql(f'COPY {dst} FROM STDIN;')
                    with cur.copy(f'COPY {src} TO STDOUT') as stream:
                        for block in stream:
                            p.stdin.write(block)
                    sql(r'\.')
                sql(f'GRANT SELECT ON {dst} TO "{role}";')
                sql(f"""DO $$ BEGIN IF (SELECT count(*) FROM {dst}) <> {int(n)}
                    THEN RAISE EXCEPTION 'Radavvik'; END IF; END $$;""")
            for idx,t,cols in PG_INDEKSER:
                sql(f'CREATE INDEX skatt_{idx} ON skatt.skatt_{t} {cols};')
            for t in TABLES:
                sql(f'ANALYZE skatt.skatt_{t};')
            sql(f'SET LOCAL ROLE "{role}";')
            for t in TABLES:
                sql(f'SELECT count(*) FROM skatt.skatt_{t};')
            sql('RESET ROLE; COMMIT;')
        finally:
            p.stdin.close()
        check(p.wait()==0,'Lokal SQL-feil. Kontroller status før nytt forsøk.')

def main():
    pid=sp.check_output(['systemctl','--user','show','prisanalyse-pi-test.service','-p','MainPID','--value'],text=True).strip()
    env=dict(x.split('=',1) for x in Path(f'/proc/{pid}/environ').read_bytes().decode().split('\0') if '=' in x)
    url=next(env[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if env.get(k))
    cfg=conninfo_to_dict(url)
    check(cfg.get('host','') in ('','localhost','127.0.0.1','::1','/var/run/postgresql') and not cfg.get('hostaddr'),'Målet er ikke bekreftet lokalt.')
    with psycopg.connect(url,connect_timeout=5,autocommit=True) as web:
        check(web.info.dbname=='regnskap','Feil måldatabase')
        role,oid,port=web.execute("SELECT current_user,oid,current_setting('port') FROM pg_database WHERE datname=current_database()").fetchone()
        check(not web.execute("SELECT 1 FROM pg_class WHERE relname IN ('skatt_personer','skatt_ba','skatt_vg')").fetchone(),'Skattetabeller finnes allerede. Stopper.')
        db,schema=source()
        with db:
            sp.run(['sudo','-v'],check=True)
            cmd=['sudo','-n','-u','postgres','psql','-X','-q','-v','ON_ERROR_STOP=1','-h','/var/run/postgresql','-p',str(int(port)),'-d','regnskap']
            transfer(db,schema,cmd,role,oid)
        for t in TABLES:
            print(t,web.execute(f'SELECT count(*) FROM skatt.skatt_{t}').fetchone()[0])
        print('OK – alle tre tabellene er lesbare via nettjenestens forbindelse.')
if __name__=='__main__':
    try:
        main()
    except Exception as e:
        raise SystemExit('Stoppet: '+type(e).__name__+' '+str(getattr(e,'sqlstate',''))+'. Kontroller status før nytt forsøk.')
