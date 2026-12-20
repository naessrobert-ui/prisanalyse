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

def choose(paths):
    import shutil
    check(shutil.which('pg_restore'),'pg_restore mangler.')
    options=[]
    for path in paths:
        if not path.is_file():
            continue
        result=sp.run(['pg_restore','-l',str(path)],capture_output=True)
        if result.returncode:
            print(path.name,'kan ikke leses av pg_restore',flush=True)
            continue
        listing=result.stdout.decode('utf8','replace')
        date=re.search(r'Archive created at (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)',listing)
        stamp=date[1] if date else ''
        found=re.findall(r'^\d+;\s+\d+\s+\d+\s+TABLE DATA (\S+) skatt_(vg|ba|personer)\s',listing,re.M)
        print(path.name,stamp,'datatabeller:',sorted(t for _,t in found) or 'ingen',flush=True)
        for schema in ['skatt','public']:
            if sorted(t for s,t in found if s==schema)==sorted(TABLES):
                options.append((stamp,path,schema))
    check(options,'Ingen komplett skattedump. Ingen endringer.')
    _,path,schema=max(options)
    print('Valgt:',path.name,schema,flush=True)
    return path,schema


def extract(path,schema,t,cols,out):
    table='skatt_'+t
    cmd=['pg_restore','--data-only','--no-owner','--no-privileges','-n',schema,'-t',table,'-f','-',str(path)]
    expected=f"COPY {schema}.{table} ("+', '.join(k for k,_ in cols)+") FROM stdin;"
    n=phase=0
    with sp.Popen(cmd,stdout=sp.PIPE,stderr=sp.DEVNULL) as proc:
        try:
            for line in proc.stdout:
                if phase!=1:
                    if line.startswith(b'SET client_encoding'):
                        check(b"'UTF8'" in line,'Krever UTF8')
                    if line.startswith(b'COPY '):
                        check(phase==0 and line.rstrip()==expected.encode(),'Uventede kolonner i '+table)
                        phase=1
                    continue
                if line==b'\\.\n':
                    phase=2
                    continue
                check(line.endswith(b'\n') and b'\r' not in line and b'\0' not in line and
                      line.count(b'\t')==len(cols)-1,'Ugyldig rad i '+table)
                out.write(line)
                n+=1
        finally:
            proc.stdout.close()
        check(proc.wait()==0 and phase==2 and n>0,'Tom eller ufullstendig kopi av '+table)
    print(table,n,'rader fra arkivet',flush=True)
    return n

def transfer(path, schema, cmd, role, oid):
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
                dst = 'skatt.skatt_'+t
                sql(f'CREATE TABLE {dst} ('+', '.join(k+' '+v for k,v in cols)+');')
                sql(f'REVOKE ALL ON {dst} FROM PUBLIC;')
                sql(f'COPY {dst} FROM STDIN;')
                n=extract(path,schema,t,cols,p.stdin)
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
        home=Path.home()
        path,schema=choose([home/'backup/regnskap/regnskap_20261217_180636.dump',home/'migrering/regnskap.dump'])
        if path:
            sp.run(['sudo','-v'],check=True)
            cmd=['sudo','-n','-u','postgres','psql','-X','-q','-v','ON_ERROR_STOP=1','-h','/var/run/postgresql','-p',str(int(port)),'-d','regnskap']
            transfer(path,schema,cmd,role,oid)
        for t in TABLES:
            print(t,web.execute(f'SELECT count(*) FROM skatt.skatt_{t}').fetchone()[0])
        for t in ['vg','ba']:
            print(t,'år',web.execute(f'SELECT min(aar),max(aar) FROM skatt.skatt_{t}').fetchone())
        web.execute("SELECT navn_sok FROM skatt.skatt_personer WHERE navn_sok LIKE 'robert%' LIMIT 1")
        print('OK – alle tre tabellene er lesbare via nettjenestens forbindelse.')
if __name__=='__main__':
    try:
        main()
    except Exception as e:
        raise SystemExit('Stoppet: '+type(e).__name__+' '+str(getattr(e,'sqlstate',''))+'. Kontroller status før nytt forsøk.')
