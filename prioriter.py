"""Flytt ventende førstegangsoppslag for eiertall frem i lokal importkø."""
import os
import re
import subprocess as sp
import sys
from pathlib import Path

PSQL=['sudo','-u','postgres','psql','-X','-v','ON_ERROR_STOP=1','-P','pager=off','-d','regnskap']
START="""
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL lock_timeout = '4s';
SET LOCAL statement_timeout = '90s';
"""
REPORT="""
SELECT count(*) AS opprinnelig_prioritert,
       count(*) FILTER (WHERE k.status='ok') AS ferdige,
       count(*) FILTER (WHERE k.status='venter' AND k.forsok=0) AS uprøvd,
       count(*) FILTER (WHERE k.status='venter' AND k.forsok>0) AS nytt_forsøk,
       count(*) FILTER (WHERE k.status NOT IN ('ok','venter')) AS andre
FROM regnskap_v2.eiertall_ko_2025 b JOIN regnskap_v2.importko k USING(orgnr);
"""
UNDO="""
WITH restored AS (
 UPDATE regnskap_v2.importko k SET neste=b.opprinnelig
 FROM regnskap_v2.eiertall_ko_2025 b
 WHERE k.orgnr=b.orgnr AND k.status='venter' AND k.forsok=0
 AND k.sist IS NULL AND k.merknad IS NULL AND k.neste=b.prioritert
 RETURNING k.orgnr
)
SELECT count(*) AS tilbakeført FROM restored;
"""
def plan(orgs,apply):
    if not orgs or not all(re.fullmatch('[0-9]{9}',o) for o in orgs):
        raise ValueError('Tom eller ugyldig selskapsliste')
    sql=START+"""
CREATE TEMP TABLE kandidater(orgnr text PRIMARY KEY) ON COMMIT DROP;
COPY kandidater(orgnr) FROM STDIN;
"""+'\n'.join(sorted(orgs))+'\n\\.\n'+"""
ANALYZE kandidater;
SELECT count(*) AS selskaper,
 count(*) FILTER (WHERE k.status='ok') AS ferdige,
 count(*) FILTER (WHERE k.orgnr IS NULL) AS utenfor_kø,
 count(*) FILTER (WHERE k.status='venter' AND k.forsok>0) AS nye_forsøk
FROM kandidater c LEFT JOIN regnskap_v2.importko k USING(orgnr);
CREATE TEMP TABLE flytt ON COMMIT DROP AS
 SELECT k.orgnr,k.neste AS opprinnelig,
        timestamptz '2000-01-01 00:00:00+00' AS prioritert
 FROM regnskap_v2.importko k JOIN kandidater c USING(orgnr)
 WHERE k.status='venter' AND k.forsok=0 AND k.merknad IS NULL AND k.sist IS NULL
 AND k.neste<=now() AND k.neste>timestamptz '2000-01-01 00:00:00+00';
SELECT count(*) AS aktuelle, round(count(*)/1184.0,1) AS timer_ved_1184_per_time FROM flytt;
"""
    if not apply:
        return sql+'ROLLBACK;\n'
    return sql+"""
CREATE TABLE regnskap_v2.eiertall_ko_2025 (
 orgnr text PRIMARY KEY, opprinnelig timestamptz NOT NULL, prioritert timestamptz NOT NULL
);
REVOKE ALL ON regnskap_v2.eiertall_ko_2025 FROM PUBLIC;
WITH changed AS (
 UPDATE regnskap_v2.importko k SET neste=f.prioritert FROM flytt f
 WHERE k.orgnr=f.orgnr AND k.neste=f.opprinnelig AND k.status='venter'
 AND k.forsok=0 AND k.sist IS NULL AND k.merknad IS NULL
 RETURNING k.orgnr,f.opprinnelig,f.prioritert
)
INSERT INTO regnskap_v2.eiertall_ko_2025 SELECT * FROM changed;
DO $$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM regnskap_v2.eiertall_ko_2025) THEN
   RAISE EXCEPTION 'Ingen aktuelle oppslag. Ingen endring.';
 END IF;
END $$;
"""+REPORT+'COMMIT;\n'

def collect(e,conn):
    # Bruk nøyaktig samme kandidater som i den installerte nattjobben.
    class Found(Exception): pass
    def take(orgs):
        raise Found(orgs)
    try:
        e.build(None,e.sources(conn),e.owners(),take)
    except Found as result:
        return result.args[0]
    raise RuntimeError('Ukjent eiertall-versjon')

def main(mode):
    if mode in ('status','angre'):
        sql=START+(UNDO if mode=='angre' else '')+REPORT+'COMMIT;\n'
    elif mode in ('sjekk','prioriter'):
        sys.path.insert(0,str(Path.cwd()))
        import eiertall as e
        import psycopg
        pid=sp.check_output(['systemctl','--user','show',e.WEB,'-p','MainPID','--value'],text=True).strip()
        env=dict(x.split('=',1) for x in Path('/proc',pid,'environ').read_bytes().decode().split('\0') if '=' in x)
        for k,v in env.items():
            if k.startswith(('DB','AWS_','SHAREHOLDER_','REGNSKAP_','DATABASE_URL','SKATT_')) or k=='REGION':
                os.environ[k]=v
        url=next(env[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if env.get(k))
        with psycopg.connect(url,connect_timeout=8) as conn:
            conn.read_only=True
            if conn.info.dbname!='regnskap' or conn.info.host not in ('127.0.0.1','localhost','::1','/var/run/postgresql',''):
                raise RuntimeError('Forventet lokal regnskap-database')
            orgs=collect(e,conn)
            port=str(int(conn.info.port))
        sql=plan(orgs,mode=='prioriter')
        sp.run(PSQL+['-p',port],input=sql,text=True,check=True)
        return
    else:
        raise SystemExit('Bruk sjekk, prioriter, status eller angre')
    sp.run(PSQL,input=sql,text=True,check=True)

if __name__=='__main__':
    main(sys.argv[1] if len(sys.argv)==2 else 'sjekk')
