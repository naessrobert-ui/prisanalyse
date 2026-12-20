"""Privat import av 2025-kilder. Kjør fra Pi-prosjektet."""
from collections import Counter, defaultdict
from contextlib import closing
import csv
from io import TextIOWrapper
from pathlib import Path
import sqlite3
import unicodedata
from zipfile import ZipFile

def norm(s):
    return ' '.join(unicodedata.normalize('NFC',s).casefold().split())

def alias(s):
    s=norm(s).replace('ø','oe').replace('æ','ae').replace('å','aa')
    return ''.join(ch for ch in unicodedata.normalize('NFKD',s) if ch.isalnum())

def value(s):
    return None if s in (None,'') else int(s)

def read_archive(path):
    with ZipFile(path) as z:
        info=z.getinfo('skattedata/skattedata-2025-normalisert.csv')
        if info.file_size>20000000:
            raise ValueError('Uventet størrelse')
        with z.open(info) as stream:
            data=list(csv.DictReader(TextIOWrapper(stream,encoding='utf-8-sig'),delimiter=';'))
    if len(data)!=8816 or len({r['kilde_fil'] for r in data})!=28:
        raise ValueError('Uventet samlefil. Kontroller antall rader og kilder.')
    for r in data:
        r['year']=int(r['inntektsar'] or 2025)
        r['n']=norm(r['navn'])
        r['b']=value(r['fodselsar'])
        r['amounts']=tuple(value(r[k]) for k in ('inntekt','formue','skatt'))
        r['job']=r['yrke']
        if r['kilde_fil']=='vg-landslaget-2025.csv' and r['rolle'] not in {
            'Keeper','Forsvar','Midtbane','Kantspiller','Angrep','Midtbane/kantspiller'}:
            r['job']='støtteapparat'
    return data

def compare(data,existing):
    index=defaultdict(set)
    similar=set()
    seen=Counter()
    for year,name,b,*nums in existing:
        if not name:
            continue
        n=norm(name)
        index[int(year),n].add((value(b),tuple(value(x) for x in nums)))
        similar.add((int(year),alias(n)))
        seen[int(year)]+=1
    if not {r['year'] for r in data}<=set(seen):
        raise SystemExit('Mangler skatteår i sammenligningsgrunnlaget.')
    source=defaultdict(set)
    for r in data:
        source[r['year'],r['n']].add((r['b'],r['amounts']))
    def classify(r):
        key=r['year'],r['n']
        b,v=r['b'],r['amounts']
        hits=index.get(key,set())
        if not hits:
            if (key[0],alias(key[1])) in similar:
                return 'Mulig navnevariant'
            return 'Uten navnetreff med fødselsår' if b else 'Uten navnetreff uten fødselsår'
        if len(hits)!=1:
            return 'Flere fødselsår eller ulike VG/BA-tall'
        birth,amounts=next(iter(hits))
        if b and birth and b!=birth:
            return 'Avvik i fødselsår'
        if any(x is not None and y is not None and x!=y for x,y in zip(v,amounts)):
            return 'Avvik i beløp'
        if any(other and other!=birth or any(x!=y and None not in (x,y) for x,y in zip(vv,amounts))
               for other,vv in source[key]):
            return 'Motstridende kilder eller navnelikhet'
        if not b or not birth:
            return 'Mulig treff uten fødselsår'
        if r['kilde_fil'].startswith(('shifter-exit-','nettavisen-bistand-')):
            return 'Avrundet kilde'
        if None in amounts or None in v or not any(v):
            return 'Ufullstendig eller bare nuller'
        return 'Sterkt treff'
    results=[classify(r) for r in data]
    print('VG og BA per år',dict(seen))
    print('Kilderader fordelt etter treffstatus')
    for status,total in Counter(results).most_common():
        print(f'{total:6}  {status}')
    keys={(r['year'],r['n'],r['b']) for r,s in zip(data,results) if s=='Sterkt treff'}
    missing={(r['year'],r['n'],r['b']) for r,s in zip(data,results) if s=='Uten navnetreff med fødselsår'}
    print('Ulike år, navn og fødselsår med sterkt treff',len(keys))
    print('Mulige nye år/navn/fødselsår uten navnetreff',len(missing))
    return results

import json, base64, re, subprocess as sp, os, sys, tempfile, time
from io import StringIO
from psycopg import connect

unit='prisanalyse-pi-test.service'
here=Path(__file__).resolve().parent

def plan(data,results,history):
    groups=defaultdict(list)
    for i,r in enumerate(data):
        groups[r['n']].append(i)
    profiles=[]
    for n,idx in groups.items():
        strong=[i for i in idx if results[i]=='Sterkt treff']
        new=[i for i in idx if results[i].startswith('Uten navnetreff')]
        if not strong and not new:
            continue
        if strong:
            buckets=[('treff',strong)]
        else:
            vals=[{data[i]['amounts'][j] for i in new if data[i]['amounts'][j] is not None} for j in range(3)]
            years={data[i]['b'] for i in new if data[i]['b']}
            if any(len(v)>1 for v in vals) or len(years)>1:
                buckets=[('kilderad',[i]) for i in new]
            else:
                known=[i for i in new if data[i]['b']]
                other=[i for i in new if not data[i]['b']]
                buckets=[]
                if known:
                    buckets.append(('tillegg',known))
                # Ikke tilordne fødselsår til rader hvor det mangler.
                if other and not known:
                    buckets.append(('uten_aar',other))
        for status,ids in buckets:
            rows=[data[i] for i in ids]
            r=max(rows,key=lambda r:sum(v is not None for v in r['amounts']))
            details=sorted(set(' · '.join(v for v in [row['job'],row['rolle'],row['firma'],row['kilde']] if v) for row in rows))
            profiles.append(dict(navn=r['navn'],n=n,b=r['b'],kind=status,info=details,
                sources=[i+1 for i in ids],amounts=r['amounts'],historisk=(n,r['b']) in history))
    return profiles

def payload(rows):
    return ''.join(base64.b64encode(json.dumps(r,ensure_ascii=False).encode()).decode()+'\n' for r in rows)

def batch(data,results,profiles,role):
    if not re.fullmatch('[a-zA-Z_][a-zA-Z_0-9]*',role) or role=='postgres':
        raise ValueError('Uventet nettrolle')
    raw=payload([dict(id=i,row=r,status=s) for i,(r,s) in enumerate(zip(data,results),1)])
    prof=payload(profiles)
    return f"""BEGIN;
SET LOCAL lock_timeout='4s';
SET LOCAL search_path=pg_catalog,pg_temp;
CREATE TEMP TABLE temp_raw(v text) ON COMMIT DROP;
COPY temp_raw FROM STDIN;
{raw}\\.
CREATE TEMP TABLE temp_prof(v text) ON COMMIT DROP;
COPY temp_prof FROM STDIN;
{prof}\\.
CREATE TABLE skatt.yrke_kilder_2025 AS
 SELECT (j->>'id')::integer AS id,j AS data FROM (SELECT convert_from(decode(v,'base64'),'UTF8')::jsonb j FROM temp_raw) s;
REVOKE ALL ON skatt.yrke_kilder_2025 FROM PUBLIC;
CREATE TABLE skatt.yrke_profiler_2025 AS
 SELECT row_number() OVER () AS id,j->>'navn' AS navn,j->>'n' AS navn_sok,(j->>'b')::int AS fodselsaar,
 2025::int AS aar,j->>'kind' AS status,j->'info' AS detaljer,j->'sources' AS kilder,
 (j->'amounts'->>0)::bigint AS inntekt,(j->'amounts'->>1)::bigint AS formue,(j->'amounts'->>2)::bigint AS skatt
 FROM (SELECT convert_from(decode(v,'base64'),'UTF8')::jsonb j FROM temp_prof) f;
REVOKE ALL ON skatt.yrke_profiler_2025 FROM PUBLIC;
GRANT SELECT ON skatt.yrke_profiler_2025 TO "{role}";
CREATE UNIQUE INDEX yrke_id_2025 ON skatt.yrke_profiler_2025(id);
CREATE UNIQUE INDEX yrke_navn_2025 ON skatt.yrke_profiler_2025(navn_sok,fodselsaar) WHERE status='treff';
DO $$ BEGIN IF (SELECT count(*) FROM skatt.yrke_kilder_2025)<>{len(data)}
 OR (SELECT count(*) FROM skatt.yrke_profiler_2025)<>{len(profiles)}
 THEN RAISE EXCEPTION 'Radavvik'; END IF; END $$;
COMMIT;
"""

def read_base(c):
    return c.execute("""SELECT aar,navn,fodselsaar,inntekt,formue,skatt FROM skatt.skatt_vg WHERE aar=2025
                  UNION ALL SELECT aar,navn,fodselsaar,inntekt,formue,skatt FROM skatt.skatt_ba WHERE aar=2025""")

def import_data(url,data,write):
    with connect(url,connect_timeout=5) as c:
        c.read_only=True
        if c.info.dbname!='regnskap' or c.info.host not in ('localhost','127.0.0.1','::1','/var/run/postgresql',''):
            sys.exit('Uventet måldatabase.')
        role,port,local=c.execute("SELECT current_user,current_setting('port'),inet_server_addr() IS NULL OR inet_server_addr() IN ('127.0.0.1','::1')").fetchone()
        if not local:
            sys.exit('Kun lokal PostgreSQL støttes.')
        results=compare(data,read_base(c))
        history={(norm(n),b) for n,b in c.execute('SELECT navn,fodselsaar FROM skatt.skatt_personer WHERE forste_aar<2025')}
        profiles=plan(data,results,history)
        print('Søkbare grupper',dict(Counter(p['kind'] for p in profiles)))
        print('Tillegg med samme navn og fødselsår i tidligere år',sum(p['historisk'] and p['kind']=='tillegg' for p in profiles))
        if not write:
            return
        if c.execute("SELECT to_regclass('skatt.yrke_profiler_2025')").fetchone()[0]:
            print('Eksisterende import beholdt.')
        else:
            sp.run(['sudo','-v'],check=True)
            sp.run(['sudo','-n','-u','postgres','psql','-Xq','-h','/var/run/postgresql','-p',str(int(port)),
                    '-d','regnskap','-v','ON_ERROR_STOP=1'],input=batch(data,results,profiles,role).encode(),check=True)
        if c.execute('SELECT count(*) FROM skatt.yrke_profiler_2025').fetchone()[0]!=len(profiles):
            sys.exit('Ulikt antall profiler. Avbryter nettsideoppdateringen.')

def main():
    from nettside import prepare,deploy
    write=sys.argv[1:]==['--installer']
    data=read_archive(Path.home()/'skattedata-2025.zip')
    if {r['year'] for r in data}!={2025}:
        sys.exit('Uventede årstall.')
    files=prepare() if write else None
    pid=sp.check_output(['systemctl','--user','show',unit,'-p','MainPID','--value'],text=True).strip()
    env=dict(x.split('=',1) for x in Path('/proc',pid,'environ').read_bytes().decode().split('\0') if '=' in x)
    url=next(env[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if env.get(k))
    import_data(url,data,write)
    if write:
        deploy(files)
    else:
        print('Prøvekjøring fullført uten endringer.')

if __name__=='__main__':
    main()
