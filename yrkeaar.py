"""Private yrkesberegninger. Én observasjon per direkte aksjepost og regnskapsår."""
from collections import defaultdict, Counter
from contextlib import closing
from decimal import Decimal as D
from pathlib import Path
import sqlite3, subprocess, os, tempfile, re, pwd, json, time, fcntl

HOME=Path(pwd.getpwuid(os.getuid()).pw_dir)
STATE=HOME/'.local/state/yrkeaar'
DB=STATE/'modell.sqlite'
WEB='prisanalyse-pi-test.service'
FIELDS='profit sales ebit value gain avg3 value3 gain3'.split()
def norm(s):
    return ' '.join(str(s or '').casefold().split())

def accounts(c,orgs):
    data={}
    path=HOME/'.local/state/regnskap-analyse/personregnskap.sqlite'
    if path.exists():
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as local:
            for o,y,*v in local.execute('SELECT org,y,profit,equity,sales,ebit FROM a WHERE y BETWEEN 2023 AND 2025 GROUP BY org,y HAVING count(*)=1'):
                if o in orgs:data[o,y]=v
    for sql in ["""SELECT orgnr::text,regnskapsaar::int,aarsresultat,sum_egenkapital,sum_driftsinntekter,driftsresultat
              FROM regnskap_siste WHERE regnskapsaar::text IN ('2023','2024','2025') AND orgnr::text=ANY(%s)""",
             """SELECT orgnr::text,extract(year from regnskapsperiode_til)::int,coalesce(to_jsonb(h)->>'aarsresultat',to_jsonb(h)->>'arsresultat',to_jsonb(h)->>'årsresultat'),sum_egenkapital,sum_driftsinntekter,driftsresultat
              FROM regnskap_v2.entydige h WHERE orgnr::text=ANY(%s)
              AND upper(trim(regnskapstype::text)) IN ('SELSKAP','SELSKAPSREGNSKAP','SELSKAPSREGNSKAP (S)')
              AND upper(trim(valuta::text))='NOK'
              AND regnskapsperiode_til BETWEEN date '2023-01-01' AND date '2025-12-31'
              AND to_char(regnskapsperiode_fra,'MMDD')='0101' AND to_char(regnskapsperiode_til,'MMDD')='1231'
              AND extract(year from regnskapsperiode_fra)=extract(year from regnskapsperiode_til)"""]:
        try:
            with c.transaction():
                rows=c.execute(sql,(sorted(orgs),)).fetchall()
        except Exception as exc:
            print('Reservekilde utilgjengelig',type(exc).__name__)
            continue
        fresh={}
        for o,y,*v in rows:
            fresh[o,y]=v if (o,y) not in fresh else None
        for k,v in fresh.items():
            if v is None:
                data[k]=None
            else:
                prev=data.get(k) or [None]*4
                data[k]=[a if a is not None else b for a,b in zip(v,prev)]
    missing=sorted(o for o in orgs if (o,2025) not in data or (data[o,2025] and None in data[o,2025]))
    if missing:
        try:
            from personanalyse import latest_accounts
            for i in range(0,len(missing),2500):
                for o,r in latest_accounts(missing[i:i+2500]).items():
                    y=r.get('y')
                    if y not in (2025,2024):continue
                    prev=data.get((o,y),[None]*4)
                    if prev is not None:
                        data[o,y]=[a if a is not None else r.get(k) for a,k in zip(prev,['profit','equity','sales','ebit'])]
        except Exception as exc:
            print('Reserveoppslag utilgjengelig',type(exc).__name__)
    return data

def modellverdier():
    """org -> (verdi, ek) fra verdimodellen i eiertall (tabellen selskap)."""
    try:
        from eiertall import DB as EDB
        with closing(sqlite3.connect(EDB.as_uri()+'?mode=ro',uri=True)) as c:
            return {o:(v,e) for o,v,e in c.execute('SELECT org,verdi,ek FROM selskap')}
    except Exception as exc:
        print('Modellverdier utilgjengelig, bruker bokført EK',type(exc).__name__)
        return {}

def compute(posts,data,model=None):
    model=model or {}
    total=[D(0)]*8
    counts=[0]*8
    used=Counter()
    for org,pairs in posts.items():
        if len(pairs)!=1 or not re.fullmatch('[0-9]{9}',org):continue
        qty,den=pairs[0]
        if not qty or not den:continue
        share=D(str(qty))/D(str(den))
        if not 0<share<=1:continue
        y=2025 if (org,2025) in data else 2024
        record=data.get((org,y))
        if not record:continue
        used[y]+=1
        prof,ek,sales,ebit=[D(str(a)) if a is not None else None for a in record]
        avg=None
        if y==2025 and all(data.get((org,t)) and data[org,t][0] is not None for t in range(2023,2026)):
            avg=sum(D(str(data[org,t][0])) for t in range(2023,2026))/3
        def price(v):
            # Gammel metode, beholdt for treårskolonnene (value3/gain3).
            if v is None or ek is None:return None,None
            val=max(0,ek,10*v)
            return val,val-max(0,ek)
        def modell():
            # Verdimodellen fra eiertall; uten den bokført EK. Merverdi over 80 % av EK.
            if y==2025 and org in model and model[org][0] is not None:
                val,e=D(str(model[org][0])),D(str(model[org][1] or 0))
            elif ek is not None:
                val=e=max(D(0),ek)
            else:
                return None,None
            return val,val-D('0.8')*max(D(0),e)
        for j,v in enumerate([prof,sales,ebit,*modell(),avg,*price(avg)]):
            if v is not None:
                total[j]+=share*v
                counts[j]+=1
    n=len(posts)
    out={k:round(v) if m and (k in ('value','gain') or m==n) else None for k,v,m in zip(FIELDS,total,counts)}
    out['period']=' + '.join(str(y)+' ('+str(used[y])+')' for y in (2025,2024) if used[y]) or '–'
    out['coverage']=f'{counts[0]}/{n} resultat · {counts[3]}/{n} verdi · {counts[6]}/{n} tre år'
    return out

def match(keys,stream,postcodes):
    variants=defaultdict(set)
    bykey=defaultdict(lambda:defaultdict(list))
    loc=defaultdict(set)
    bad=set()
    for k in keys:
        name,b=k
        parts=name.split()
        for alt in (name,' '.join(parts[-1:]+parts[:-1])):variants[alt,b].add(k)
    for name,b,place,org,q,d in stream:
        v=norm(name),int(b)
        candidates=variants.get(v)
        if not candidates:continue
        if len(candidates)>1:
            bad.update(candidates)
            continue
        k=next(iter(candidates))
        place=norm(place)
        loc[k].add((v[0],place))
        codes=postcodes.get(k,set())
        if len(loc[k])>1 or len(codes)>1 or (codes and re.match(r'^\d{4}\b',place) and place[:4] not in codes):
            bad.add(k)
        if codes and not re.match(r'^\d{4}\b',place):bad.add(k)
        bykey[k][str(org or '').strip()].append((q,d))
    return bykey,bad

def refresh():
    import psycopg
    os.umask(0o077)
    STATE.mkdir(exist_ok=True,parents=True)
    pid=subprocess.check_output(['systemctl','--user','show',WEB,'-p','MainPID','--value'],text=True).strip()
    env=dict(x.split('=',1) for x in Path('/proc',pid,'environ').read_bytes().decode().split('\0') if '=' in x)
    for k,v in env.items():
        if k.startswith(('DB','AWS_','SHAREHOLDER_','DATABASE_URL','REGNSKAP_','SKATT_')) or k=='REGION':os.environ[k]=v
    from eiertall import owners
    url=next(env[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if env.get(k))
    with (STATE/'lock').open('w') as lock,tempfile.TemporaryDirectory(dir=STATE) as temp:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with psycopg.connect(url,connect_timeout=8) as c:
            c.read_only=True
            keys={(norm(n),int(b)) for n,b in c.execute('SELECT DISTINCT navn,fodselsaar FROM skatt.yrker_med_aar WHERE NOT avvik AND fodselsaar IS NOT NULL') if n and b}
            codes=defaultdict(set)
            for n,b,p in c.execute('SELECT navn_sok,fodselsaar,postnummer FROM skatt.skatt_ba WHERE aar=2025 AND postnummer IS NOT NULL'):
                codes[norm(n),b].add(str(p).zfill(4))
            posts,bad=match(keys,owners(),codes)
            for n,b in c.execute('''SELECT navn_sok,fodselsaar FROM skatt.yrker_med_aar
                  WHERE fodselsaar IS NOT NULL GROUP BY navn_sok,fodselsaar,aar
                  HAVING count(distinct inntekt)>1 OR count(distinct formue)>1'''):
                bad.add((norm(n),int(b)))
            data=accounts(c,{o for k in posts for o in posts[k] if k not in bad})
        model=modellverdier()
        tmp=Path(temp)/'new'
        with closing(sqlite3.connect(tmp)) as db:
            db.execute('CREATE TABLE owner(n TEXT,b INTEGER,j TEXT,PRIMARY KEY(n,b))')
            for k,p in posts.items():
                row={'coverage':'Tvetydig treff'} if k in bad else compute(p,data,model)
                if k not in bad and not codes.get(k):row['coverage']+=' *'
                db.execute('INSERT INTO owner VALUES(?,?,?)',(*k,json.dumps(row)))
            db.commit()
            stats=db.execute("SELECT count(*),count(json_extract(j,'$.profit')),count(json_extract(j,'$.value')),count(json_extract(j,'$.value3')),sum(j LIKE '%2024 (%') FROM owner").fetchone()
            print('Navnetreff, resultat, verdi, treårsverdi, med 2024:',stats,flush=True)
            if not min(stats[:3]):raise RuntimeError('For liten dekning. Beholder tidligere kopi.')
            if DB.exists():
                with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as old:
                    last=old.execute("SELECT count(json_extract(j,'$.value')) FROM owner").fetchone()[0]
                    if stats[2]<last*.8:raise RuntimeError('Verdidekning falt over 20 prosent. Beholder tidligere kopi.')
        os.replace(tmp,DB)

def enrich(rows):
    stamp=time.strftime('%d.%m.%Y %H:%M',time.localtime(DB.stat().st_mtime))
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as db:
        for r in rows:
            r.update(dict.fromkeys(FIELDS+['combined','scenario','scenario3']))
            r.update(period='–',coverage='Kildeavvik' if r['avvik'] else 'Ukjent fødselsår' if not r['fodselsaar'] else 'Ingen treff')
        eligible=[r for r in rows if r['fodselsaar'] and not r['avvik']]
        for i in range(0,len(eligible),200):
            batch=eligible[i:i+200]
            params=[x for r in batch for x in (norm(r['navn']),r['fodselsaar'])]
            sql='SELECT n,b,j FROM owner WHERE (n,b) IN (VALUES '+','.join(['(?,?)']*len(batch))+')'
            hits={(n,b):json.loads(j) for n,b,j in db.execute(sql,params)}
            for r in batch:
                r.update(hits.get((norm(r['navn']),r['fodselsaar']),{}))
                for key,base,add in [('combined','inntekt','profit'),('scenario','formue','gain'),('scenario3','formue','gain3')]:
                    if r[base] is not None and r[add] is not None:r[key]=r[base]+r[add]
    return stamp

if __name__=='__main__':refresh()
