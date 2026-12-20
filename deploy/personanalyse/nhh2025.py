"""Lesekontroll av K7-utvalget, inntektsåret 2025. Ingen endringer i databasene."""
import csv,io,re,sys,sqlite3,subprocess as sp,urllib.request
from collections import defaultdict,Counter
from pathlib import Path
from contextlib import closing

def norm(x):
    return ' '.join(str(x or '').casefold().split())

def number(s):
    v=re.sub(r'[\s.\u00a0]','',norm(s).replace('kr','')).replace('−','-')
    if re.fullmatch(r'-?\d{1,3}(,\d{3})+',v):v=v.replace(',','')
    if re.fullmatch(r'-?\d+',v):return int(v)

def parse(raw,field):
    s=raw.decode('utf-8-sig')
    if '<html' in s.lower() or not s.strip():raise ValueError('Ikke CSV')
    delim=max(',;\t',key=s.splitlines()[0].count)
    rows=csv.reader(io.StringIO(s),delimiter=delim)
    head=next(rows)
    print(field,'kolonner:',head[:8])
    value=[i for i,x in enumerate(head) if field in norm(x) and '2024' not in x and 'endring' not in norm(x)]
    name=[i for i,x in enumerate(head) if 'navn' in norm(x) or norm(x) in ('name','ansatt','professor')]
    if len(head)==2:
        if not name and len(value)==1:name=[1-value[0]]
        if not value and len(name)==1:value=[1-name[0]]
    if len(value)!=1 or len(name)!=1 or value==name:raise ValueError('Uklart kolonnevalg')
    out=defaultdict(list)
    for r in rows:
        if len(r)!=len(head):continue
        n=norm(r[name[0]])
        if n:out[n].append(number(r[value[0]]))
    if not out or not any(v[0] is not None for v in out.values()):raise ValueError('Ingen lesbare beløp')
    print(field,'unike navn',len(out))
    return out

def source(field,key,path):
    if path:return parse(Path(path).read_bytes(),field)
    for url in ['https://datawrapper.dwcdn.net/'+key+'/dataset.csv','https://datawrapper.dwcdn.net/'+key+'/dataset.tsv']:
        try:
            with urllib.request.urlopen(url,timeout=15) as r:
                return parse(r.read(1000000),field)
        except Exception as exc:
            print(field,type(exc).__name__,str(exc)[:80])
    raise SystemExit('Last ned begge tabellene fra K7 og oppgi inntektsfil og formuesfil som argumenter.')

def match(inc,wealth,tax,db):
    counts=Counter()
    print('Mulige treff i K7-utvalget · 2025 · kroner')
    print('Navn | Est. lønn | Resultatandel | Sum scenario | Omsetningsandel | Dekning')
    for n in sorted(inc):
        v=wealth.get(n,[])
        if len(inc[n])!=1 or len(v)!=1 or None in (inc[n][0],v[0]):
            counts['Ufullstendig eller tvetydig K7-grunnlag']+=1
            continue
        rows=tax.get(n,set())
        if len(rows)!=1:
            counts['Flere skattetreff' if rows else 'Uten eksakt navnetreff']+=1
            continue
        b,i,w,l=next(iter(rows))
        if not b or (i,w)!=(inc[n][0],v[0]) or (i==0 and w==0):
            counts['Avvik eller for svakt grunnlag']+=1
            continue
        counts['Navn, inntekt og formue samsvarer']+=1
        r=db.execute('select profit,sales,coverage from resultat where n=? and b=? and income=? and wealth=?',(n,b,i,w)).fetchone()
        profit,sales,label=r or (None,None,'Ingen kobling')
        total=None if l is None or profit is None else l+profit
        if l is not None:counts['Med lønnsestimat']+=1
        if total is not None:counts['Med både lønnsestimat og resultatandel']+=1
        print(n.title(),*['–' if x is None else f'{x:,.0f}'.replace(',',' ') for x in (l,profit,total,sales)],label,sep=' | ')
    print('--- Dekning ---')
    for k,v in counts.items():print(k,v)
    return counts

def main():
    if len(sys.argv) not in (1,3):raise SystemExit('Oppgi enten ingen filer eller to CSV-filer')
    paths=sys.argv[1:] or [None,None]
    inc=source('inntekt','ENad6/4',paths[0])
    wealth=source('formue','R7W3H/2',paths[1])
    import psycopg
    sys.path.insert(0,str(Path.cwd()))
    from eiertall import DB,WEB
    pid=sp.check_output(['systemctl','--user','show',WEB,'-p','MainPID','--value'],text=True).strip()
    env=dict(x.split('=',1) for x in Path('/proc',pid,'environ').read_bytes().decode().split('\0') if '=' in x)
    url=next(env[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if env.get(k))
    tax=defaultdict(set)
    with psycopg.connect(url,connect_timeout=8) as conn:
        conn.read_only=True
        for t in ('vg','ba'):
            rel=next(r for r in ('skatt.skatt_'+t,'skatt.'+t,'public.skatt_'+t) if conn.execute('select to_regclass(%s)',(r,)).fetchone()[0])
            for n,b,i,w,l in conn.execute(f'SELECT navn,fodselsaar,inntekt,formue,personinntekt_est FROM {rel} WHERE aar=2025 AND navn_sok=ANY(%s)',(list(inc),)):
                tax[norm(n)].add((b,i,w,l))
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as db:
        match(inc,wealth,tax,db)
if __name__=='__main__':main()
