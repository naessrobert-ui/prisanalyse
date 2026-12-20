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
    s=raw.decode('utf-8-sig').strip('\r\n ')
    if not s or '<html' in s.lower():raise ValueError('Ikke en datatabell')
    for sep in ('\t',';',',','|'):
        rows=csv.reader(io.StringIO(s),delimiter=sep)
        head=next(rows)
        if len(head)<2:continue
        cols=[norm(x) for x in head]
        value=[i for i,x in enumerate(cols) if field in x and not re.search('202[0-46]|endring|prosent|%',x)]
        name=[i for i,x in enumerate(cols) if x in ('navn','name','ansatt','professor','person','foreleser')]
        if len(value)>1:value=[i for i in value if '2025' in cols[i]]
        if not value and '2025' in cols:value=[cols.index('2025')]
        if len(value)==1 and not name and not cols[0]:name=[0]
        if len(head)==2 and not name and len(value)==1:name=[1-value[0]]
        if len(value)!=1 or len(name)!=1 or value==name:continue
        out=defaultdict(list)
        for r in rows:
            if len(r)!=len(head):continue
            n=norm(r[name[0]])
            if n.count(',')==1:n=norm(' '.join(reversed(n.split(','))))
            if n:out[n].append(number(r[value[0]]))
        if any(v[0] is not None for v in out.values()):return out
    raise ValueError('Fant ikke navn og '+field+' for 2025')

def embedded(page,field):
    import html,json
    decoder=json.JSONDecoder()
    found=[]
    def visit(obj,depth=0):
        if depth>12:return
        if isinstance(obj,dict):
            for v in obj.values():visit(v,depth+1)
        elif isinstance(obj,list):
            if obj and isinstance(obj[0],list) and all(isinstance(x,list) for x in obj):
                buf=io.StringIO()
                csv.writer(buf).writerows(obj)
                visit(buf.getvalue(),depth+1)
            else:
                for v in obj:visit(v,depth+1)
        elif isinstance(obj,str) and field in obj.casefold():
            if obj.lstrip().startswith(('{','[')):
                try:visit(json.loads(obj),depth+1)
                except ValueError:pass
            elif '\n' in obj:
                try:found.append(parse(obj.encode(),field))
                except ValueError:pass
    for content in re.findall(r'<script\b[^>]*>(.*?)</script\s*>',page,re.I|re.S):
        content=html.unescape(content.strip())
        if field not in content.casefold():continue
        if content.startswith(('{','[')):
            try:visit(json.loads(content))
            except ValueError:pass
        for m in re.finditer(r"""JSON\.parse\(\s*|(?:["']?(?:data|csv|dataset|tsv)["']?)\s*[:=]\s*""",content):
            i=m.end()
            try:
                if content[i:i+1]=="'":
                    import ast
                    token=re.compile(r"'(?:[^'\\]|\\.)*'").match(content,i)
                    if token:visit(ast.literal_eval(token[0]))
                else:
                    visit(decoder.raw_decode(content,i)[0])
            except ValueError:pass
        for m in re.finditer(r"""(['"`])((?:[^'"\x60\\]|\\.){20,})\1""",content):
            x=m[2]
            if field not in x.casefold():continue
            try:visit(json.loads('"'+x.replace("\\'","'")+'"'))
            except ValueError:pass
    if not found:raise ValueError('Diagrammet inneholdt ingen lesbar tabell')
    if any(t!=found[0] for t in found):raise ValueError('Flere ulike tabeller')
    return found[0]

def source(field,key,path):
    url='https://datawrapper.dwcdn.net/'+key+'/'
    try:
        if path:out=parse(Path(path).read_bytes(),field)
        else:
            with urllib.request.urlopen(url,timeout=25) as r:
                page=r.read(6000000).decode('utf-8-sig')
            out=embedded(page,field)
    except (OSError,ValueError,csv.Error) as exc:
        raise SystemExit(f'{field}: {exc}. Bruk «Last ned data» på begge diagrammene og kjør med de to filene.')
    print(field,'unike navn',len(out))
    return out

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
    if not inc.keys() & wealth.keys():raise SystemExit("Ingen felles navn i diagrammene")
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
