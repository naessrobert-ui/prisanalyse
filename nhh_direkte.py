"""K7-utvalg. Leser private lokale kilder og skriver en separat kontrollfil."""
import ast,csv,os,re,sys,tempfile,subprocess as sp
from pathlib import Path
from collections import defaultdict, Counter

def dataset(path):
    tree=ast.parse(path.read_bytes())
    rows=ast.literal_eval(next(n.value for n in tree.body if isinstance(n,ast.Assign) and isinstance(n.targets[0],ast.Name) and n.targets[0].id=='DATA'))
    if len(rows)!=103 or len({x[0] for x in rows})!=103: raise ValueError('Uventet utvalg')
    return rows

def norm(n):
    return ' '.join(n.casefold().replace(',',' ').split())

def fits(name,n):
    a,b=norm(name).split(),norm(n).split()
    if len(a)<2 or len(a)>len(b) or a[0]!=b[0] or a[-1]!=b[-1]:return False
    left=iter(b[1:-1])
    return all(any(x==y or (len(x)==2 and x.endswith('.') and x[0]==y[0]) for y in left) for x in a[1:-1])

def index(rows):
    out=defaultdict(set)
    for name,*_ in rows:
        p=norm(name).split()
        out[p[0],p[-1]].add(name)
    return out

def candidates(idx,full):
    p=norm(full).split()
    if len(p)<2:return set()
    out=set()
    for parts in (p,p[1:]+p[:1]):
        for short in idx.get((parts[0],parts[-1]),()):
            if fits(short,' '.join(parts)):out.add(short)
    return out

def scan(idx,stream):
    hits=defaultdict(lambda:defaultdict(lambda:defaultdict(list)))
    for n,b,place,org,owned,total in stream:
        if not n or not b:continue
        for short in candidates(idx,n):
            hits[short][norm(n),int(b),norm(place or '')][str(org or '').strip()].append((owned,total))
    return hits

def output(rows,tax,hits,finance,calc):
    for short,job,i,w in rows:
        byperson=hits[short]
        matches={(n,b,l) for n,b,l in tax.get((i,w),set()) if b and short in candidates(index([[short]]),n) and (i or w)}
        b=l=None
        if len(matches)==1:
            tn,b,l=next(iter(matches))
        selected=[k for k in byperson if b and k[1]==b and (k[0]==tn or ' '.join(k[0].split()[1:]+k[0].split()[:1])==tn)]
        status='Ingen navnekandidat'
        if len(selected)==1:status='Navn og fødselsår samsvarer med skattetreff'
        elif byperson and b:status='Uavklart mot skattetreff'
        elif len(byperson)==1:status='Én navnekandidat, må kontrolleres'
        elif byperson:status='Flere navnekandidater'
        key=selected[0] if len(selected)==1 else (next(iter(byperson)) if not b and len(byperson)==1 else None)
        vals=[None]*10
        orgs=''
        if key:
            vals,_=calc(byperson[key],finance)
            orgs=' / '.join(sorted(k for k in byperson[key] if re.fullmatch('[0-9]{9}',k)))
        confirmed=len(selected)==1
        profit=vals[0] if confirmed else None
        total=profit+l if profit is not None and l is not None else None
        yield [short,job,i,w,l,status,len(byperson),profit,total,vals[1] if confirmed else None,
               vals[2] if confirmed else None,vals[7] if confirmed else None,
               vals[0] if not confirmed else None,vals[1] if not confirmed else None,
               key[0] if key else '',key[1] if key else None,orgs]

def main():
    import psycopg
    sys.path.insert(0,str(Path.cwd()))
    import eiertall as e
    rows=dataset(Path.home()/'NHH-2025.py')
    idx=index(rows)
    pid=sp.check_output(['systemctl','--user','show',e.WEB,'-p','MainPID','--value'],text=True).strip()
    env=dict(x.split('=',1) for x in Path('/proc',pid,'environ').read_bytes().decode().split('\0') if '=' in x)
    for k,v in env.items():
        if k.startswith(('DB','AWS_','SHAREHOLDER_','REGNSKAP_','DATABASE_URL','SKATT_')) or k=='REGION':
            os.environ[k]=v
    url=next(env[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if env.get(k))
    print('Søker direkte i aksjonærregisteret for',len(rows),'navn',flush=True)
    hits=scan(idx,e.owners())
    orgs={o for persons in hits.values() if len(persons)==1 for posts in persons.values() for o in posts if re.fullmatch('[0-9]{9}',o)}
    tax=defaultdict(set)
    names=set()
    with psycopg.connect(url,connect_timeout=8) as conn:
        conn.read_only=True
        for t in ('vg','ba'):
            rel=next(r for r in ('skatt.skatt_'+t,'skatt.'+t,'public.skatt_'+t) if conn.execute('select to_regclass(%s)',(r,)).fetchone()[0])
            for n,b,i,w,l in conn.execute(f'SELECT navn,fodselsaar,inntekt,formue,personinntekt_est FROM {rel} WHERE aar=2025'):
                if not n:continue
                cand=candidates(idx,n)
                names.update(cand)
                if cand:tax[i,w].add((norm(n),b,l))
        for name,job,i,w in rows:
            for n,b,l in tax.get((i,w),()):
                if not b:continue
                for key,posts in hits[name].items():
                    if key[1]==int(b):orgs.update(o for o in posts if re.fullmatch('[0-9]{9}',o))
        finance=e.accounts(conn,orgs) if orgs else {}
    result=list(output(rows,tax,hits,finance,e.calculate))
    dest=Path.home()/'.local/state/eiertall'
    dest.mkdir(mode=0o700,parents=True,exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=dest,delete=False,mode='w',encoding='utf-8-sig',newline='') as f:
        writer=csv.writer(f,delimiter=';')
        writer.writerow(['Navn','Stilling K7','Nettoinntekt','Nettoformue','Est. samlet lønn','Kobling','Antall kandidater','Resultatandel','Scenario lønn + resultatandel','Omsetningsandel','Driftsresultatandel','Resultatsnitt 2023–25 med 2025-andel','Ubekreftet kandidat – resultatandel','Ubekreftet kandidat – omsetningsandel','Navn i register','Kandidatens fødselsår','Org.nr. for kontroll'])
        for row in result:writer.writerow(["'"+x if isinstance(x,str) and x.startswith(('=','+','-','@')) else x for x in row])
    os.replace(f.name,dest/'NHH-kontroll-2025.csv')
    print('--- Dekning ---')
    print('Navnekandidater i VG eller BA',len(names))
    for k,v in Counter(r[5] for r in result).items():print(k,v)
    for j,title in [(4,'Lønnsestimat'),(7,'Resultatandel med skattetreff'),(8,'Begge tall'),(12,'Resultatandel kun for ubekreftet kandidat')]:
        print(title,sum(r[j] is not None for r in result))
    print('Ubekreftede kandidater inngår ikke i summen. Tomt felt betyr ukjent.')
if __name__=='__main__':main()
