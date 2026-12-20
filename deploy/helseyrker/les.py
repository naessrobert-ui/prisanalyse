"""Importparti 2. Kun navngitte CSV-filer, ingen SQL fra arkivet kjøres."""
import csv,io,zipfile,base64,json
from collections import defaultdict,Counter

def norm(s):
    return ' '.join(s.casefold().split())

def read(path):
    with zipfile.ZipFile(path) as z:
        def rows(name):
            f=z.getinfo('skattedata/'+name+'.csv')
            if f.file_size>4000000: raise ValueError('Uventet filstørrelse')
            return list(csv.DictReader(io.StringIO(z.read(f).decode('utf-8-sig')),delimiter=';'))
        allrows=rows('skatt-yrke-2025-samlet')
        fast=rows('oavis-fastleger-2025')
        links=rows('lege-tannlege-skatt-selskap-koblet')
        original=rows('skattedata-2025-normalisert')
    if (len(allrows),len(fast),len(links),len(original))!=(16130,25,5688,8816):
        raise ValueError('Feil ZIP-versjon')
    def key(r):
        return (r['navn'],r.get('fodselsaar',r.get('fodselsar')),r['inntekt'],r['formue'],r['skatt'])
    if Counter(map(key,allrows[:8816]))!=Counter(map(key,original)):
        raise ValueError('Uventet overlapp med første parti')
    new=allrows[8816:]
    for r in fast:
        new.append(dict(r,fodselsaar=r['fodselsar'],aar='2025',yrke='fastlege',firma=r['arbeidssted'],kilde='Oppegård Avis',kommune='',fylke=''))
    for r in new:
        r['n']=norm(r['navn'])
        r['b']=int(r['fodselsaar']) if r['fodselsaar'] else None
        r['year']=int(r['aar'] or 2025)
        r['nums']=[int(r[k]) if r[k] else None for k in ('inntekt','formue','skatt')]
        if not r['n'] or not r['yrke'] or not 2012<=r['year']<=2025:raise ValueError('Ugyldig post')
    medical={key(r)+(r['aar'],r['yrke']) for r in new}
    if any(key(r)+(r['aar'],r['yrke']) not in medical for r in links):
        raise ValueError('Ukjent skattepost i rollefil')
    return original,new,links

def groups(new,conn):
    names=sorted({r['n'] for r in new})
    existing=defaultdict(set)
    for t in ('skatt.skatt_vg','skatt.skatt_ba'):
        for y,n,b,i,w,s in conn.execute(f'SELECT aar,navn_sok,fodselsaar,inntekt,formue,skatt FROM {t} WHERE navn_sok=ANY(%s)',(names,)):
            existing[y,n].add((b,i,w,s))
    bins=defaultdict(list)
    for r in new:
        bins[r['year'],r['yrke'],r['n']].append(r)
    result=[]
    for (y,job,n),items in bins.items():
        variants=list(zip(*[(r['b'],*r['nums']) for r in items]))
        mismatch=any(len(set(v)-{None})>1 for v in variants)
        for rows in ([[r] for r in items] if mismatch else [items]):
            best=max(rows,key=lambda r:(r['b'] is not None,sum(x is not None for x in r['nums'])))
            values=(best['b'],*best['nums'])
            strong=not mismatch and None not in values and any(best['nums']) and existing[y,n]=={values}
            def combine(k):
                return ' / '.join(sorted({r[k] for r in rows if r.get(k)})) or None
            result.append(dict(y=y,job=job,n=n,navn=best['navn'],b=best['b'],nums=best['nums'],
              koblet=strong,avvik=mismatch,firma=combine('firma'),kommune=combine('kommune'),
              kilde=combine('kilde'),antall=len(rows)))
    return result

def payload(rows):
    return ''.join(base64.b64encode(json.dumps(r,ensure_ascii=False).encode()).decode()+'\n' for r in rows)
