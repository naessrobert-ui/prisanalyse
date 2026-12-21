"""Forslag for yrkesrader uten fødselsår. Endrer aldri originalrad eller eierregister."""
from collections import Counter,defaultdict
from pathlib import Path
import json
from kobling import compatible,short

def norm(value):
    return ' '.join(str(value or '').casefold().split())

def money(r,t):
    pairs=[(r.get(k),t.get(f)) for k,f in [('inntekt','income'),('formue','wealth'),('skatt','tax')]]
    if any(a!=b for a,b in pairs if a is not None and b is not None):return -1
    return sum(a is not None and a==b and a!=0 for a,b in pairs)

def towns(areas):
    names=defaultdict(set)
    posts={}
    for k,(name,nums) in areas.items():
        names[norm(name)].add(k)
        names[k].add(k)
        for p in nums:posts[p]=k
    return names,posts

def group(n):
    return short(n,None)

def propose(r,taxes,owners,geo):
    names,posts=geo
    n=norm(r['navn'])
    if not group(n) or r.get('avvik') or r.get('fodselsaar') or str(r.get('aar'))!='2025':return
    town=norm(r.get('kommune')).removesuffix(' kommune')
    if town and len(names.get(town,()))!=1:return
    code=next(iter(names[town])) if town else None
    comparable=[t for t in taxes if t['n']==n or compatible(t['n'],n)]
    amounts=[t for t in comparable if money(r,t)>=2]
    if len(amounts)>1:return
    t=amounts[0] if amounts else None
    if t:
        if not t['valid_geo'] or not t['valid_old'] or not str(t['ident']).isdigit() or not 1800<=int(t['ident'])<=2025:return
        if t['municipality'] and t['post'] and posts.get(t['post'],t['municipality'])!=t['municipality']:return
        taxcode=t['municipality'] or posts.get(t['post'])
        if code and taxcode and code!=taxcode:return
        code=code or taxcode
    elif any(x['n']==n and (money(r,x)<0 or not x['valid_old'] or not x['valid_geo']) for x in comparable):
        return
    post=t['post'] if t else None
    full=[o for o in owners if o['n']==n and (not t or o['ident']==t['ident'])]
    candidates=full or [o for o in owners if compatible(n,o['n']) and (not t or o['ident']==t['ident'])]
    hits=[]
    for o in candidates:
        p=o['place'].split(' ',1)[0]
        if post and post!=p:continue
        if code and posts.get(p)!=code:continue
        if not full and not post and not (t and (code or o['n']==t['n'])):continue
        hits.append(o)
    if len(hits)!=1:
        if t:return (None,t,0,'Navn og beløp i VG/BA, uten entydig eier')
        return
    o=hits[0]
    if o['country']!='NO' or o['locations']!=1:return
    if t:
        if o['tax_name'] and o['tax_name']!=t['n']:return
        if o['n']!=t['n'] and not compatible(o['n'],t['n']):return
        if o['n']!=t['n'] and not (code or post):return
        if any(x['n']==o['n'] and x['ident']==o['ident'] and x is not t for x in taxes):return
        return o,t,0,'Navn og beløp i VG/BA'+(' og postnummer' if post else ' og kommune' if code else '')
    if o['tax_name'] and money(r,o)<0:return
    if any(x['n']==o['n'] and x['ident']==o['ident'] and
           (not x['valid_old'] or not x['valid_geo'] or money(r,x)<0) for x in taxes):return
    if full and code:return o,None,1,'Sannsynlig · fullt navn og kommune'
    if full and len(full)==1:return o,None,2,'Mulig · unikt fullt navn i eierregisteret'

def proposals(rows,taxes,owners,areas):
    geo=towns(areas)
    ts=defaultdict(list)
    os=defaultdict(list)
    for t in taxes:ts[group(t['n'])].append(t)
    for o in owners:os[group(o['n'])].append(o)
    ids=Counter((r['yrke'],str(r['id'])) for r in rows)
    pending=[]
    used=Counter()
    for r in rows:
        if r.get('fodselsaar'):
            used[r['yrke'],norm(r['navn']),str(r['fodselsaar'])]+=1
            continue
        if not r['yrke'] or r['id'] is None or ids[r['yrke'],str(r['id'])]!=1:continue
        k=group(norm(r['navn']))
        hit=propose(r,ts[k],os[k],geo)
        if not hit:continue
        o,t,level,label=hit
        keys={(r['yrke'],x['n'],x['ident']) for x in (o,t) if x}
        if o and o['tax_name']:keys.add((r['yrke'],o['tax_name'],o['ident']))
        used.update(keys)
        pending.append((r,hit,keys))
    for r,(o,t,level,label),keys in pending:
        if any(used[k]!=1 for k in keys):continue
        profit=o['profit'] if o and o['n_profit']==o['posts'] else None
        # Lønn krever en egen bekreftelse fra skattebeløpene.
        wage=t['wage'] if t else None
        yield (str(r['id']),r['yrke'],norm(r['navn']),r['inntekt'],r['formue'],r['skatt'],norm(r['kommune']),
               level,label,t['ident'] if t else None,wage,profit)

def build(c):
    c.execute("""CREATE TABLE eierskap.ny_utenaar(
        rid text,yrke text,n text,income numeric,wealth numeric,tax numeric,town text,
        level25 int,method text,year25 text,wage numeric,profit numeric,PRIMARY KEY(rid,yrke))""")
    fields='id yrke navn fodselsaar inntekt formue skatt kommune aar avvik'.split()
    if (not Path('norges_eiere_post.json').is_file() or
        not c.execute("SELECT to_regclass('skatt.yrker_med_aar') AS v").fetchone()['v'] or
        not c.execute("""SELECT bool_and(has_column_privilege('skatt.yrker_med_aar',col,'SELECT')) ok
                         FROM unnest(%s::text[]) AS f(col)""",(fields,)).fetchone()['ok']):
        print('Uten fødselsår – mangler kart, yrkesliste eller lesetilgang',flush=True)
        return
    areas=json.loads(Path('norges_eiere_post.json').read_bytes())
    rows=c.execute("""SELECT id,yrke,navn,fodselsaar,inntekt,formue,skatt,kommune,aar,avvik
                      FROM skatt.yrker_med_aar WHERE aar=2025""").fetchall()
    missing=[r for r in rows if not r['fodselsaar']]
    keys={group(norm(r['navn'])) for r in missing}-{None}
    taxes=[t for t in c.execute('SELECT * FROM taxmatch WHERE n IS NOT NULL') if group(t['n']) in keys]
    owners=[]
    if keys:
        with c.cursor(name='utenaar25') as cur:
            cur.itersize=5000
            cur.execute("""SELECT n,ident,place,country,locations,tax_name,income,wealth,profit,n_profit,posts
                        FROM eierskap.ny_personsum WHERE split_part(n,' ',1)=ANY(%s::text[])""",
                        (sorted({k[0] for k in keys}),))
            owners=[o for o in cur if group(o['n']) in keys]
    matches=list(proposals(rows,taxes,owners,areas))
    with c.cursor() as cur:
        with cur.copy('COPY eierskap.ny_utenaar FROM STDIN') as cp:
            for row in matches:cp.write_row(row)
    print('Uten fødselsår 2025',dict(rader=len(missing),belopstreff=sum(r[7]==0 for r in matches),
          kommune=sum(r[7]==1 for r in matches),unikt_navn=sum(r[7]==2 for r in matches),
          resultatandel=sum(r[-1] is not None for r in matches),
          begge_tall=sum(None not in r[-2:] for r in matches)),flush=True)
