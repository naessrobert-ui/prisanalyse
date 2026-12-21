"""Koble skatt til direkte eiere 2025. Ingen oppslag mot eksterne tjenester."""
import json
from collections import Counter, defaultdict
from pathlib import Path

def area_map(site):
    path=site/'norges_eiere_post.json'
    if path.exists():
        areas=json.loads(path.read_bytes())
        result={p:k for k,(_,posts) in areas.items() for p in posts}
    else:
        data=json.loads((site/'data/skatt/postnr_aggregater.json').read_bytes())
        result={p:m['kommune'] for p,m in data['postnr'].items() if m.get('kommune')}
    if result.get('5019')!='4601' or len(result)<2000:
        raise RuntimeError('Ufullstendig postnummerkart')
    return result

def short(n,year):
    words=n.split()
    if len(words)>=2 and len(words[0])>=2 and len(words[-1])>=2:
        return words[0],words[-1],year

def compatible(a,b):
    # Tillat utelatte mellomnavn, men ikke to forskjellige mellomnavn.
    x,y=sorted((a.split()[1:-1],b.split()[1:-1]),key=len)
    if len(x)==len(y):return False
    rest=iter(y)
    return all(word in rest for word in x)

def match(taxes,owners,areas,extra=None):
    index=defaultdict(list)
    exact={}
    stats=Counter(dict.fromkeys(('tidligere','fullt_navn','ny_postnummer','ny_kommune',
                                'kildekonflikt','tvetydig','geografi','uten_treff'),0))
    for t in taxes:
        n,b=t['n'],t['ident']
        if not n or not b:continue
        exact[n,b]=t
        k=short(n,b)
        if k:index[k].append(t)
    options=defaultdict(list)
    relaxed=defaultdict(list)
    reserved=set()
    full=set()
    geographic_check=set()
    for p in owners:
        n,b=p['n'],p['ident']
        k=short(n,b)
        if (n,b) in exact:
            full.add((n,b))
            reserved.add(p['id'])
        elif not k or k not in index:continue
        place=(p['place'] or '').split()
        post=place[0] if place and len(place[0])==4 and place[0].isdigit() else None
        town=areas.get(post)
        for t in (index[k] if k else [exact[n,b]]):
            name=t['n']
            same=name==n
            if same and t['valid_old'] and p['locations']==1 and (not t['post'] or t['post']==p['place'][:4]):
                stats['tidligere']+=1
            if not same and not compatible(n,name):continue
            geographic_check.add((name,b))
            # Tell alle navnekandidater før geografi og avviksfiltre.
            if extra is not None:
                relaxed[name,b].append((p['id'],same,p['locations']==1 and p['country']=='NO'))

            if t['post'] and (post!=t['post'] or p['country']!='NO'):continue
            if t['municipality'] and town and p['country']=='NO' and t['municipality']!=town:continue
            geo='postnummer' if t['post'] else ('kommune' if t['municipality'] and town and p['country']=='NO' else None)
            if not same and not geo:continue
            options[name,b].append((p['id'],same,geo,p['locations']==1 and (same or (n,b) not in exact)))
    # Også tvetydige skatterader skal blokkere en alternativ kobling.
    reverse=Counter(pid for choices in options.values() for pid,same,geo,free in choices)
    linked=[]
    for key,t in exact.items():
        if not t['valid_old'] or not t['valid_geo']:
            stats['kildekonflikt']+=1
            continue
        choices=options[key]
        if key in full:
            choices=[x for x in choices if x[1]]
        if not choices:
            stats['geografi' if key in geographic_check else 'uten_treff']+=1
            continue
        pid,same,geo,free=choices[0]
        if len(choices)!=1 or not free or (not same and reverse[pid]!=1):
            stats['tvetydig']+=1
            continue
        if same:
            label='Navn og år' if not geo else 'Navn, år og '+geo
            stats['fullt_navn']+=1
        else:
            label='Mulig treff: fornavn, etternavn, år og '+geo
            stats['ny_'+geo]+=1
        linked.append((pid,*key,label))
    stats['koblet']=len(linked)
    stats['falt_bort']=stats['tidligere']-stats['fullt_navn']
    if extra is not None:
        taken={row[0] for row in linked}
        used={row[1:3] for row in linked}
        reverse_all=Counter(pid for group in relaxed.values() for pid,_,_ in group)
        for key,group in relaxed.items():
            t=exact[key]
            if key in used or not t['valid_old'] or not t['valid_geo']:continue
            if key in full:group=[x for x in group if x[1]]
            if len(group)!=1:continue
            pid,same,eligible=group[0]
            if not eligible or pid in taken:continue
            if not same and (reverse_all[pid]!=1 or pid in reverse):continue
            # Ikke la et kort navn ta plassen til et eksakt navn med kildekonflikt.
            if not same and pid in reserved:continue
            tier=1 if same else 2
            label=('Sannsynlig · fullt navn og år' if same else 'Mulig · fornavn, etternavn og år')
            extra.append((pid,*key,label+' · geografi avviker eller mangler',tier))
            taken.add(pid)
    return linked,stats

def build_links(c):
    areas=area_map(Path.cwd())
    taxes=c.execute('SELECT * FROM taxmatch').fetchall()
    with c.cursor(name='eiernavn25') as cur:
        cur.itersize=10000
        cur.execute('SELECT id,n,ident,country,place,locations FROM eierskap.person_2025')
        extra=[]
        links,stats=match(taxes,cur,areas,extra)
    c.execute('CREATE TEMP TABLE alternatives(id bigint PRIMARY KEY,n text,ident text,method text,tier int,UNIQUE(n,ident)) ON COMMIT DROP')
    with c.cursor() as cur:
        with cur.copy('COPY alternatives(id,n,ident,method,tier) FROM STDIN') as cp:
            for row in extra:cp.write_row(row)
    c.execute('ANALYZE alternatives')
    print('Koblingskontroll 2025',dict(stats),flush=True)
    if not links or stats['koblet']*10<stats['tidligere']*9:
        raise RuntimeError('Uventet lav skattedekning. Forrige versjon beholdes.')
    c.execute('CREATE TEMP TABLE links25(id bigint PRIMARY KEY,n text,ident text,method text,UNIQUE(n,ident)) ON COMMIT DROP')
    with c.cursor() as cur:
        with cur.copy('COPY links25(id,n,ident,method) FROM STDIN') as cp:
            for link in links:cp.write_row(link)
    c.execute('ANALYZE links25')
    c.execute("""CREATE TEMP TABLE taxlinks ON COMMIT DROP AS
        SELECT l.id,l.method,t.n,t.income,t.wealth,t.wage FROM links25 l JOIN taxmatch t USING(n,ident)""")
    c.execute('CREATE UNIQUE INDEX ON taxlinks(id)')
    c.execute('ANALYZE taxlinks')
    return len(links)
