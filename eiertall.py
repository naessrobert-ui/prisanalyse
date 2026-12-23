"""Privat, forhåndsberegnet eieranalyse 2025.

Aksjeverdi (value/gain) kommer fra verdimodell.py: høyeste av bokført EK og
7 x snittlig driftsresultat - netto gjeld + verdien av eide selskaper, med
gjennomlys av holdingselskaper. Balansetall hentes fra Brreg med balanse.py.
"""
import os,sys,pwd,sqlite3,subprocess as sp,tempfile,re,time,json
from pathlib import Path
from collections import defaultdict
from contextlib import closing
from decimal import Decimal as D
HOME=Path(pwd.getpwuid(os.getuid()).pw_dir)
STATE=HOME/'.local/state/eiertall'
DB=STATE/'2025.sqlite'
WEB='prisanalyse-pi-test.service'
AAR=2025
# Største antall selskaper som hentes fra Brreg per nattlige kjøring. Første
# fulle henting: `python eiertall.py balanse` (kan ta noen timer).
MAKS_BALANSE_PER_KJORING=int(os.environ.get('EIERTALL_MAKS_BALANSE','12000'))

def postnr_kommuner():
    for sti in (Path(__file__).resolve().parent/'data/skatt/postnr_kommune.json',Path.cwd()/'data/skatt/postnr_kommune.json'):
        if sti.exists():
            return json.loads(sti.read_text())['data']
    print('Mangler postnr_kommune.json. VG-treff får ingen kommunekontroll.')
    return {}
def norm(s):
    return ' '.join(str(s or '').casefold().split())

def sources(conn):
    rows=[]
    for table in ('vg','ba'):
        addr='postnummer::text,NULL' if table=='ba' else 'NULL,kommune::text'
        rel=next((r for r in ('skatt.skatt_'+table,'skatt.'+table,'public.skatt_'+table)
                  if conn.execute('select to_regclass(%s)',(r,)).fetchone()[0]),None)
        if not rel:
            raise RuntimeError('Mangler skattetabell '+table)
        rows.extend(conn.execute(f"SELECT navn,fodselsaar,inntekt,formue,skatt,{addr},NULL FROM {rel} WHERE aar=2025").fetchall())
    if conn.execute("select to_regclass('skatt.yrkesoek_2025')").fetchone()[0]:
        rows.extend(conn.execute("SELECT navn,fodselsaar,inntekt,formue,skatt,NULL,NULL,yrke FROM skatt.yrkesoek_2025 WHERE NOT avvik").fetchall())
    return rows

def owners(selskaper=False):
    """Eierposter i 2025 med personer (fødselsår) eller selskaper (orgnr) som eiere."""
    from aksjonaer_routes import connect_db,_load_table_columns,SHAREHOLDER_TABLE,_qualified_table
    from psycopg import sql
    with connect_db() as conn:
        conn.read_only=True
        schema,cols=_load_table_columns(conn,SHAREHOLDER_TABLE)
        def col(*opts):
            return sql.Identifier(next(k for k in opts if k in cols))
        year=sql.SQL('aar::int') if 'aar' in cols else sql.SQL('extract(year from snapshot_date::date)')
        q=sql.SQL("""SELECT shareholder_name,{b}::text,{p}::text,orgnr::text,{n},{t}
           FROM {table} WHERE {y}=2025 AND {b}::text ~ {m} """).format(
            m=sql.Literal('^[0-9]{9}$' if selskaper else '^(18|19|20)[0-9]{2}$'),
            b=col('shareholder_identifier','fodselsaar_orgnr','shareholder_birth_year_or_orgnr'),
            p=col('postal_place','postnr_sted','postcode_place'),n=col('shares_count','shares_owned'),
            t=col('company_shares_count','company_total_shares'),table=_qualified_table(schema,SHAREHOLDER_TABLE),y=year)
        with conn.cursor(name='eierlesing_s' if selskaper else 'eierlesing') as cur:
            cur.itersize=10000
            cur.execute(q)
            yield from cur

def accounts(conn,orgs):
    data={}
    history=defaultdict(dict)
    db=HOME/'.local/state/regnskap-analyse/personregnskap.sqlite'
    with closing(sqlite3.connect(db.as_uri()+'?mode=ro',uri=True)) as c:
        print('Regnskapskopi',c.execute('select stamp from meta').fetchone()[0])
        for org,y,*v in c.execute('SELECT org,y,profit,equity,sales,ebit FROM a WHERE y BETWEEN 2023 AND 2025 GROUP BY org,y HAVING count(*)=1'):
            if org in orgs:
                if y==2025: data[org]=v
                else: history[org][y]=v[0]
    # Les den pågående importen direkte når nettrollen har tilgang.
    # Behold lokal kopi som reserve når den ikke har lesetilgang.
    try:
        with conn.transaction():
            with conn.cursor(name='treaar') as cursor:
                cursor.itersize=5000
                cursor.execute("""
                  SELECT h.orgnr::text,extract(year from h.regnskapsperiode_til)::int,
                    coalesce(j->>'aarsresultat',j->>'arsresultat',j->>'årsresultat'),
                    h.sum_egenkapital,h.sum_driftsinntekter,h.driftsresultat
                  FROM regnskap_v2.entydige h
                  CROSS JOIN LATERAL (SELECT to_jsonb(h) j) x
                  WHERE h.regnskapsperiode_til BETWEEN date '2023-01-01' AND date '2025-12-31'
                    AND upper(trim(h.regnskapstype::text)) IN ('SELSKAP','SELSKAPSREGNSKAP','SELSKAPSREGNSKAP (S)')
                    AND upper(trim(h.valuta::text))='NOK'
                    AND to_char(h.regnskapsperiode_fra,'MMDD')='0101'
                    AND to_char(h.regnskapsperiode_til,'MMDD')='1231'
                    AND extract(year from h.regnskapsperiode_fra)=extract(year from h.regnskapsperiode_til)
                """)
                live={}
                for org,y,*v in cursor:
                    if org in orgs:
                        live[org,y]=v if (org,y) not in live else None
        for (org,y),v in live.items():
            if y==2025:
                data[org]=v or [None]*4
            else:
                history[org][y]=v[0] if v else None
        print('Direkte fra regnskap_v2, selskapsår',len(live))
    except Exception as exc:
        print('Bruker lokal regnskapskopi',type(exc).__name__,flush=True)
    def finish():
        result={o:data.get(o,[None]*4)+[history[o].get(y) for y in (2023,2024)] for o in orgs}
        for year,i in [(2023,4),(2024,5),(2025,0)]:
            print('Selskaper med årsresultat',year,sum(v[i] is not None for v in result.values()),flush=True)
        return result
    missing=[o for o in orgs if o not in data or None in data[o]]
    def merge(o,v):
        old=data.get(o,[None]*4)
        data[o]=[x if x is not None else y for x,y in zip(old,v)]
    try:
        with conn.transaction():
            for i in range(0,len(missing),4000):
                for org,*v in conn.execute("""SELECT orgnr::text,max(aarsresultat),max(sum_egenkapital),
                    max(sum_driftsinntekter),max(driftsresultat) FROM regnskap_siste
                    WHERE regnskapsaar=2025 AND orgnr=ANY(%s) GROUP BY orgnr HAVING count(*)=1""",(missing[i:i+4000],)):
                    merge(org,v)
    except Exception as e:
        print('Prøver aksjonærkilden:',type(e).__name__)
    rest=[o for o in missing if o not in data or None in data[o][:2]]
    if rest:
        try:
            from personanalyse import latest_accounts
        except ImportError:
            print('Reserveoppslag mangler. Bruker bare daterte regnskap fra lokal kopi og regnskap_siste.')
            return finish()
        for i in range(0,len(rest),2500):
            for org,r in latest_accounts(rest[i:i+2500]).items():
                if r.get('y')==2025:
                    merge(org,[r.get(k) for k in ('profit','equity','sales','ebit')])
    return finish()

def calculate(posts,financial,values=None):
    """Summer for én person over direkte eierposter.

    Kolonner: profit, sales, ebit, value, gain, p23, p24, avg, value3, gain3.
    value/gain kommer fra verdimodell.py (values: org -> Verdi) og vises som
    delsum når minst én post har grunnlag; dekningen står i coverage. De andre
    kolonnene krever grunnlag for alle poster, som før. value3/gain3 er den
    gamle metoden (10 x snitt årsresultat), beholdt til sammenligning.
    """
    from verdimodell import Verdi,merverdi
    values=values or {}
    sums=[D(0)]*10
    counts=[0]*10
    for org,rows in posts.items():
        if len(rows)!=1:
            continue
        n,t=rows[0]
        if not n or not t or not 0<D(str(n))<=D(str(t)):
            continue
        share=D(str(n))/D(str(t))
        raw=list(financial.get(org) or [])
        profit,equity,sales,ebit,p23,p24=[D(str(x)) if x is not None else None for x in raw+[None]*(6-len(raw))]
        avg=value3=gain3=None
        if None not in (p23,p24,profit):
            avg=(p23+p24+profit)/3
            if equity is not None:
                value3=max(0,equity,10*avg)
                gain3=value3-max(0,equity)
        v=values.get(org)
        if v is None and equity is not None:
            ek=max(0.0,float(equity))
            v=Verdi(verdi=ek,ek=ek,metode='EK')
        value=gain=None
        if v is not None:
            value=D(str(v.verdi))
            gain=D(str(merverdi(1.0,v,AAR)))
        for j,x in enumerate((profit,sales,ebit,value,gain,p23,p24,avg,value3,gain3)):
            if x is not None:
                sums[j]+=share*x
                counts[j]+=1
    delvis={3,4}
    return [round(s) if m and (j in delvis or m==len(posts)) else None
            for j,(s,m) in enumerate(zip(sums,counts))],counts

def company_graph(stream):
    """eier-orgnr -> [(eid orgnr, eierandel)] fra aksjonærregisteret."""
    from verdimodell import eierandel
    raw=defaultdict(lambda:defaultdict(list))
    for _name,owner,_p,org,n,t in stream:
        owner,org=str(owner).strip(),str(org or '').strip()
        if re.fullmatch('[0-9]{9}',org) and owner!=org:
            raw[owner][org].append((n,t))
    graph={}
    for owner,posts in raw.items():
        edges=[(org,a) for org,rows in posts.items() if (a:=eierandel(rows)) is not None]
        if edges: graph[owner]=edges
    return graph

def reachable(start,graph,depth=8):
    seen=set(start)
    front=set(start)
    for _ in range(depth):
        front={o for f in front for o,_ in graph.get(f,())}-seen
        if not front: break
        seen|=front
    return seen

def industries(conn,orgs):
    try:
        if not conn.execute("select to_regclass('public.entity')").fetchone()[0]:
            return {}
        out={}
        orgs=sorted(orgs)
        with conn.transaction():
            for i in range(0,len(orgs),5000):
                out.update({o:k for o,k in conn.execute(
                    "SELECT orgnr::text,naeringskode::text FROM public.entity WHERE orgnr::text=ANY(%s)",(orgs[i:i+5000],)) if k})
        return out
    except Exception as e:
        print('Fant ikke næringskoder:',type(e).__name__)
        return {}

def build(c,taxes,stream,lookup,company_stream=(),industry=lambda orgs:{},balance=None,konsern=None):
    from verdimodell import Verdsetter
    pk=postnr_kommuner()
    people=defaultdict(list)
    keys=defaultdict(set)
    for name,b,i,w,s,p,kom,job in taxes:
        if not name or not re.fullmatch(r"(18|19|20)\d{2}",str(b)): continue
        k=norm(name),int(b)
        people[k].append((name,i,w,s,p,job,kom))
        parts=k[0].split()
        for alias in (k[0],' '.join(parts[-1:]+parts[:-1])):
            keys[alias,k[1]].add(k)
    holdings=defaultdict(lambda:defaultdict(list))
    identities=defaultdict(set)
    bad=set()
    for name,b,p,o,n,t in stream:
        alias=norm(name),int(b)
        matches=keys.get(alias)
        if not matches: continue
        if len(matches)!=1:
            bad.update(matches)
            continue
        k=next(iter(matches))
        identities[k].add((alias[0],norm(p)))
        holdings[k][str(o or '').strip()].append((n,t))
    orgs={o for posts in holdings.values() for o in posts if re.fullmatch('[0-9]{9}',o)}
    graph=company_graph(company_stream)
    alle=reachable(orgs,graph)
    print('Personer, mulige treff, selskaper direkte, med gjennomlys',len(people),len(holdings),len(orgs),len(alle),flush=True)
    financial=lookup(orgs)
    regnskap=balance(alle) if balance else {}
    konsern_r=konsern(alle) if konsern else {}
    from verdimodell import skaler_enhetsfeil
    rettet=skaler_enhetsfeil(regnskap,konsern_r)|skaler_enhetsfeil(konsern_r)
    if rettet:
        print(f'Trolig enhetsfeil (1000x) rettet i {len(rettet)} selskaper:',', '.join(sorted(rettet)[:20]),flush=True)
    naering=industry(alle)
    # Hovedverdi: konserntall der de finnes (fjerner interne gevinster og stopper
    # gjennomlyset), ellers selskapsregnskap med gjennomlys.
    vh=Verdsetter(regnskap=regnskap,eide=graph,naering=naering,aar=AAR,
                  konsern=konsern_r,bruk_konsern=True)
    values={o:vh.verdi(o) for o in orgs}
    # Sammenligning: bare selskapsregnskap med gjennomlys hele veien.
    vs=Verdsetter(regnskap=regnskap,eide=graph,naering=naering,aar=AAR)
    values_s={o:vs.verdi(o) for o in orgs}
    c.execute("""CREATE TABLE selskap(org TEXT PRIMARY KEY,verdi INTEGER,ek INTEGER,metode TEXT,
      driftsverdi INTEGER,netto_gjeld INTEGER,eide INTEGER,eide_mangler INTEGER,
      selskapsverdi INTEGER,selskap_metode TEXT)""")
    rnd=lambda x:None if x is None else round(x)
    c.executemany('INSERT INTO selskap VALUES (?,?,?,?,?,?,?,?,?,?)',
        [(o,rnd(v.verdi),rnd(v.ek),v.metode,rnd(v.driftsverdi),rnd(v.netto_gjeld),rnd(v.eide),v.eide_mangler,
          rnd(values_s[o].verdi) if values_s.get(o) else None,values_s[o].metode if values_s.get(o) else None)
         for o,v in values.items() if v is not None])
    # Feilsøking (python eiertall.py forklar ORGNR): eiertre, næringskoder og verdier for alle ledd.
    c.execute('CREATE TABLE eierskap(eier TEXT,org TEXT,andel REAL)')
    c.executemany('INSERT INTO eierskap VALUES (?,?,?)',[(e,o,a) for e in alle for o,a in graph.get(e,())])
    c.execute('CREATE INDEX idx_eierskap ON eierskap(eier)')
    c.execute('CREATE TABLE naering(org TEXT PRIMARY KEY,kode TEXT)')
    c.executemany('INSERT INTO naering VALUES (?,?)',naering.items())
    c.execute("""CREATE TABLE verdi_alle(org TEXT,variant TEXT,verdi INTEGER,ek INTEGER,metode TEXT,
      driftsverdi INTEGER,netto_gjeld INTEGER,eide INTEGER,eide_mangler INTEGER,PRIMARY KEY(org,variant))""")
    for navn,vt in (('hoved',vh),('selskap',vs)):
        c.executemany('INSERT INTO verdi_alle VALUES (?,?,?,?,?,?,?,?,?)',
            [(o,navn,rnd(v.verdi),rnd(v.ek),v.metode,rnd(v.driftsverdi),rnd(v.netto_gjeld),rnd(v.eide),v.eide_mangler)
             for o,v in vt._cache.items() if v is not None])
    for navn,vals_ in (('Verdimetode per selskap',values),('Bare selskapsregnskap',values_s)):
        metoder=defaultdict(int)
        for v in vals_.values(): metoder[v.metode if v else 'mangler']+=1
        print(navn,dict(metoder),flush=True)
    c.execute('''CREATE TABLE resultat(n TEXT,b INTEGER,name TEXT,job TEXT,income INTEGER,wealth INTEGER,
      profit INTEGER,sales INTEGER,ebit INTEGER,value INTEGER,gain INTEGER,combined INTEGER,scenario INTEGER,
      p23 INTEGER,p24 INTEGER,avg3 INTEGER,value3 INTEGER,gain3 INTEGER,scenario3 INTEGER,value_s INTEGER,coverage TEXT,PRIMARY KEY(n,b))''')
    for k,rows in people.items():
        name,i,w,s,_,_,_=rows[0]
        if len({r[1:4] for r in rows})!=1: continue
        jobs=', '.join(sorted({r[5] for r in rows if r[5]}))
        posts=holdings.get(k,{})
        post={str(r[4]).zfill(4) for r in rows if r[4]}
        ids=identities.get(k,set())
        codes={p[:4] for _,p in ids if re.match(r'^\d{4}\b',p)}
        # VG har bare kommune: sjekk den mot kommunen postnummeret i aksjonærregisteret ligger i.
        kommuner={str(r[6]).zfill(4) for r in rows if r[6]}
        kodekom={km for kode in codes for km in pk.get(kode,())}
        kontroll=bool((post and codes) or (kommuner and kodekom))
        if (k in bad or len(ids)>1 or len(post)>1 or (post and codes and post!=codes)
                or (kommuner and kodekom and not kommuner&kodekom)):
            posts={}
            label='Uklart treff'
        else:
            label='Ingen treff'
        vals,counts=calculate(posts,financial,values)
        vals_s,_=calculate(posts,financial,{o:values_s.get(o) or values.get(o) for o in posts})
        if posts:
            label=f'{counts[0]}/{len(posts)} resultat'
            label+=f' · {counts[3]}/{len(posts)} verdi'
            label+=f' · {counts[7]}/{len(posts)} tre år'
            if not kontroll: label+=' *'
        i,w=[int(x) if x is not None else None for x in (i,w)]
        combined=i+vals[0] if i is not None and vals[0] is not None else None
        scenario=w+vals[4] if w is not None and vals[4] is not None else None
        scenario3=w+vals[9] if w is not None and vals[9] is not None else None
        row=(*k,name,jobs,i,w,*vals[:5],combined,scenario,*vals[5:],scenario3,vals_s[3],label)
        c.execute('INSERT INTO resultat VALUES ('+','.join('?'*len(row))+')',row)
    for key in metrics:
        c.execute(f'CREATE INDEX idx_{key} ON resultat({key} DESC,n,b)')
    stats=c.execute('select count(*),count(profit),count(value),count(sales) from resultat').fetchone()
    print('Rader, resultat, verdi, omsetning',stats,flush=True)
    if not min(stats): raise RuntimeError('Mangler datagrunnlag. Beholder forrige kopi.')
    three=c.execute('select count(avg3),count(value3) from resultat').fetchone()
    print('Personer med tre års resultater og beregnet treårsverdi',three,flush=True)
    c.commit()
    return stats

metrics=('income','wealth','profit','sales','ebit','value','gain','combined','scenario','p23','p24','avg3','value3','gain3','scenario3','value_s')
def refresh():
    import psycopg,fcntl
    os.umask(0o077)
    STATE.mkdir(parents=True,exist_ok=True)
    with (STATE/'lock').open('w') as lock,tempfile.TemporaryDirectory(dir=STATE) as d:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        pid=sp.check_output(['systemctl','--user','show',WEB,'-p','MainPID','--value'],text=True).strip()
        env=dict(x.split('=',1) for x in Path('/proc',pid,'environ').read_bytes().decode().split('\0') if '=' in x)
        for k,v in env.items():
            if k.startswith(('DB','AWS_','SHAREHOLDER_','REGNSKAP_','DATABASE_URL','SKATT_')) or k=='REGION':
                os.environ[k]=v
        url=next(env[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if env.get(k))
        new=Path(d)/'ny'
        with psycopg.connect(url,connect_timeout=8) as conn,closing(sqlite3.connect(new)) as c:
            conn.read_only=True
            import balanse
            def balance(orgs):
                balanse.hent(sorted(orgs),AAR,maks=MAKS_BALANSE_PER_KJORING)
                return balanse.les(orgs)
            stats=build(c,sources(conn),owners(),lambda orgs:accounts(conn,orgs),
                        company_stream=owners(selskaper=True),industry=lambda orgs:industries(conn,orgs),balance=balance,
                        konsern=lambda orgs:balanse.les(orgs,typ='KONSERN'))
            if DB.exists():
                with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as old:
                    before=old.execute('select count(*),count(profit),count(value),count(sales) from resultat').fetchone()
                    if any(a<b*.8 for a,b in zip(stats,before)): raise RuntimeError('Dekningen falt over 20 %. Beholder forrige kopi.')
                    if any(col[1]=='value3' for col in old.execute('pragma table_info(resultat)')):
                        before3=old.execute('select count(value3) from resultat').fetchone()[0]
                        if c.execute('select count(value3) from resultat').fetchone()[0]<before3*.8:
                            raise RuntimeError('Treårsdekningen falt over 20 %. Beholder forrige kopi.')
        os.replace(new,DB)

def forklar(org,dybde=4,variant='selskap',bredde=8):
    """Skriver eiertreet under et selskap med verdier og regnskapstall per ledd."""
    import balanse
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as c:
        try:
            c.execute(f"attach '{balanse.DB.as_uri()}?mode=ro' as b")
        except sqlite3.OperationalError:
            pass
        m=lambda x:'-' if x is None else f'{x/1e6:,.0f}'
        def ebit(o,typ):
            try:
                return ' '.join(f"{a}:{m(r)}" for a,r in c.execute(
                    "select aar,driftsresultat from b.regnskap where org=? and type=? order by aar",(o,typ)))
            except sqlite3.OperationalError:
                return ''
        def vis(o,andel,nivaa,sti):
            rad=c.execute('select verdi,ek,metode,driftsverdi,netto_gjeld,eide,eide_mangler from verdi_alle where org=? and variant=?',(o,variant)).fetchone()
            hoved=c.execute("select verdi,metode from verdi_alle where org=? and variant='hoved'",(o,)).fetchone()
            kode=(c.execute('select kode from naering where org=?',(o,)).fetchone() or ['?'])[0]
            inn='  '*nivaa+(f'{andel:6.1%} ' if andel is not None else '')
            if rad is None:
                print(f'{inn}{o} [{kode}] ingen verdi (mangler regnskap)'); return
            v,ek,met,d,ng,e,mang=rad
            print(f'{inn}{o} [{kode}] {met}: verdi {m(v)}, EK {m(ek)}, drift {m(d)}, netto gjeld {m(ng)}, eide {m(e)}'
                  +(f' ({mang} uten grunnlag)' if mang else '')
                  +(f' | hoved {m(hoved[0])} ({hoved[1]})' if hoved and hoved[0]!=v else ''))
            print(f"{'  '*nivaa}         driftsres. selskap {ebit(o,'SELSKAP')}"+(f" | konsern {ebit(o,'KONSERN')}" if ebit(o,'KONSERN') else ''))
            if nivaa>=dybde or o in sti: return
            barn=c.execute('''select e.org,e.andel,coalesce(v.verdi,0)*e.andel bidrag from eierskap e
                left join verdi_alle v on v.org=e.org and v.variant=? where e.eier=? order by bidrag desc''',(variant,o)).fetchall()
            for b_,a,_ in barn[:bredde]:
                vis(b_,a,nivaa+1,sti|{o})
            if len(barn)>bredde: print(f"{'  '*(nivaa+1)}... {len(barn)-bredde} til")
        vis(org,None,0,set())

def register(bp):
    from flask import request,jsonify,abort
    @bp.post('/api/eierverdi')
    def eierverdi():
        q=request.get_json(silent=True)
        orgs=q.get('orgs') if isinstance(q,dict) else None
        if not isinstance(orgs,list) or len(orgs)>500 or not all(isinstance(o,str) and re.fullmatch('[0-9]{9}',o) for o in orgs):
            abort(400)
        if not DB.exists(): abort(503)
        with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as c:
            c.row_factory=sqlite3.Row
            try:
                rows=c.execute(f"select * from selskap where org in ({','.join('?'*len(orgs))})",orgs).fetchall() if orgs else []
            except sqlite3.OperationalError:
                abort(503)
        answer=jsonify(aar=AAR,selskap={r['org']:dict(r) for r in rows})
        answer.headers['Cache-Control']='private, no-store'
        return answer
    @bp.post('/api/eiertall')
    def eiertall_sok():
        q=request.get_json()
        if not isinstance(q,dict): abort(400)
        key=q.get('key','combined')
        page=q.get('page',0)
        term=q.get('term','')
        minimum=q.get('min')
        if (key not in metrics or type(page)!=int or not 0<=page<=10000 or
            not isinstance(term,str) or len(term)>120 or (minimum is not None and
            (type(minimum)!=int or abs(minimum)>10**16))): abort(400)
        if not DB.exists(): abort(503)
        where=[key+' IS NOT NULL']
        args=[]
        if minimum is not None:
            where.append(key+'>=?')
            args.append(minimum)
        for word in norm(term).split()[:10]:
            where.append("instr(n||' '||lower(job)||' '||b,?)>0")
            args.append(word)
        with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as c:
            c.row_factory=sqlite3.Row
            if 'person' in q:
                if type(q['person'])!=int: abort(400)
                rows=c.execute('select * from resultat where n=? and b=?',(norm(term),q['person'])).fetchall()
            else:
                try:
                    rows=c.execute('select * from resultat where '+' AND '.join(where)+f' order by {key} desc,n,b limit 51 offset ?',(*args,page*50)).fetchall()
                except sqlite3.OperationalError:
                    abort(503)   # kolonnen finnes først etter neste nattlige kjøring
        answer=jsonify(rows=[dict(r) for r in rows[:50]],more=len(rows)>50,stamp=time.strftime('%d.%m.%Y %H:%M',time.localtime(DB.stat().st_mtime)))
        answer.headers['Cache-Control']='private, no-store'
        return answer

JS=r"""
  const ownerFields={income:"Nettoinntekt",p23:"Resultat 2023",p24:"Resultat 2024",profit:"Resultat 2025",avg3:"Snitt 2023–25",value3:"Gammel verdi (10 × snittresultat)",gain3:"Gammel merverdi",scenario3:"Formue + gammel merverdi",combined:"Inntekt + resultat",sales:"Omsetningsandel",ebit:"Andel driftsresultat",wealth:"Nettoformue",value:"Aksjeverdi (modell)",value_s:"Aksjeverdi (bare selskapsregnskap)",gain:"Merverdi over skatteverdi",scenario:"Formue + merverdi"};
  const ownerMoney=x=>x==null?"–":nf0.format(x);
  async function ownerData(payload){
    const r=await fetch("/skatt/api/eiertall",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(payload)});
    if(!r.ok)throw Error();
    return r.json();
  }
  async function ownerSummary(m,p){
    const el=document.createElement("div");
    el.style.cssText="font-size:13px;line-height:1.65;margin:8px 0";
    m.children[1].after(el);
    try{
      const {rows}=await ownerData({term:p.navn,person:Number(p.fodselsaar)});
      const r=rows[0];
      if(!r||!el.isConnected)return;
      el.textContent="Eiermodell · 2025-andeler for alle år · "+r.coverage+" · "+["p23","p24","profit","avg3","combined","sales","ebit","value","value3","scenario3"].map(k=>ownerFields[k]+" "+ownerMoney(r[k])).join(" · ")+" kr. Mulig navnetreff. * Uten postnummerkontroll. Utbytte kan telles dobbelt.";
    }catch{el.textContent="Eiertall 2025 er ikke klare.";}
  }
  const ownerButton=document.createElement("button");
  ownerButton.type="button";ownerButton.textContent="Inntekt og eierskap 2025";
  ownerButton.style.cssText="color:white;background:#175998;padding:8px 12px;border:0;border-radius:6px;cursor:pointer";
  sokInput.parentElement.before(ownerButton);
  ownerButton.onclick=()=>{
    sokTreff.style.display="none";
    if(persongraf){persongraf.destroy();persongraf=null;}
    const m=document.getElementById("modal");
    document.getElementById("modalBak").style.display="flex";
    m.innerHTML='<button class="lukk" id="lukk">Lukk</button><h2>Inntekt og eierskap · 2025</h2><div style="display:flex;gap:8px;flex-wrap:wrap"><input type="search" placeholder="Navn, yrke eller fødselsår" aria-label="Søk i eiertall"><select aria-label="Ranger etter">'+Object.entries(ownerFields).map(([k,v])=>'<option value="'+k+'">'+v+'</option>').join("")+'</select><input type="number" step="1" placeholder="Minst (kr)" aria-label="Minste beløp"></div><p></p><section style="overflow:auto;max-height:48vh"></section><button>Forrige</button> <button>Neste</button><details style="font-size:13px;line-height:1.6;margin-top:12px"><summary>Metode og begrensninger</summary>Kun direkte eierskap ved årsslutt. Alle selskapstall vektes med eierandelen ved utgangen av 2025, også for tidligere år. Aksjeverdi per selskap er det høyeste av bokført egenkapital og 7 × snittlig driftsresultat 2023–2025 − netto rentebærende gjeld + verdien av selskaper det eier (gjennomlys av holdingselskaper). Eiendom bruker 14 ×, banker og forsikring bokført egenkapital. Netto gjeld er anslått som langsiktig gjeld − bankinnskudd − kortsiktige investeringer. Aksjeverdi vises også når bare noen poster har grunnlag; se Dekning. Gammel verdi er den tidligere metoden, 10 × snittresultat, til sammenligning. Inntekt + resultat er et scenario, ikke lønn. Utbytte kan telles dobbelt og gevinster kan være engangsbeløp. Merverdi er aksjeverdien minus 80 % av eierens andel av bokført egenkapital, som anslag på det skatteformuen allerede inneholder. Faktisk skatteverdi er ukjent. Formue + merverdi er et scenario. Navn og fødselsår kan gi feil treff. * betyr uten postnummer- eller kommunekontroll. Strek betyr manglende grunnlag, også ved flere aksjeklasser. Kun rader med kjent sorteringsverdi vises.</details>';
    const [term,min]=m.querySelectorAll("input"),sel=m.querySelector("select"),out=m.querySelector("section"),info=m.querySelector("p"),[,prev,next]=m.querySelectorAll("button");
    sel.value="combined";
    let page=0,seq=0,timer;
    async function draw(){
      const nr=++seq;
      prev.disabled=next.disabled=true;
      try{
        const d=await ownerData({term:term.value.trim(),key:sel.value,page,min:min.value===""?null:Number(min.value)});
        if(seq!==nr||!out.isConnected)return;
        info.textContent="Side "+(page+1)+" · Oppdatert "+d.stamp+" · Kroner · 2025-eierandeler for alle år. Modelltall kan inkludere utbytte to ganger.";
        const keys=[sel.value,...Object.keys(ownerFields).filter(k=>k!==sel.value)];
        out.innerHTML=d.rows.length?'<table style="white-space:nowrap"><thead><tr><th>Navn og fødselsår</th>'+keys.map(k=>'<th>'+ownerFields[k]+'</th>').join("")+'<th>Dekning</th><th>Yrke</th></tr></thead><tbody>'+d.rows.map(r=>'<tr><td class="v">'+esc(tittelNavn(r.name))+' ('+r.b+')</td>'+keys.map(k=>'<td>'+ownerMoney(r[k])+'</td>').join("")+'<td>'+esc(r.coverage)+'</td><td>'+esc(r.job)+'</td></tr>').join("")+'</tbody></table>':"Ingen treff";
        prev.disabled=!page;next.disabled=!d.more;
      }catch{if(seq===nr)out.textContent="Kunne ikke lese eiertall. Kontroller oppdateringsjobben.";}
    }
    for(const el of [term,sel,min])el.oninput=()=>{page=0;seq++;clearTimeout(timer);timer=setTimeout(draw,200);};
    prev.onclick=()=>{page--;draw();};next.onclick=()=>{page++;draw();};draw();
  };
"""

def patch(py,html):
    if 'register_eiertall' in py:
        import ast,hashlib
        old=Path('eiertall.py').read_bytes()
        if hashlib.sha256(old).hexdigest()!='e0fb6e01889078624c530b3188aeac28192e5999d5221f1819a9549330a9624e':
            raise SystemExit('Ukjent eller allerede oppdatert eiertall.py')
        previous=next(ast.literal_eval(node.value) for node in ast.parse(old).body if isinstance(node,ast.Assign) and getattr(node.targets[0],'id','')=='JS')
        if html.count(previous)!=1: raise SystemExit('Uventet versjon av eiertabellen')
        html=html.replace(previous,'').replace('\n      ownerSummary(m,p);','')
        py=py.replace('\nfrom eiertall import register as register_eiertall\nregister_eiertall(skatt_bp)\n','')
        if 'register_eiertall' in py or 'ownerSummary(m,p);' in html: raise SystemExit('Uventet installasjon')
    py+='\nfrom eiertall import register as register_eiertall\nregister_eiertall(skatt_bp)\n'
    for marker,extra in [('  let sokNr = 0;',JS),('personPanel(m,p);','\n      ownerSummary(m,p);')]:
        if html.count(marker)!=1: raise RuntimeError('Uventet mal: '+marker)
        html=html.replace(marker,marker+extra)
    from jinja2 import Environment
    Environment().parse(html)
    compile(py,'skatt_routes.py','exec')
    return py,html

def install():
    root=Path.cwd()
    route=root/'skatt_routes.py'
    tpl=root/'templates/skatt.html'
    module=root/'eiertall.py'
    units=HOME/'.config/systemd/user'
    units.mkdir(parents=True,exist_ok=True)
    job='eiertall2025.service'
    timer='eiertall2025.timer'
    py,html=patch(route.read_text(),tpl.read_text())
    files={module:Path(__file__).read_bytes(),route:py.encode(),tpl:html.encode(),
      units/job:f"""[Unit]
Description=Oppdater eiertall 2025
After={WEB}
[Service]
Type=oneshot
WorkingDirectory={root}
ExecStart={root}/.venv/bin/python -u {module} refresh
Nice=10
TimeoutStartSec=90min
UMask=0077
""".encode(),
      units/timer:b"""[Unit]
Description=Nattlig oppdatering av eiertall
[Timer]
OnCalendar=*-*-* 04:35:00
Persistent=true
[Install]
WantedBy=timers.target
"""}
    def ctl(*args):
        sp.run(['systemctl','--user',*args],check=True)
    ctl('is-active','--quiet',WEB)
    upgrade='register_eiertall' in route.read_text()
    if upgrade:
        if not all(p.exists() and p.read_bytes()==files[p] for p in (units/job,units/timer)):
            raise RuntimeError('Uventede jobbinnstillinger')
        if sp.run(['systemctl','--user','is-active','--quiet',job]).returncode==0: raise RuntimeError('Jobben kjører allerede')
    elif any(p.exists() for p in (module,units/job,units/timer)): raise RuntimeError('Eksisterende installasjon')
    STATE.mkdir(parents=True,exist_ok=True,mode=0o700)
    backup=Path(tempfile.mkdtemp(dir=STATE,prefix='backup-'))
    print('Sikkerhetskopi',backup,flush=True)
    old={p:p.read_bytes() if p.exists() else None for p in files}
    for p,v in old.items():
        if v is not None:(backup/p.name).write_bytes(v)
    def put(p,v):
        with tempfile.NamedTemporaryFile(dir=p.parent,delete=False) as tmp:tmp.write(v)
        os.chmod(tmp.name,p.stat().st_mode&0o777 if p.exists() else 0o600)
        os.replace(tmp.name,p)
    try:
        put(module,files[module])
        for p in (units/job,units/timer):put(p,files[p])
        ctl('daemon-reload')
        ctl('start',job)
        with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as verify:
            print('Personer med resultat for 2023, 2024, 2025, snitt og treårsverdi',verify.execute('select count(p23),count(p24),count(profit),count(avg3),count(value3) from resultat').fetchone())
        if any(p.read_bytes()!=old[p] for p in (route,tpl)):
            raise RuntimeError('Filer endret under kjøring')
        for p in (route,tpl):put(p,files[p])
        sp.run([sys.executable,'-c','import skatt_routes; from flask import Flask; a=Flask("test"); a.register_blueprint(skatt_routes.skatt_bp); assert any(r.rule=="/skatt/api/eiertall" for r in a.url_map.iter_rules())'],check=True)
        ctl('restart',WEB)
        for _ in range(25):
            time.sleep(1)
            r=sp.run(['curl','-s','-o','/dev/null','-w','%{http_code}','--max-time','3','http://127.0.0.1:8800/skatt/'],capture_output=True)
            if r.stdout in (b'302',b'303',b'401',b'403'):break
        else: raise RuntimeError('Tilgangskontroll ikke bekreftet')
        ctl('is-active','--quiet',WEB)
        ctl('enable','--now',timer)
    except BaseException:
        sp.run(['journalctl','--user','-u',job,'-n','15','--no-pager'])
        if not upgrade: sp.run(['systemctl','--user','disable','--now',timer])
        for p,v in old.items():
            if p.exists() and p.read_bytes()!=files[p]:continue
            if v is None:p.unlink(missing_ok=True)
            else:put(p,v)
        ctl('daemon-reload')
        ctl('restart',WEB)
        raise
    print('Eiertall 2025 er klare. Nattlig oppdatering kl. 04.35.')
if __name__=='__main__':
    if sys.argv[1:]==['refresh']: refresh()
    elif sys.argv[1:2]==['forklar'] and len(sys.argv)>2:
        forklar(sys.argv[2],int(sys.argv[3]) if len(sys.argv)>3 else 4)
    elif sys.argv[1:]==['balanse']:
        # Første fulle henting fra Brreg uten tak.
        MAKS_BALANSE_PER_KJORING=None
        refresh()
    elif sys.argv[1:]==['install']: install()
