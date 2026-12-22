"""Build a local analytical snapshot without database credentials in Flask."""
import csv
import datetime as dt
import math
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
from contextlib import closing

DB = Path.home()/'.local/state/regnskap-analyse/historikk.sqlite'
SQL = """
BEGIN READ ONLY;
SET LOCAL statement_timeout='20min';
SET LOCAL DateStyle='ISO, YMD';
SET LOCAL lock_timeout='3s';
COPY (
 SELECT h.orgnr, e.navn, lpad(e.kommunenummer::text,4,'0'), e.naeringskode, h.regnskapstype,
        h.regnskapsperiode_fra::date, h.regnskapsperiode_til::date,
        h.sum_driftsinntekter, h.driftsresultat, h.sum_egenkapital,
        h.sum_eiendeler, h.fetched_at
 FROM regnskap_v2.entydige h
 LEFT JOIN public.entity e ON e.orgnr::text=h.orgnr::text
 WHERE upper(trim(h.valuta::text))='NOK'
 AND h.regnskapsperiode_fra IS NOT NULL AND h.regnskapsperiode_til IS NOT NULL
) TO STDOUT WITH CSV;
COMMIT;
"""
def number(x):
    if not x:
        return None
    value = float(x)
    return value if math.isfinite(value) else None

def source(rows):
    for org,name,municipality,industry,kind,start,end,revenue,profit,equity,assets,fetched in rows:
        if not (kind and org and start.endswith('-01-01') and end==start[:4]+'-12-31'):
            continue
        yield (org,name or org,(name or org).casefold(),municipality,industry,kind,
               int(start[:4]),number(revenue),number(profit),number(equity),number(assets),fetched)

def build(c,rows):
    c.execute('''CREATE TABLE raw(org TEXT,name TEXT,search TEXT,municipality TEXT,industry TEXT,
              kind TEXT,year INTEGER,revenue REAL,profit REAL,equity REAL,assets REAL,fetched TEXT)''')
    c.executemany('INSERT INTO raw VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',source(rows))
    c.executescript("""
    CREATE INDEX by_period ON raw(org,kind,year);
    CREATE TABLE annual AS SELECT org,name,search,municipality,industry,kind,year,revenue,profit,
      CASE WHEN revenue>0 THEN 100.0*profit/revenue END AS margin,
      CASE WHEN assets>0 THEN 100.0*equity/assets END AS solidity
      FROM raw GROUP BY org,kind,year HAVING count(*)=1;
    CREATE UNIQUE INDEX one_period ON annual(org,kind,year);
    CREATE TABLE pairs AS SELECT a.*,b.revenue AS prev,b.margin AS old_margin,
        100.0*(a.revenue-b.revenue)/b.revenue AS growth,
        a.margin-b.margin AS delta,a.solidity-b.solidity AS equity_delta
        FROM annual a JOIN annual b ON b.org=a.org AND b.kind=a.kind AND b.year=a.year-1
        WHERE b.revenue>0 AND a.revenue>=0;
    CREATE INDEX by_year ON pairs(year,kind,revenue);
    CREATE TABLE meta AS SELECT datetime('now') AS stamp,max(fetched) AS fetched,
      count(*)-(SELECT count(*) FROM annual) AS skipped FROM raw;
    DROP TABLE raw;
    """)
    if not c.execute('SELECT 1 FROM pairs LIMIT 1').fetchone():
        raise ValueError('Ingen sammenlignbare regnskaper. Beholder forrige kopi.')
    c.commit()

def refresh():
    DB.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=DB.parent) as tmp:
        dest=Path(tmp)/'new.db'
        with closing(sqlite3.connect(dest)) as c:
            with subprocess.Popen(['sudo','-u','postgres','psql','-Xq','-v','ON_ERROR_STOP=1',
                                   '-d','regnskap','-c',SQL],stdout=subprocess.PIPE,
                                   text=True,encoding='utf-8') as p:
                try:
                    build(c,csv.reader(p.stdout))
                finally:
                    p.stdout.close()
                if p.wait():
                    raise RuntimeError('PostgreSQL-avlesning feilet')
            print('Sammenlignbare årspar:',c.execute('SELECT count(*) FROM pairs').fetchone()[0])
            c.execute('VACUUM')
        dest.chmod(0o600)
        os.replace(dest,DB)

SORT={'revenue':'revenue DESC','growth':'growth DESC','delta':'delta DESC',
      'fall':'delta ASC','solidity':'solidity ASC','margin':'margin DESC','down':'growth ASC'}
def read(c,args):
    c.row_factory=sqlite3.Row
    choices=c.execute('SELECT year,kind,count(*) AS n FROM pairs GROUP BY year,kind ORDER BY year DESC,n DESC').fetchall()
    current=dt.date.today().year
    default=next((o for o in choices if o['year']<current),choices[0])
    selected=next((o for o in choices if args.get('pair')==str(o['year'])+'|'+o['kind']),default)
    year,kind=selected['year'],selected['kind']
    clauses=['year=?','kind=?']
    params=[year,kind]
    def use(expr,*args):
        clauses.append(expr)
        params.extend(args)
    term=args.get('q','').strip()[:100].casefold()
    if term:
        use('(instr(search,?)>0 OR instr(org,?)>0)',term,term)
    for col in ('industry','municipality'):
        val=args.get(col,'').strip()[:12]
        if val:
            use('instr('+col+',?)=1',val)
    for col,op,mult in [('revenue','>=',1e6),('growth','>=',1),('delta','>=',1),('solidity','<=',1)]:
        val=args.get(col,'').strip()
        if val:
            x=number(val.replace(',','.'))
            if x is None or abs(x)>1e12:
                raise ValueError
            use(col+op+'?',x*mult)
    if args.get('weak'):
        use('growth<0 AND delta<0 AND equity_delta<0')
    where=' FROM pairs WHERE '+' AND '.join(clauses)
    summary=c.execute('''SELECT count(*) AS n,100.0*(sum(revenue)/sum(prev)-1) AS growth,
         100.0*sum(profit)/sum(CASE WHEN profit IS NOT NULL THEN revenue END) AS margin,
         count(solidity) AS covered,avg(solidity) AS solidity,count(profit) AS profit_n'''+where,params).fetchone()
    pages=max(1,(summary['n']+49)//50)
    page=max(1,min(pages,int(args.get('page','1'))))
    order=SORT.get(args.get('sort'),'revenue DESC')
    rows=c.execute('SELECT *'+where+' ORDER BY '+order+' NULLS LAST,org LIMIT 50 OFFSET ?',params+[(page-1)*50]).fetchall()
    return dict(choices=choices,year=year,kind=kind,summary=summary,rows=rows,page=page,pages=pages,
                meta=c.execute('SELECT * FROM meta').fetchone())

def history_view():
    from flask import request,render_template,make_response,abort
    if not DB.exists():
        abort(503)
    try:
        with closing(sqlite3.connect(DB.as_uri()+'?mode=ro')) as c:
            result=read(c,request.args)
    except ValueError:
        return 'Ugyldig tall i filteret. Gå tilbake og kontroller feltet.',400
    def fmt(x,d=1):
        return '–' if x is None else f'{x:,.{d}f}'.replace(',',' ').replace('.',',').replace('-','−')
    response=make_response(render_template('historikk_v2.html',fmt=fmt,**result))
    response.headers['Cache-Control']='private, no-store'
    return response

if __name__=='__main__':
    refresh()
