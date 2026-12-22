from flask import request,abort,jsonify
import os
from contextlib import closing
import psycopg
from psycopg.rows import dict_row
import re

from pathlib import Path
import json
from functools import lru_cache

COUNTIES={'03':'Oslo','11':'Rogaland','15':'Møre og Romsdal','18':'Nordland','31':'Østfold',
          '32':'Akershus','33':'Buskerud','34':'Innlandet','39':'Vestfold','40':'Telemark',
          '42':'Agder','46':'Vestland','50':'Trøndelag','55':'Troms','56':'Finnmark'}

@lru_cache(maxsize=1)
def areas():
    return json.loads(Path(__file__).with_name('norges_eiere_post.json').read_bytes())

def postcodes(county,town):
    if type(county)!=str or type(town)!=str:abort(400)
    if not county and not town:return None
    if county and county not in COUNTIES:abort(400)
    if town and (town not in areas() or not town.startswith(county)):abort(400)
    codes=[p for k,(_,posts) in areas().items() if k.startswith(town or county) for p in posts]
    if not codes:abort(400)
    return codes

def source25(level):
    if type(level)!=int or level not in (0,1,2):abort(400)
    if not level:return 'eierskap.person_arsdata_2025'
    return f"""(SELECT * FROM eierskap.person_arsdata_2025
         WHERE id NOT IN (SELECT id FROM eierskap.fleks_2025 WHERE tier<={level})
         UNION ALL SELECT * FROM eierskap.fleks_2025 WHERE tier<={level}) selected25"""

def register(bp):
    @bp.post('/api/norges-eiere-2025')
    def norges_eiere_2025():
        args=request.get_json()
        if not isinstance(args,dict):abort(400)
        level=args.get('level',0)
        source=source25(level)
        key=args.get('sort','val')
        term=args.get('term','')
        page=args.get('page',0)
        minimum=args.get('minimum',0)
        detail=args.get('id')
        if (key not in ('val','val3','profit','equity','sales','ebit','gain','scenario','wageplus','avg3','divs')
            or type(term)!=str or len(term)>100 or type(page)!=int or not 0<=page<=100000
            or type(minimum)!=int or minimum not in (0,5,20,50,100)
            or detail is not None and (type(detail)!=int or not 0<detail<10**9)):abort(400)
        codes=postcodes(args.get('county',''),args.get('town',''))
        url=next(os.environ[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if os.environ.get(k))
        with psycopg.connect(url,connect_timeout=5,row_factory=dict_row) as c:
            c.read_only=True
            c.isolation_level=psycopg.IsolationLevel.REPEATABLE_READ
            c.execute("SET LOCAL statement_timeout='12s'")
            stats=c.execute('SELECT * FROM eierskap.status_2025').fetchone()
            if level:
                stats['skatt']+=c.execute('SELECT count(*) extra FROM eierskap.fleks_2025 WHERE tier<=%s',(level,)).fetchone()['extra']
            if detail:
                if args.get('version')!=str(stats['updated']):abort(409)
                rows=c.execute("""SELECT p.title,p.org,p.share,p.classes,p.lines,p.owns_other,
                    round(p.share*v.profit) profit,round(p.share*v.sales) sales,
                    round(p.share*v.ebit) ebit,round(p.share*v.equity) equity,
                    round(p.share*v.val) val,round(p.share*v.val3) val3,
                    round(p.share*v.divs) divs,round(p.share*v.avg3) avg3,
                    round(v.sales) company_sales,round(v.ebit) company_ebit,
                    round(v.profit) company_profit,round(v.equity) company_equity,
                    round(v.divs) company_divs,round(v.avg3) company_avg3,
                    round(v.val) company_val,round(v.val3) company_val3,
                    v.ebit/nullif(v.sales,0) margin,v.enhetsjustert
                    FROM eierskap.poster_2025 p LEFT JOIN eierskap.selskapsverdi_2025 v USING(org)
                    WHERE p.id=%s ORDER BY val DESC NULLS LAST,p.org LIMIT 51 OFFSET %s""",(detail,page*50)).fetchall()
            else:
                where=[]; params=[]
                if codes:
                    where.append("country='NO' AND left(place,4)=ANY(%s::text[]) AND substring(place,5,1) IN ('',' ')")
                    params.append(codes)
                for word in term.lower().split()[:8]:
                    where.append("strpos(n||' '||lower(place)||' '||ident,%s)>0")
                    params.append(word)
                if minimum:
                    where.append('biggest >= %s::numeric/100')
                    params.append(minimum)
                if args.get('partial') is not True:
                    metric={'scenario':'gain','wageplus':'profit'}.get(key,key)
                    where.append(f'n_{metric}=posts')
                if not term.strip() or args.get('partial') is not True:
                    where.append(key+' IS NOT NULL')
                if args.get('no') is True:where.append("country='NO'")
                if args.get('tax') is True:where.append('taxmatch IS NOT NULL')
                cond=' AND '.join(where) or 'TRUE'
                rows=c.execute(f"""SELECT * FROM {source} WHERE {cond}
                ORDER BY {key} DESC NULLS LAST,id LIMIT 51 OFFSET %s""",(*params,page*50)).fetchall()
        geo=None
        if args.get('areas') is True:
            geo={'counties':COUNTIES,'towns':{k:v[0] for k,v in areas().items()}}
        res=jsonify(areas=geo,stats=stats,version=str(stats['updated']),rows=rows[:50],more=len(rows)>50)
        res.headers['Cache-Control']='private, no-store'
        return res
