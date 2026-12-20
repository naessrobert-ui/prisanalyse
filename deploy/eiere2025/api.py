from flask import request,abort,jsonify
import os
from contextlib import closing
import psycopg
from psycopg.rows import dict_row
import re

def register(bp):
    @bp.post('/api/norges-eiere-2025')
    def norges_eiere_2025():
        args=request.get_json()
        if not isinstance(args,dict):abort(400)
        key=args.get('sort','val')
        term=args.get('term','')
        page=args.get('page',0)
        minimum=args.get('minimum',0)
        detail=args.get('id')
        if (key not in ('val','val3','profit','equity','sales','ebit','gain','scenario','wageplus','avg3','divs')
            or type(term)!=str or len(term)>100 or type(page)!=int or not 0<=page<=100000
            or type(minimum)!=int or minimum not in (0,5,20,50,100)
            or detail is not None and (type(detail)!=int or not 0<detail<10**9)):abort(400)
        url=next(os.environ[k] for k in ('SKATT_DATABASE_URL','REGNSKAP_DATABASE_URL','DATABASE_URL_REGNSKAP') if os.environ.get(k))
        with psycopg.connect(url,connect_timeout=5,row_factory=dict_row) as c:
            c.read_only=True
            c.isolation_level=psycopg.IsolationLevel.REPEATABLE_READ
            c.execute("SET LOCAL statement_timeout='12s'")
            stats=c.execute('SELECT * FROM eierskap.status_2025').fetchone()
            if detail:
                if args.get('version')!=str(stats['updated']):abort(409)
                rows=c.execute("""SELECT p.title,p.org,p.share,p.classes,p.lines,p.owns_other,
                    round(p.share*v.profit) profit,round(p.share*v.sales) sales,
                    round(p.share*v.ebit) ebit,round(p.share*v.equity) equity,
                    round(p.share*v.val) val,round(p.share*v.val3) val3
                    FROM eierskap.poster_2025 p LEFT JOIN eierskap.selskapsverdi_2025 v USING(org)
                    WHERE p.id=%s ORDER BY val DESC NULLS LAST,p.org LIMIT 51 OFFSET %s""",(detail,page*50)).fetchall()
            else:
                where=[]; params=[]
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
                rows=c.execute(f"""SELECT * FROM eierskap.person_arsdata_2025 WHERE {cond}
                ORDER BY {key} DESC NULLS LAST,id LIMIT 51 OFFSET %s""",(*params,page*50)).fetchall()
        res=jsonify(stats=stats,version=str(stats['updated']),rows=rows[:50],more=len(rows)>50)
        res.headers['Cache-Control']='private, no-store'
        return res
