"""Personanalyse. Ingen koblinger mellom personer og selskaper lagres."""
import csv
import os
import re
import sqlite3
import subprocess
import tempfile
from collections import defaultdict
from contextlib import closing
from pathlib import Path

DB = Path.home()/'.local/state/regnskap-analyse/personregnskap.sqlite'
QUERY = """
BEGIN READ ONLY;
SET LOCAL statement_timeout='15min';
COPY (
 SELECT h.orgnr,extract(year from h.regnskapsperiode_til)::int,h.regnskapstype,
 h.sum_driftsinntekter,h.driftsresultat,h.sum_egenkapital,
 coalesce(j->>'aarsresultat',j->>'arsresultat',j->>'årsresultat'),
 coalesce(j->>'utbytte',j->>'avsatt_utbytte',j->>'sum_utbytte'),
 coalesce(j->>'lonnskostnad',j->>'lonnskostnader'),
 e.naeringskode
 FROM regnskap_v2.entydige h
 LEFT JOIN public.entity e ON e.orgnr::text=h.orgnr::text
 CROSS JOIN LATERAL (SELECT to_jsonb(h) AS j) f
 WHERE upper(trim(h.valuta::text))='NOK'
 AND to_char(h.regnskapsperiode_fra,'MMDD')='0101'
 AND to_char(h.regnskapsperiode_til,'MMDD')='1231'
 AND extract(year from h.regnskapsperiode_fra)=extract(year from h.regnskapsperiode_til)
) TO STDOUT WITH CSV;
COMMIT;
"""

def build(c,rows):
    c.execute('CREATE TABLE a(org TEXT,y INTEGER,kind TEXT,sales REAL,ebit REAL,equity REAL,profit REAL,div REAL,wages REAL,industry TEXT)')
    def values():
        for org,y,k,*v in rows:
            if k.upper().strip() in ('SELSKAP','SELSKAPSREGNSKAP','SELSKAPSREGNSKAP (S)'):
                yield org,int(y),k,*(float(n) if n else None for n in v[:-1]),v[-1]
    c.executemany('INSERT INTO a VALUES (?,?,?,?,?,?,?,?,?,?)',values())
    c.execute('CREATE INDEX period ON a(org,y)')
    n=c.execute('SELECT count(*),count(profit),count(div),max(y) FROM a').fetchone()
    print('Selskapsregnskap, med årsresultat, med utbytte, siste år',n)
    if not n[0]:
        raise ValueError('Ingen ordinære selskapsregnskap. Kontroller regnskapstype.')
    c.execute("CREATE TABLE meta AS SELECT date('now') AS stamp")
    c.commit()

def refresh():
    DB.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=DB.parent) as folder:
        new=Path(folder)/'snapshot'
        with closing(sqlite3.connect(new)) as c, subprocess.Popen(
                ['sudo','-u','postgres','psql','-Xq','-v','ON_ERROR_STOP=1','-d','regnskap','-c',QUERY],
                stdout=subprocess.PIPE,text=True,encoding='utf8') as proc:
            try:
                build(c,csv.reader(proc.stdout))
            finally:
                proc.stdout.close()
            if proc.wait():
                raise RuntimeError('Avbrutt lesing')
        new.chmod(0o600)
        os.replace(new,DB)

def norm(name):
    return ' '.join(str(name).casefold().split())

def holdings(conn,name,birth):
    from aksjonaer_routes import _load_table_columns,SHAREHOLDER_TABLE,_qualified_table
    from psycopg import sql
    conn.read_only=True
    conn.execute("SET LOCAL statement_timeout='12s'")
    schema,fields=_load_table_columns(conn,SHAREHOLDER_TABLE)
    def col(*keys,required=False):
        for key in keys:
            if key in fields:
                return sql.Identifier(key)
        if required:
            raise ValueError('Mangler felt i aksjonærregisteret')
        return sql.SQL('NULL')
    year=sql.SQL('aar::int') if 'aar' in fields else sql.SQL('extract(year from snapshot_date::date)::int')
    query=sql.SQL("""SELECT {},orgnr::text,{},{}::text,{}, {}, {},shareholder_name
        FROM {} WHERE {}::text=%s AND lower(trim(shareholder_name)) IN (%s,%s)
        LIMIT 501""").format(year,col('selskap','company_name'),col('postal_place','postnr_sted','postcode_place'),
        col('shares_count','shares_owned',required=True),col('company_shares_count','company_total_shares',required=True),
        col('aksjeklasse','share_class'),_qualified_table(schema,SHAREHOLDER_TABLE),
        col('shareholder_identifier','fodselsaar_orgnr','shareholder_birth_year_or_orgnr',required=True))
    parts=name.split()
    return conn.execute(query,(str(birth),name,' '.join(parts[-1:]+parts[:-1]))).fetchall()


def latest_accounts(orgs):
    from aksjonaer_routes import (connect_db, _load_table_columns, _qualified_table,
        _fetch_regnskap_batch_from_conn, _fetch_regnskap_batch_from_internal_db)
    from psycopg import sql
    query = """SELECT orgnr::text AS org, regnskapsaar AS y,
        sum_driftsinntekter AS sales, driftsresultat AS ebit,
        aarsresultat AS profit, sum_egenkapital AS equity,
        coalesce(to_jsonb(t)->>'lonnskostnad',to_jsonb(t)->>'lonnskostnader') AS wages
        FROM {} t WHERE orgnr=ANY(%s)"""
    found = {}
    def add(rows):
        for row in rows:
            org = str(row['org']).strip()
            if org in found:
                continue
            try:
                values = {k:float(row[k]) if row.get(k) is not None else None
                          for k in ('sales','ebit','profit','equity','wages')}
                if any(v is not None for v in values.values()):
                    found[org] = dict(values,y=int(row['y']) if row.get('y') else None)
            except (ValueError,TypeError):
                continue
    def basic(rows):
        add(dict(org=k,profit=v.get('aarsresultat'),equity=v.get('sum_egenkapital'))
            for k,v in rows.items())
    try:
        with connect_db() as conn:
            conn.read_only=True
            conn.execute("SET LOCAL statement_timeout='5s'")
            schema,cols=_load_table_columns(conn,'regnskap_siste')
            if {'regnskapsaar','sum_driftsinntekter','driftsresultat','aarsresultat','sum_egenkapital'} <= set(cols):
                q=sql.SQL(query).format(_qualified_table(schema,'regnskap_siste'))
                rows=conn.execute(q,(orgs,)).fetchall()
                add(dict(zip(('org','y','sales','ebit','profit','equity','wages'),r)) for r in rows)
            elif cols:
                basic(_fetch_regnskap_batch_from_conn(conn,orgs))
    except Exception:
        pass
    missing=sorted(set(orgs)-found.keys())
    if missing:
        try:
            from Fastapi_Backend import fetch_all
            add(fetch_all(query.format('regnskap_siste'),[missing]))
        except Exception:
            try:
                basic(_fetch_regnskap_batch_from_internal_db(missing))
            except Exception:
                if not found:
                    raise
    return found

def supplement(years):
    targets=[(a['year'],c) for a in years for c in a.get('companies',[])
             if any(c['account'].get(k) is None for k in ('profit','equity','sales','ebit','wages'))]
    if not targets:
        return
    try:
        latest=latest_accounts(sorted({str(c['org']).strip() for _,c in targets}))
    except Exception as exc:
        import logging
        logging.getLogger(__name__).warning('Reserveoppslag feilet (%s)',type(exc).__name__)
        return
    for year,c in targets:
        row=latest.get(str(c['org']).strip())
        if not row:
            continue
        if row['y']==year:
            account=c['account']
            for k,v in row.items():
                if v is not None and account.get(k) is None:
                    account[k]=v
                    c['supplemented']=True
        elif not c['account'] or all(c['account'].get(k) is None for k in ('profit','equity','sales','ebit','wages')):
            c['latest']=row

def analyse(c,tax,rows):
    if len(rows)>500:
        return dict(error='For mange eierposter til sikker kobling.')
    byyear=defaultdict(list)
    for r in rows:
        if r[0]:
            byyear[int(r[0])].append(r)
    c.row_factory=sqlite3.Row
    years=[]
    for year,group in sorted(byyear.items(),reverse=True):
        records=[r for r in tax if r['aar']==year]
        post={str(r['postnummer']).zfill(4) for r in records if r.get('postnummer')}
        places={norm(r[3]) for r in group if r[3]}
        codes={m[0] for place in places if (m:=re.match(r'\d{4}\b',place))}
        if (len(places)>1 or len(post)>1 or len({norm(r[7]) for r in group})>1
            or len({(r['formue'],r['inntekt'],r['skatt']) for r in records})>1
            or (codes and post and codes!=post)):
            years.append(dict(year=year,blocked=True))
            continue
        companies=[]
        for org in sorted({r[1] for r in group if r[1]}):
            items=[r for r in group if r[1]==org]
            _,_,title,_,owned,total,_,_=items[0]
            # Klassespesifikke nevnere eller duplikater kan gi feil eierbrøk.
            share=None
            if len(items)==1 and total and owned and 0<float(owned)<=float(total):
                share=float(owned)/float(total)
            data=c.execute('SELECT * FROM a WHERE org=? AND y=?',(org,year)).fetchall()
            account=dict(data[0]) if len(data)==1 else {}
            companies.append(dict(org=org,title=title or org,share=share,account=account))
        years.append(dict(year=year,postal=bool(codes and post),companies=companies,
                          tax=records[0] if records else None))
    supplement(years)
    return dict(years=years,stamp=c.execute('SELECT stamp FROM meta').fetchone()[0])

def register(bp,lookup):
    from flask import jsonify, request, abort, current_app
    @bp.post('/api/personanalyse')
    def personanalyse():
        if not request.is_json:
            abort(415)
        q=request.get_json()
        if not isinstance(q,dict) or not isinstance(q.get('name'),str) or not re.fullmatch('[0-9]{4}',str(q.get('birth'))):
            abort(400)
        name,birth=norm(q['name']),int(q['birth'])
        if not 2<=len(name)<=150:
            abort(400)
        try:
            tax=[]
            for table,extra in [('vg','NULL'),('ba','postnummer')]:
                tax.extend(lookup(f'SELECT aar,inntekt,formue,skatt,{extra} AS postnummer FROM {table} WHERE navn_sok=? AND fodselsaar=?',(name,birth)) or [])
            if not tax:
                abort(404)
            from aksjonaer_routes import connect_db
            with connect_db() as conn:
                rows=holdings(conn,name,birth)
            with closing(sqlite3.connect(DB.resolve().as_uri()+'?mode=ro',uri=True)) as c:
                result=analyse(c,tax,rows)
        except Exception as exc:
            from werkzeug.exceptions import HTTPException
            if isinstance(exc,HTTPException):
                raise
            current_app.logger.warning('Personanalyse utilgjengelig (%s)',type(exc).__name__)
            result=dict(error='Kunne ikke lese aksjonærregisteret eller regnskapskopien. Prøv igjen senere.')
        answer=jsonify(result)
        answer.headers['Cache-Control']='private, no-store'
        return answer

if __name__=='__main__':
    refresh()
