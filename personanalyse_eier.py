"""Separate søk i aksjonærregisteret uten krav om skattetreff."""
from personanalyse import norm, analyse, DB
from contextlib import closing
import sqlite3
import re
from flask import request, jsonify, abort, current_app
from psycopg import sql


def query(conn, tokens=None, key=None):
    from aksjonaer_routes import _load_table_columns, SHAREHOLDER_TABLE, _qualified_table
    conn.read_only=True
    conn.execute("SET LOCAL statement_timeout='8s'")
    schema,fields=_load_table_columns(conn,SHAREHOLDER_TABLE)
    def col(*names,optional=False):
        for name in names:
            if name in fields:
                return sql.Identifier(name)
        if optional:
            return sql.SQL('NULL')
        raise ValueError('Ukjent skjema')
    table=_qualified_table(schema,SHAREHOLDER_TABLE)
    birth=col('shareholder_identifier','fodselsaar_orgnr','shareholder_birth_year_or_orgnr')
    place=col('postal_place','postnr_sted','postcode_place',optional=True)
    year=sql.SQL('aar::int') if 'aar' in fields else sql.SQL('extract(year from snapshot_date::date)::int')
    if tokens:
        where=sql.SQL(' AND ').join(sql.SQL("shareholder_name ILIKE %s ESCAPE '!'") for token in tokens)
        params=['%'+token.replace('!','!!').replace('%','!%').replace('_','!_')+'%' for token in tokens]
        statement=sql.SQL("""
          SELECT shareholder_name, {birth}::text, coalesce({place}::text,''), max({year})
          FROM {table}
          WHERE {where} AND {birth}::text ~ '^(18|19|20)[0-9]{{2}}$'
          AND {year} IS NOT NULL AND orgnr IS NOT NULL
          GROUP BY 1,2,3
          ORDER BY (lower(shareholder_name) = lower(%s)) DESC, 4 DESC, 1,2,3 LIMIT 21
        """).format(birth=birth,place=place,year=year,table=table,where=where)
        return conn.execute(statement,(*params,' '.join(tokens))).fetchall()
    statement=sql.SQL("""
        SELECT {},orgnr::text,{},{}::text,{},{},{},shareholder_name
        FROM {} WHERE shareholder_name=%s AND {}::text=%s AND coalesce({}::text,'')=%s
        LIMIT 501
    """).format(year,col('selskap','company_name',optional=True),place,
        col('shares_count','shares_owned'),col('company_shares_count','company_total_shares'),
        col('aksjeklasse','share_class',optional=True),table,birth,place)
    return conn.execute(statement,key).fetchall()


def register_owners(bp):
    @bp.post('/api/aksjonaersok')
    def aksjonaersok():
        q=request.get_json()
        if not isinstance(q,dict):
            abort(400)
        key=None
        tokens=None
        if 'q' in q:
            if not isinstance(q['q'],str) or len(q['q'])>150 or sum(c.isalpha() for c in q['q'])<3:
                abort(400)
            tokens=norm(q['q']).split()
            if len(tokens)>12:
                abort(400)
        else:
            key=tuple(q.get(k) for k in ('name','birth','place'))
            if not all(isinstance(x,str) and len(x)<=250 for x in key) or not re.fullmatch(r'(18|19|20)\d{2}',key[1]):
                abort(400)
        try:
            from aksjonaer_routes import connect_db
            with connect_db() as conn:
                rows=query(conn,tokens,key)
            if tokens:
                result=dict(hits=[dict(name=n,birth=b,place=p,year=y) for n,b,p,y in rows[:20]],more=len(rows)>20)
            else:
                with closing(sqlite3.connect(DB.resolve().as_uri()+'?mode=ro',uri=True)) as c:
                    result=analyse(c,[],rows)
        except Exception as e:
            current_app.logger.warning('Aksjonærsøk utilgjengelig (%s)',type(e).__name__)
            result=dict(error='Aksjonærsøket er utilgjengelig. Prøv igjen med fullt navn.')
        answer=jsonify(result)
        answer.headers['Cache-Control']='private, no-store'
        return answer
