"""Oppdater installert personanalyse på Pi. Kjør fra prosjektroten."""
from pathlib import Path
import os, tempfile, subprocess, time

extension = '''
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

'''

def patch(py,html):
    def edit(s,a,b):
        if s.count(a)!=1:
            raise ValueError('Uventet versjon ved '+a[:45])
        return s.replace(a,b)
    if 'def supplement(' in py:
        raise SystemExit('Reserveoppslaget er allerede installert.')
    py=edit(py,'def analyse(c,tax,rows):',extension+'def analyse(c,tax,rows):')
    py=edit(py,'    return dict(years=years,','    supplement(years)\n    return dict(years=years,')
    html=edit(html,'Regnskap hentet ','Lokal regnskapskopi fra ')
    html=edit(html,'["Selskap","Driftsinntekter"','["Selskap","Regnskapsår","Driftsinntekter"')
    html=edit(html,'let r=c.account;', '''let r=c.latest||c.account;
        const period=c.latest?(r.y??"Ukjent")+" (siste)":c.supplemented?a.year+" (supplert)":r.y??"–";''')
    html=edit(html,'[label(c),money(r.sales)','[label(c),esc(String(period)),money(r.sales)')
    html=edit(html,'Kun entydige kalenderårsregnskap i NOK.',
              'Supplerte tall kommer fra aksjonæroversikten. Siste regnskap med annet eller ukjent år vises kun her og inngår ikke i beregningene for eieråret.')
    compile(py,'personanalyse.py','exec')
    return py,html

def put(path,data):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
        f.write(data)
    os.chmod(f.name,path.stat().st_mode & 0o777)
    os.replace(f.name,path)

def install():
    import sys
    from jinja2 import Environment
    paths=[Path('personanalyse.py'),Path('templates/skatt.html')]
    old=[p.read_bytes() for p in paths]
    new=patch(*(v.decode() for v in old))
    Environment().parse(new[1])
    ctl=['systemctl','--user']
    service='prisanalyse-pi-test.service'
    def run(*args):
        subprocess.run(args,check=True)
    run(*ctl,'is-active','--quiet',service)
    backup=Path(tempfile.mkdtemp(dir=Path.home()/'.local/state',prefix='regnskapsreserve-'))
    print('Sikkerhetskopi',backup)
    for p,v in zip(paths,old):
        (backup/p.name).write_bytes(v)
    try:
        for p,v in zip(paths,new):
            put(p,v.encode())
        run(sys.executable,'-c','import skatt_routes,personanalyse,aksjonaer_routes; assert hasattr(personanalyse,"supplement")')
        run(*ctl,'restart',service)
        for _ in range(25):
            time.sleep(1)
            r=subprocess.run(['curl','-s','-o','/dev/null','-w','%{http_code}','--max-time','3','http://127.0.0.1:8800/skatt/'],capture_output=True)
            if r.stdout in (b'302',b'303',b'401',b'403'):
                break
        else:
            raise RuntimeError('Kunne ikke bekrefte tilgangskontrollen')
        run(*ctl,'is-active','--quiet',service)
    except BaseException:
        for p,v in zip(paths,old):
            put(p,v)
        run(*ctl,'restart',service)
        raise
    print('Reserveoppslag installert. Last skattelistene på nytt.')

if __name__=='__main__':
    install()
