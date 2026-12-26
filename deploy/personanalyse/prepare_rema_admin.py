"""Klargjør én kontrollert transaksjon for lokal PostgreSQL-administrator.

Bruker lesetilgangen på samme database. Skriver bare en privat SQL-fil med
bekreftede kandidater. Administrator kjører den deretter via psql --no-psqlrc
-v ON_ERROR_STOP=1. Ingen permanente endringer før SQL-filen kjøres.
"""
from collections import Counter
from pathlib import Path
import argparse
import os
from psycopg import sql
import psycopg
from import_rema_e24 import les, service_url, details, relation, SOURCE, YEAR, TABLE, norm

EXPECTED = Counter({"ny_yrkesmerking": 68, "ny_med_e24_tall": 50, "avvik_skatteliste": 1})


def fingerprint_query(relation_name, keys=None):
    table = sql.Identifier(*relation_name.split("."))
    if keys is None:
        subquery = sql.SQL("SELECT * FROM {}").format(table)
    else:
        pairs = sql.SQL(",").join(sql.SQL("({},{})").format(sql.Literal(n), sql.Literal(b)) for n,b in keys)
        subquery = sql.SQL("SELECT navn_sok,fodselsaar,inntekt,formue,skatt FROM {} WHERE aar={} AND (navn_sok,fodselsaar) IN ({})").format(table,sql.Literal(YEAR),pairs)
    return sql.SQL("SELECT md5(coalesce(string_agg(md5(row_to_json(t)::text),'' ORDER BY md5(row_to_json(t)::text)),'')) FROM ({}) t").format(subquery)


def sql_transaction(c, result, category, columns):
    counts = Counter(state for _, state, _ in result)
    if counts != EXPECTED:
        raise RuntimeError("Avstemmingen har endret seg; kjør ny kontroll før skriving.")
    info = c.execute("SELECT current_database(),inet_server_addr(),inet_server_port()").fetchone()
    if info[0] != "regnskap" or str(info[1])!="127.0.0.1" or info[2]!=5432:
        raise RuntimeError("Dette er ikke den bekreftede lokale databasen.")
    expected = {"id":"integer","yrke":"text","navn_sok":"text","navn":"text","fodselsaar":"integer",
                "inntekt":"bigint","formue":"bigint","skatt":"bigint","firma":"text","rolle":"text",
                "kilder":"text","koblet":"boolean","avvik":"boolean","rader":"bigint"}
    if {k:v[0] for k,v in columns.items()} != expected:
        raise RuntimeError("Uventet skjema.")
    n, nd, max_id = c.execute("SELECT count(*), count(DISTINCT id), max(id) FROM skatt.yrkesoek_2025").fetchone()
    if n!=nd or max_id is None or max_id+118>2147483647:
        raise RuntimeError("Id-er er ikke entydige eller kapasiteten er for liten.")
    vg = relation(c, ("skatt.skatt_vg","skatt.vg","public.skatt_vg"))
    ba = relation(c, ("skatt.skatt_ba","skatt.ba","public.skatt_ba"))
    keys = [p.key for p,_,_ in result]
    guards = []
    for rel, subset in ((TABLE,None),(vg,keys),(ba,keys)):
        query = fingerprint_query(rel,subset)
        digest = c.execute(query).fetchone()[0]
        guards.append(sql.SQL("IF ({}) IS DISTINCT FROM {} THEN RAISE EXCEPTION 'Datagrunnlaget er endret; avbryter.'; END IF;").format(query,sql.Literal(digest)))
    rows = []
    for p,state,_ in result:
        if state not in ("ny_med_e24_tall","ny_yrkesmerking"):
            continue
        values=[norm(p.navn),p.navn,p.fodselsaar,*p.tall,p.firma,p.rolle,state=="ny_yrkesmerking"]
        rows.append(sql.SQL("({})").format(sql.SQL(",").join(map(sql.Literal, values))))
    if len(rows)!=118:
        raise RuntimeError("Forventet 118 godkjente rader.")
    script = sql.SQL("""
BEGIN ISOLATION LEVEL REPEATABLE READ;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='60s';
LOCK TABLE skatt.yrkesoek_2025 IN SHARE ROW EXCLUSIVE MODE;
DO $guard$
BEGIN
  IF current_database() <> 'regnskap' THEN RAISE EXCEPTION 'Feil database.'; END IF;
  {}
  IF EXISTS (SELECT 1 FROM skatt.yrkesoek_2025 WHERE lower(yrke) LIKE '%rema%') THEN
    RAISE EXCEPTION 'REMA-yrker er allerede registrert.';
  END IF;
END $guard$;
WITH incoming(navn_sok,navn,fodselsaar,inntekt,formue,skatt,firma,rolle,koblet) AS (
  VALUES {}
), inserted AS (
  INSERT INTO skatt.yrkesoek_2025
    (id,yrke,navn_sok,navn,fodselsaar,inntekt,formue,skatt,firma,rolle,kilder,koblet,avvik,rader)
  SELECT ({})::integer + row_number() OVER (ORDER BY navn_sok,fodselsaar)::integer,
    {},navn_sok,navn,fodselsaar,inntekt,formue,skatt,firma,rolle,{},koblet,false,1
  FROM incoming
  RETURNING id,koblet
)
SELECT 'INNLAGT',count(*),count(*) FILTER (WHERE koblet),count(*) FILTER (WHERE NOT koblet),min(id),max(id) FROM inserted;
DO $verify$
BEGIN
  IF (SELECT count(*) FROM skatt.yrkesoek_2025 WHERE yrke={} AND kilder={} AND id BETWEEN {} AND {}) <> 118
  THEN RAISE EXCEPTION 'Uventet antall etter innlegging.'; END IF;
END $verify$;
COMMIT;
""").format(sql.SQL("\n  ").join(guards),sql.SQL(",\n  ").join(rows),
            sql.Literal(max_id),sql.Literal(category),sql.Literal(SOURCE),
            sql.Literal(category),sql.Literal(SOURCE),sql.Literal(max_id+1),sql.Literal(max_id+118))
    return script.as_string(c), (max_id+1,max_id+118)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source-file",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    args=p.parse_args()
    posts=les(args.source_file.read_bytes())
    with psycopg.connect(service_url(),connect_timeout=6) as c:
        c.read_only=True
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        c.execute("SET LOCAL statement_timeout='60s'")
        result, category, columns = details(c, posts)
        script, ids = sql_transaction(c,result,category,columns)
    # Ikke erstatt en eksisterende fil. Bruk ny midlertidig mappe ved ny kjøring.
    fd=os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd,"w",encoding="utf-8") as f:
        f.write(script)
        f.flush()
        os.fsync(f.fileno())
    print("SQL klargjort, ingen data endret. Planlagte ID-er:",*ids)


if __name__=="__main__":
    main()
