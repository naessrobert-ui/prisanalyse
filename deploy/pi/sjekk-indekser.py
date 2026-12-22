from pathlib import Path
from dotenv import dotenv_values
import psycopg
from psycopg.conninfo import conninfo_to_dict
def check():
    url=dotenv_values(Path.home()/"projects/regnskap/.env")["DATABASE_URL"]
    cfg=conninfo_to_dict(url)
    if not cfg.get("host","").endswith(".rds.amazonaws.com"):
        raise SystemExit("Uventet databasevert. Avbrutt.")
    names=["idx_entity_kommune_prefix","idx_entity_naeringskode_prefix","idx_regnskap_siste_orgnr"]
    with psycopg.connect(url,connect_timeout=10) as conn:
        conn.execute("SET TRANSACTION READ ONLY")
        conn.execute("SET LOCAL statement_timeout='10s'")
        for name,table in zip(names,["entity","entity","regnskap_siste"]):
            row=conn.execute("""SELECT i.indisvalid AND i.indisready AND i.indislive,
               pg_get_indexdef(i.indexrelid) FROM pg_catalog.pg_index i
               WHERE i.indexrelid=to_regclass(%s) AND i.indrelid=to_regclass(%s)""",(name,table)).fetchone()
            print(name,("OK" if row[0] else "UGYLDIG") if row else "MANGLER")
            if row: print(row[1])
try: check()
except Exception as exc: print("Kontrollfeil",type(exc).__name__)
