"""Read-only checks. No user data, DSNs or secrets in output."""
from pathlib import Path
import subprocess
from dotenv import dotenv_values
import psycopg
from psycopg.conninfo import conninfo_to_dict
home=Path.home()
def database():
    url=dotenv_values(home/"projects/regnskap/.env")["DATABASE_URL"]
    if not conninfo_to_dict(url).get("host","").endswith(".rds.amazonaws.com"):
        raise RuntimeError("Ukjent vert")
    with psycopg.connect(url,connect_timeout=8) as conn:
        conn.execute("SET TRANSACTION READ ONLY")
        conn.execute("SET LOCAL statement_timeout='8s'")
        for name in ("regnskap_siste","shareholder_orgnr_import","skatt_personer","skatt_ba","skatt_vg"):
            rows=conn.execute("""SELECT has_schema_privilege(n.oid,'USAGE') AND has_table_privilege(c.oid,'SELECT')
              FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
              WHERE c.relname=%s AND c.relkind IN ('r','p','m','v')""",(name,)).fetchall()
            print(name, "lesetilgang" if any(r[0] for r in rows) else "mangler tilgang" if rows else "ikke funnet")
try: database()
except Exception as exc: print("Databasekontroll:",type(exc).__name__)
print("Lokal skattefil:",Path("data/skatt_privat/skatt_personer.sqlite").is_file())
for job in ("vaer-treffsikkerhet","weather-station-metrics-refresh","media-arkiv-robert-naess"):
    print(job,subprocess.check_output(["systemctl","--user","show","prisanalyse-"+job+".service","-p","ExecMainExitTimestamp,Result"],text=True).strip())
