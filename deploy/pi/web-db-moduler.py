"""Check the Pi application's own database helpers without changing the running service."""
import logging,os,sys,subprocess
from pathlib import Path
from dotenv import dotenv_values
from psycopg.conninfo import conninfo_to_dict,make_conninfo
from psycopg import sql
logging.disable(logging.CRITICAL)
def main():
    cfg=conninfo_to_dict(dotenv_values(Path.home()/"projects/regnskap/.env")["DATABASE_URL"])
    if not cfg.get("host","").endswith(".rds.amazonaws.com"): sys.exit("Uventet databasevert")
    group=subprocess.check_output(["systemctl","--user","show","prisanalyse-pi-test.service","-p","ControlGroup","--value"],text=True).strip()
    names=set()
    if group.startswith("/") and group!="/":
        for pid in (Path("/sys/fs/cgroup"+group)/"cgroup.procs").read_text().split():
            try: items=Path("/proc",pid,"environ").read_bytes().split(b"\0")
            except OSError: continue
            for item in items:
                key,_,val=item.partition(b"=")
                if val and key in (b"SKATT_DATABASE_URL",b"REGNSKAP_DATABASE_URL",b"DATABASE_URL_REGNSKAP",b"SHAREHOLDER_DATABASE_URL",b"DATABASE_URL"):
                    names.add(key.decode())
                    if key==b"DATABASE_URL":
                        now=conninfo_to_dict(val.decode())
                        print("Samme vert, database og bruker ved oppstart:", all(now.get(k)==cfg.get(k) for k in ("host","dbname","user","port")))
    print("Databasenavn i miljøet:",sorted(names))
    cfg.update(options="-c default_transaction_read_only=on -c statement_timeout=10000",connect_timeout="8")
    dsn=make_conninfo(**cfg)
    for key in ("DATABASE_URL","REGNSKAP_DATABASE_URL","SHAREHOLDER_DATABASE_URL","SKATT_DATABASE_URL"):
        os.environ[key]=dsn
    os.environ["DB_IAM_AUTH"]="0"
    import skatt_routes as t, aksjonaer_routes as a
    if t._backend()[0]!="pg": sys.exit("Skatt: PostgreSQL ikke klar")
    with a.connect_db() as c:
        if c.execute("SHOW transaction_read_only").fetchone()[0]!="on": sys.exit("Mangler lesemodus")
        for name in ("skatt_ba","skatt_vg","skatt_personer"):
            c.execute(sql.SQL("SELECT * FROM {}.{} LIMIT 0").format(sql.Identifier(t._db_state["pg_skjema"]),sql.Identifier(name)))
        print("Skatt: tre tabeller OK")
        schema,cols=a._load_table_columns(c,a.SHAREHOLDER_TABLE)
        if not schema or "shareholder_name" not in cols: sys.exit("Sjekk aksjonærkolonner")
        print("Aksjonærer: kolonner OK")
    c=a._connect_regnskap_db()
    if c is None: sys.exit("Regnskapskobling mangler")
    with c: c.execute("SELECT regnskapsaar, sum_driftsinntekter FROM regnskap_siste LIMIT 0")
    print("Regnskapskobling OK. Ingen endringer.")
try: main()
except Exception as e: sys.exit("Kontrollfeil: "+type(e).__name__+" "+str(getattr(e,"sqlstate","") or ""))
