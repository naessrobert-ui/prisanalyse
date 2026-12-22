"""Run from the isolated Pi checkout with .venv/bin/python deploy/pi/test-db.py."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.request import build_opener, ProxyHandler
from urllib.error import HTTPError

from dotenv import dotenv_values
import psycopg
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode, quote

root = Path("/home/robert/projects/prisanalyse-pi-test")
unit = "prisanalyse-pi-test.service"
ctl = ["systemctl", "--user"]
here = Path(__file__).resolve()
url = dotenv_values("/home/robert/projects/regnskap/.env")["DATABASE_URL"]
parts = urlsplit(url)
if parts.scheme not in ("postgresql", "postgres"):
    sys.exit("Forventet PostgreSQL-URL.")
params = dict(parse_qsl(parts.query))
params.update(options=(params.get("options","") + " -c default_transaction_read_only=on -c statement_timeout=30000").strip(), connect_timeout="10")
dsn = urlunsplit(parts._replace(query=urlencode(params, quote_via=quote)))

def check_bolig(base):
    import http.cookiejar
    from urllib.request import HTTPCookieProcessor, Request, HTTPRedirectHandler
    class StayLocal(HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None
    opener = build_opener(ProxyHandler({}), HTTPCookieProcessor(http.cookiejar.CookieJar()), StayLocal())
    code = dotenv_values(Path.home() / ".local/state/prisanalyse-pi-test/test.env")["SITE_ACCESS_CODE"]
    try:
        opener.open(base + "/login", data=urlencode({"code":code}).encode(), timeout=10).close()
    except HTTPError as exc:
        if exc.code not in (302,303):
            raise
    else:
        raise SystemExit("Testinnlogging mislyktes.")
    req = Request(base + "/bolig/data", data=b'{"filters":{}}', headers={"Content-Type":"application/json"})
    with opener.open(req, timeout=120) as resp:
        rows = json.load(resp)
    if not isinstance(rows, list) or not rows:
        raise SystemExit("Bolig-API ga ingen rader.")
    print("OK – antall rader fra /bolig/data:", len(rows))

def test():
    if here != root / "deploy/pi/test-db.py" or Path.cwd() != root:
        raise SystemExit("Kjør fra testmappen.")
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SHOW transaction_read_only").fetchone()[0] == "on"
        row = conn.execute("""
            SELECT r.orgnr, r.regnskapsaar, r.sum_driftsinntekter, r.fetched_at
            FROM regnskap_siste r JOIN entity e ON e.orgnr = r.orgnr
            WHERE r.fetched_at IS NOT NULL AND r.regnskapsaar IS NOT NULL
            ORDER BY r.fetched_at DESC LIMIT 1
        """).fetchone()
    if not row or not str(row[0]).isdigit():
        raise SystemExit("Mangler testdata.")
    print("AWS – hentet", row[3], flush=True)
    folder = Path.home() / ".config/systemd/user" / (unit + ".d")
    folder.mkdir(mode=0o700, exist_ok=True)
    file = folder / "90-pi-db-test.conf"
    previous = file.read_bytes() if file.exists() else None
    file.write_text(f"[Service]\nExecStart=\nExecStart={root}/.venv/bin/python {here} serve\n")
    try:
        subprocess.run(ctl + ["daemon-reload"], check=True)
        subprocess.run(ctl + ["restart", unit], check=True)
        client = build_opener(ProxyHandler({}))
        base = "http://127.0.0.1:8800"
        for _ in range(90):
            try:
                with client.open(base + "/login", timeout=3) as response:
                    if response.status == 200:
                        break
            except OSError:
                pass
            time.sleep(1)
        else:
            raise SystemExit("Testserveren startet ikke.")
        with client.open(base + "/regnskap-api/api/company/" + str(row[0]), timeout=40) as response:
            data = json.load(response)
        expected = float(row[2]) if row[2] is not None else None
        if (data.get("orgnr"), data.get("accounting_year"), data.get("revenue")) != (str(row[0]), row[1], expected):
            raise SystemExit("Avvik mellom API og AWS.")
        print("OK – organisasjonsnummer, regnskapsår og omsetning samsvarer.")
    except BaseException:
        if previous is None:
            file.unlink(missing_ok=True)
        else:
            file.write_bytes(previous)
        subprocess.run(ctl + ["daemon-reload"])
        subprocess.run(ctl + ["restart", unit])
        raise

if __name__ == "__main__":
    try:
        if sys.argv[1:] == ["serve"]:
            settings = dotenv_values("/home/robert/projects/kupp_env", interpolate=False)
            for key in ("AWS_REGION","S3_BUCKET_NAME"):
                if settings.get(key):
                    os.environ[key] = settings[key]
            os.environ["AWS_SHARED_CREDENTIALS_FILE"] = "/home/robert/.aws/credentials"
            os.environ["DATABASE_URL"] = os.environ["REGNSKAP_DATABASE_URL"]
            os.execv(sys.executable, [sys.executable, "-m", "uvicorn", "asgi:app", "--host", "127.0.0.1", "--port", "8800", "--no-proxy-headers"])
        if sys.argv[1:] == ["bolig"]:
            check_bolig("http://127.0.0.1:8800")
        else:
            test()
    except HTTPError as exc:
        sys.exit(f"API-feil HTTP {exc.code}")
    except Exception as exc:
        sys.exit("Testfeil: " + type(exc).__name__)
