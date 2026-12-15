"""Read Earth Engine JSON via SSH stdin. Save a job-specific copy only after asset access."""
import os, sys, json, re, tempfile, logging
from pathlib import Path
logging.disable(logging.CRITICAL)
os.umask(0o077)
root=Path.home()/"projects/render-jobs"
sys.path.insert(0,str(root))
def main():
    raw=sys.stdin.buffer.read(65537)
    if len(raw)>65536: sys.exit("Filen er for stor")
    data=json.loads(raw.decode("utf-8-sig"))
    if not data.get("refresh_token"): sys.exit("Mangler refresh_token")
    project=sys.argv[1] if len(sys.argv)==2 else data.get("project")
    if not project or not re.fullmatch("[a-zA-Z0-9-]+",project): sys.exit("Mangler EE_PROJECT. Ingen fil lagret.")
    from scripts import weathernext as w
    os.environ.pop("EE_SERVICE_ACCOUNT_KEY",None)
    os.environ["EE_PROJECT"]=project
    os.environ["EE_USER_CREDENTIALS"]=json.dumps(data)
    ee=w._init_ee()
    if not ee.ImageCollection(w.ASSET).limit(1).size().getInfo(): sys.exit("Ingen WeatherNext-data")
    dest=Path.home()/".config/prisanalyse-jobs/weathernext.json"
    dest.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    with tempfile.NamedTemporaryFile(mode="w",dir=dest.parent,delete=False) as tmp:
        json.dump({"project":project,"credentials":data},tmp)
    try:
        os.link(tmp.name,dest)
    except FileExistsError:
        sys.exit("Tilgang OK. Eksisterende fil beholdt.")
    finally:
        Path(tmp.name).unlink()
    print("WeatherNext 3 OK. Lagret lokalt med rettigheter 600.")
try: main()
except Exception as e:
    print("Kontroll feilet:",type(e).__name__)
    sys.exit(1)
