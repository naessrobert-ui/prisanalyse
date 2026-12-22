"""Validate dedicated archive keys without modifying S3."""
import getpass,os,sys,logging,tempfile,re
from pathlib import Path
logging.disable(logging.CRITICAL)
def main():
    if not sys.stdin.isatty() or not os.isatty(2): sys.exit("Bruk ssh -t")
    os.umask(0o077)
    folder=Path.home()/".config/prisanalyse-jobs"
    target=folder/"medie-api.env"
    if target.exists(): sys.exit("medie-api.env finnes allerede. Ingen endring.")
    import requests,anthropic,bs4
    sys.path.insert(0,str(Path.cwd()))
    import media_arkiv as m
    def ask(name):
        value=getpass.getpass(name+" (skjult): ").strip()
        if not re.fullmatch(r"[a-zA-Z0-9_-]{20,500}",value): sys.exit("Kontroller formatet på "+name)
        return value
    a=ask("ANTHROPIC_API_KEY")
    with anthropic.Anthropic(api_key=a,timeout=20,max_retries=0) as client:
        client.models.retrieve(m._ENRICH_MODEL)
    print("Anthropic: modellen er tilgjengelig")
    y=ask("YOUTUBE_API_KEY")
    r=requests.get("https://www.googleapis.com/youtube/v3/search",params={"part":"snippet","q":'"Robert Næss" Nordea',"type":"video","maxResults":1,"key":y},timeout=25,allow_redirects=False)
    if r.status_code!=200 or "items" not in r.json(): sys.exit("YouTube HTTP "+str(r.status_code)+". Ingen lagring.")
    print("YouTube: søket svarte OK")
    with tempfile.NamedTemporaryFile(mode="w",dir=folder,delete=False) as f:
        f.write("ANTHROPIC_API_KEY="+a+"\nYOUTUBE_API_KEY="+y+"\n")
    try: os.link(f.name,target)
    finally: Path(f.name).unlink(missing_ok=True)
    print("Nøkler lagret lokalt med rettigheter 600. Ingen timer endret.")
try: main()
except Exception as e: sys.exit("Feil: "+type(e).__name__+" HTTP "+str(getattr(e,"status_code","")))
