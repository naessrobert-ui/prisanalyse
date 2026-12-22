"""Check local NewsWeb scheduling and GitHub workflow visibility without dispatch."""
import json, pathlib, subprocess, urllib.request, urllib.error
from dotenv import dotenv_values
home=pathlib.Path.home()
def read(path,key):
    if path.is_file():
        return (dotenv_values(path,interpolate=False).get(key) or "").strip()
def lines(*args):
    return subprocess.run(args,capture_output=True,text=True).stdout.splitlines()
for scope in (["--user"],[]):
    for line in lines("systemctl",*scope,"list-units","--all","--no-legend","--no-pager","--plain"):
        if "newsweb" in line.split(" ",1)[0].lower():
            print(" ".join(line.split()[:4]))
print("Aktive cron-linjer med newsweb:",sum("newsweb" in l.lower() and not l.lstrip().startswith("#") for l in lines("crontab","-l")))
p=home/".config/prisanalyse-jobs/newsweb-monitor-klokke.env"
token=read(p,"NEWSWEB_GITHUB_TOKEN")
if token: print("Bruker Newsweb-jobbens egen nøkkel")
else:
    token=read(home/"projects/job_env","GITHUB_DISPATCH_TOKEN")
    if token: print("Fant eksisterende GITHUB_DISPATCH_TOKEN")
if not token: raise SystemExit("Ingen lokal nøkkel funnet")
url="https://api.github.com/repos/naessrobert-ui/prisanalyse/actions/workflows/newsweb-monitor.yml"
req=urllib.request.Request(url,headers={"Authorization":"Bearer "+token,"Accept":"application/vnd.github+json"})
try:
    with urllib.request.urlopen(req,timeout=15) as res:
        print("GitHub HTTP",res.status,"Workflow:",json.load(res)["state"])
except urllib.error.HTTPError as exc: print("GitHub HTTP",exc.code)
except Exception as exc: print("Feil:",type(exc).__name__)
