import os,sys,re,tempfile,subprocess as sp
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path
from dotenv import dotenv_values
home=Path.home()
name="prisanalyse-newsweb-monitor-klokke"
timer=name+".timer"
env=home/".config/prisanalyse-jobs/newsweb-monitor-klokke.env"
def ctl(*args):
    return sp.check_output(["systemctl","--user",*args],text=True).strip()
def guard():
    if 6<=datetime.now(ZoneInfo("Europe/Oslo")).hour<20:
        sys.exit("Kjør testen mellom kl. 20 og 06 norsk tid.")
guard()
if "EnvironmentFile="+str(env) not in ctl("cat",name+".service") or "05..18:00:00 UTC" not in ctl("cat",timer):
    sys.exit("Uventet oppsett")
if ctl("show",timer,"-p","ActiveState","--value")!="inactive": sys.exit("Timer ikke inaktiv")
cfg=dotenv_values(env,interpolate=False)
if set(cfg)-{"NEWSWEB_GITHUB_TOKEN"}: sys.exit("Uventet miljøfil")
token=cfg.get("NEWSWEB_GITHUB_TOKEN") or dotenv_values(home/"projects/job_env",interpolate=False).get("GITHUB_DISPATCH_TOKEN")
if not token or not re.fullmatch("[A-Za-z0-9_]+",token): sys.exit("Kontroller nøkkel lokalt")
with tempfile.NamedTemporaryFile(dir=env.parent,mode="w",delete=False) as f:
    print("NEWSWEB_GITHUB_TOKEN="+token,file=f)
try:
    result=sp.run(["systemd-run","--user","--wait","--pipe","--collect","--working-directory="+os.getcwd(),"-p","EnvironmentFile="+f.name,"-p","Environment=NEWSWEB_TVING_KJORING=1",sys.executable,"scripts/trigg_newsweb_monitor.py"],capture_output=True,text=True)
    if result.returncode or "Workflow startet." not in result.stdout:
        print(re.findall(r"(?:HTTP |status )[0-9]{3}",result.stderr))
        sys.exit("GitHub-start ikke bekreftet. Ingen timer endret.")
    print("GitHub godtok planlagt start utenfor tidsvinduet.")
    guard()
    if not cfg.get("NEWSWEB_GITHUB_TOKEN"): os.replace(f.name,env)
    sp.run(["sudo","systemctl","disable","--now","newsweb-monitor.timer"],check=True)
    ctl("enable","--now",timer)
    print(ctl("list-timers","--all","--full","--no-pager",timer))
finally:
    Path(f.name).unlink(missing_ok=True)
