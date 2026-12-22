"""Summarize only Python frames and destination names from last failed system job."""
import re,subprocess
def read(*cmd):
    return subprocess.run(cmd,capture_output=True,text=True,errors="replace").stdout
unit="newsweb-monitor.service"
cmd=read("systemctl","show",unit,"-p","ExecStart")
print("Modul:", re.findall(r"\bnewsweb_monitor(?:\.\w+)*",cmd)[:2])
print("Modus:",re.findall(r"--(?:dry-run|publish|scheduled|history-backfill|mode|source)\b",cmd))
lines=read("journalctl","-u",unit,"--no-pager","-o","cat","-n","600").splitlines()
hits=[i for i,l in enumerate(lines) if re.search(r"forbidden|\b403\b|HTTPError:",l,re.I)]
if not hits:
    print("Ingen HTTP-feil funnet i siste 600 linjer")
    raise SystemExit
i=hits[-1]
start=max([j for j in range(max(0,i-60),i) if "Traceback (" in lines[j]] or [max(0,i-20)])
trace="\n".join(lines[start:i+1])
for f,n,fn in re.findall(r'File "(?:[^"]*/)?([\w.-]+\.py)", line (\d+), in ([\w<>]+)',trace)[-12:]:
    print(f,n,fn)
for label,chunk in [("Feillinje",lines[i]),("Feilspor",trace),("Før feil","\n".join(lines[max(0,start-12):start]))]:
    hosts=set(re.findall(r"https?://([a-zA-Z0-9.-]+\.[a-zA-Z]{2,})(?=[:/?\s]|$)",chunk))
    codes=set(re.findall(r"\b[45]\d\d\b",chunk))
    print(label,sorted(hosts),sorted(codes))
print("Feilord:",sorted(set(re.findall(r'forbidden|HTTPError|PermissionError|AccessDenied|rate limit|insufficient_quota|Resource not accessible by integration',trace,re.I))))
