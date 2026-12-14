"""Read-only diagnostics. Never print raw commands, environment or logs."""
import subprocess as sp, re
def run(*args):
    return sp.run(args,capture_output=True,text=True,errors="replace").stdout
for scope in ([],["--user"]):
    def show(unit,keys):
        return run("systemctl",*scope,"show","newsweb-monitor."+unit,"-p",keys,"--no-pager").strip()
    if show("timer","LoadState")!="LoadState=loaded": continue
    print("Brukertimer" if scope else "Systemtimer")
    print(show("timer","Unit,LastTriggerUSec,NextElapseUSecRealtime,TimersCalendar,UnitFileState"))
    print(show("service","Result,ExecMainCode,ExecMainStatus,ExecMainExitTimestamp,FragmentPath,WorkingDirectory"))
    cmd=show("service","ExecStart")
    print("Programmer:",re.findall(r'[\w.-]+\.(?:py|sh|yml)\b',cmd)[:6])
    print("Kjente kjennetegn:",[x for x in ("workflow","dispatch","newsweb-runner","newsweb_monitor","github.com","docker") if x in cmd.lower()])
    log=run("journalctl",*scope,"-u","newsweb-monitor.service","--no-pager","-o","cat","-n","150")
    print("Logglinjer:",len(log.splitlines()))
    matches=re.findall(r"ModuleNotFoundError: No module named '[\w.]+'|[A-Za-z]+(?:Error|Exception)\b|(?:HTTP(?:/\d(?:\.\d)?)?|status(?: code)?)[ :=]+[45]\d\d\b|Permission denied|No such file or directory|timed out|unauthorized|forbidden|rate limit|out of memory|failed at step \w+|not found|missing token|token mangler|exit-code",log,re.I)
    print("Feiltyper:",list(dict.fromkeys(matches))[-12:])
