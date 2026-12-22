"""NewsWeb on Pi: local headline feed only. No workflow dispatch, AI or PDF."""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import pwd
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
UNIT = "prisanalyse-newsweb-monitor-klokke.timer"
CALENDAR = """[Timer]
OnCalendar=
OnCalendar=*-*-* 00,05,06,18..23:00:00 Europe/Oslo
OnCalendar=*-*-* 07..08:00/10:00 Europe/Oslo
OnCalendar=*-*-* 09..17:00/20:00 Europe/Oslo
AccuracySec=1s
Persistent=false
"""


def state_dir():
    # Web service has a separate HOME. Both jobs run as the same user.
    home = Path(pwd.getpwuid(os.getuid()).pw_dir)
    web_home = home / ".local/state/prisanalyse-pi-test/home"
    return (web_home if web_home.is_dir() else Path.home()) / ".local/state/newsweb"


def atomic(path, content):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        try:
            out.write(content)
            out.close()
            os.replace(out.name, path)
        finally:
            Path(out.name).unlink(missing_ok=True)


def sync_calendar():
    # The existing user timer invokes this script. Only manage its own drop-in.
    unit = Path.home() / ".config/systemd/user" / UNIT
    if not unit.is_file() or not os.getenv("INVOCATION_ID"):
        return
    path = unit.with_name(UNIT + ".d") / "50-newsweb-oslo.conf"
    if path.exists() and path.read_text() == CALENDAR:
        return
    path.parent.mkdir(exist_ok=True)
    previous = path.read_bytes() if path.exists() else None
    atomic(path, CALENDAR.encode())
    ctl = ["systemctl", "--user"]
    try:
        subprocess.run(ctl + ["daemon-reload"], check=True, timeout=30)
        subprocess.run(ctl + ["--no-block", "try-restart", UNIT], check=True, timeout=30)
    except Exception:
        if previous is None:
            path.unlink(missing_ok=True)
        else:
            atomic(path, previous)
        subprocess.run(ctl + ["daemon-reload"], timeout=30)
        raise


def refresh(manual=False):
    from newsweb_monitor.newsweb_source import index
    from newsweb_monitor.monitor import rules
    folder = state_dir()
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = folder / "latest.json"
    with (folder / "refresh.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return "running"
        if manual and path.exists() and time.time() - path.stat().st_mtime < 600:
            return "cooldown"
        old = json.loads(path.read_bytes())["items"] if path.exists() else []
        items = {item["id"]: item for item in old}
        messages = index(hours=24)
        if not messages and not items:
            messages = index(hours=96)
        for item in messages:
            items[item["id"]] = {**item, **rules(item), "skipped": False,
                                 "summary": item["category"], "reason": "Prioritet etter nøkkelord"}
        latest = sorted(items.values(), key=lambda x: x["published_at"], reverse=True)[:240]
        report = dict(mode="live", local_headlines=True, source="Oslo Børs NewsWeb",
                      generated_at=datetime.now(timezone.utc).isoformat(), items=latest)
        atomic(path, json.dumps(report, ensure_ascii=False).encode())
        print(f"NewsWeb: {len(messages)} hentet, {len(latest)} lagret, AI av")
        return "updated"


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    if ROOT.name == "render-jobs" and (ROOT.parent / "prisanalyse-pi-test/newsweb_monitor/monitor.py").is_file():
        sys.path.insert(0, str(ROOT.parent / "prisanalyse-pi-test"))
    try:
        sync_calendar()
    finally:
        print(refresh())
