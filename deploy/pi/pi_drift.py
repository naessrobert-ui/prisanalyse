#!/usr/bin/env python3
"""Avgrenset drift fra én privat GitHub-sak. Bare Python-standardbiblioteket."""
import argparse
import base64
import fcntl
import getpass
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit

HOME = Path.home()
STATE = HOME / ".local/share/pi-drift"
UNITS = HOME / ".config/systemd/user"
SOURCE = "naessrobert-ui/prisanalyse"
# Verifisert utgangspunkt med filmstøtte. Unngå å hente en bevegelig testgren.
FILM_SHA = "ef2192d5a0c6133e539bc10a6684e989191628270c48284a78af15432c7eb68f"
FILM_REF = "bf0904ce0cf651620fabbe68a45b416e93102485"
TV = "tv-serier.service"
WEB = "prisanalyse-pi-test.service"
TIMER = "tv-serier.timer"
SERVICES = {"tv": TV, "web": WEB, "timer": TIMER}
SCRIPT = "scripts/tv_serier.py"
DATA = "data/tv_privat"
PAGE = DATA + "/serier.html"
TTL = 600


class Stop(Exception):
    """Kun faste, ufølsomme feilmeldinger kan returneres til GitHub."""


def require(ok, message):
    if not ok:
        raise Stop(message)


def stamp(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def save(path, data, mode=0o600):
    fd, name = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as f:
            os.fchmod(fd, mode)
            f.write(data)
            f.flush()
            os.fsync(fd)
        os.replace(name, path)
        d = os.open(path.parent, os.O_DIRECTORY)
        try:
            os.fsync(d)
        finally:
            os.close(d)
    finally:
        Path(name).unlink(missing_ok=True)


def write(name, value):
    save(STATE / name, json.dumps(value, ensure_ascii=False).encode())


def read(name):
    return json.loads((STATE / name).read_bytes())


def api(path, token=None, body=None):
    # Én fast vert, ingen omdirigeringer, ingen nøkkel i adressen eller prosesslisten.
    conn = http.client.HTTPSConnection("api.github.com", timeout=16)
    headers = {"User-Agent": "pi-drift/1", "Accept": "application/vnd.github+json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    payload = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        payload = json.dumps(body).encode()
    try:
        conn.request("POST" if body is not None else "GET", path, payload, headers)
        r = conn.getresponse()
        require(r.status in (200, 201), f"GitHub HTTP {r.status}. Sjekk tilgang, utløpsdato og valgt repo.")
        buf = r.read(2_000_001)
        require(len(buf) <= 2_000_000, "For stort GitHub-svar")
        return json.loads(buf)
    finally:
        conn.close()


def ctl(*args):
    r = subprocess.run(["/usr/bin/systemctl", "--user", *args], capture_output=True,
                       text=True, timeout=35, check=False)
    require(r.returncode == 0, "systemctl feilet. Sjekk brukertjenesten lokalt.")
    return r.stdout.strip()


def prop(unit, name):
    return ctl("show", unit, "--property=" + name, "--value")


def active(unit):
    value = prop(unit, "ActiveState")
    return value if value in ("active", "inactive", "failed", "activating", "deactivating",
                              "reloading", "refreshing", "maintenance") else "ukjent"


def tv_root():
    wd = prop(TV, "WorkingDirectory")
    root = Path(wd).resolve()
    require(wd.startswith("/") and root.is_relative_to(HOME.resolve()), "Ukjent TV-mappe")
    for name in (SCRIPT, PAGE):
        path = root / name
        require(path.resolve() == path and path.is_file(), "Mangler TV-fil eller fant symbolsk lenke")
    return root


def health():
    # En gjest skal møte innlogging. Ikke følg lenken eller send en tilgangskode.
    conn = http.client.HTTPConnection("127.0.0.1", 8800, timeout=4)
    try:
        conn.request("GET", "/tv", headers={"Host": "prisanalyse.no", "X-Forwarded-Proto": "https"})
        r = conn.getresponse()
        url = urlsplit(r.getheader("Location", ""))
        login = (r.status in (301, 302, 303, 307, 308) and
                 url.hostname in (None, "prisanalyse.no") and url.path.rstrip("/") == "/login")
        return {"http": r.status, "innlogging": login}
    except (OSError, http.client.HTTPException):
        return {"http": 0, "innlogging": False}
    finally:
        conn.close()


def status():
    result = {"webtest": health()}
    for name, unit in SERVICES.items():
        try:
            result[name] = active(unit) if prop(unit, "LoadState") == "loaded" else "ikke funnet"
        except Stop:
            result[name] = "ukjent"
    try:
        root = tv_root()
        page = root / PAGE
        result.update(kode=digest((root / SCRIPT).read_bytes()), side_utc=stamp(page.stat().st_mtime),
                      filmvalg=b'data-medium="movie"' in page.read_bytes())
    except (Stop, OSError):
        result["tv_filer"] = "ikke tilgjengelig"
    result["kan_angre"] = (STATE / "backup.json").exists()
    return result


def log_summary(unit):
    # Send aldri fritekst fra logger, URL-er, stier, navn eller miljøvariabler.
    r = subprocess.run(["/usr/bin/journalctl", "--user", "-u", unit, "--since=-24h", "-n", "150",
                        "--no-pager", "-o", "cat"], capture_output=True, timeout=10, check=True)
    lines = r.stdout.decode(errors="replace").splitlines()
    patterns = {"feil": r"error|feil|failed|exception|traceback", "tidsavbrudd": r"timeout|timed out",
                "tilgang": r"forbidden|permission denied|\b40[13]\b", "kapasitet": r"no space|out of memory",
                "begrensning": r"\b429\b", "bygget_side": r"^Laget .+ med \d+ (titler|serier)$"}
    return {"linjer": len(lines), **{k: sum(bool(re.search(p, line, re.I)) for line in lines)
                                    for k, p in patterns.items()}}


def check_page(page):
    require(b'data-medium="movie"' in page and b'data-medium="tv"' in page
            and b'"medium":"movie"' in page and b'"medium":"tv"' in page
            and b"</html>" in page[-200:] and b"/*DATA*/null" not in page,
            "Mangler film- eller seriedata i prøvebygg")


def stage(root, wanted):
    # Ingen vilkårlige URL-er, stier, grener eller kommandoer fra saken.
    ref = FILM_REF if wanted == FILM_SHA else "main"
    obj = api(f"/repos/{SOURCE}/contents/{SCRIPT}?ref={ref}")
    require(obj["type"] == "file" and obj["encoding"] == "base64", "Feil kildeformat")
    code = base64.b64decode(obj["content"])
    require(digest(code) == wanted, "Kilden samsvarer ikke med bestilt SHA-256")
    compile(code, SCRIPT, "exec")
    with tempfile.TemporaryDirectory(dir=STATE) as tmp:
        dest = Path(tmp)
        for name in ("serier.db", "filmer.db"):
            src = root / DATA / name
            require(src.resolve() == src and src.is_file(), "Mangler lokal TV-database")
            a = sqlite3.connect(src.as_uri() + "?mode=ro", uri=True, timeout=5)
            try:
                b = sqlite3.connect(dest / name)
                try:
                    a.backup(b)
                finally:
                    b.close()
            finally:
                a.close()
        save(dest / "candidate.py", code)
        subprocess.run(["/usr/bin/python3", "-I", str(dest / "candidate.py"), "side"],
                       cwd=dest, env={"PATH": "/usr/bin:/bin", "TV_DATA_DIR": tmp, "HOME": tmp},
                       timeout=70, check=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL)
        page = (dest / "serier.html").read_bytes()
        check_page(page)
        return code, page


def idle():
    require(active(TV) in ("inactive", "failed"), "TV-jobben er opptatt")
    require(health()["innlogging"], "Kan ikke bekrefte innlogging på den lokale TV-siden")


def restore(root, backup, interrupted=False):
    script, page = root / SCRIPT, root / PAGE
    old = (STATE / "old.py").read_bytes()
    html = (STATE / "old.html").read_bytes()
    require(digest(old) == backup["before"] and digest(html) == backup["page"], "Ugyldig sikkerhetskopi")
    current = digest(script.read_bytes())
    require(current == backup["after"] or (interrupted and current == backup["before"]),
            "Lokale kodeendringer, avbryter tilbakeføring")
    if not interrupted:
        write("pending.json", backup)
    save(script, old, backup["mode"])
    save(page, html)
    (STATE / "pending.json").unlink(missing_ok=True)
    (STATE / "backup.json").unlink(missing_ok=True)


def deploy(root, before, wanted):
    idle()
    script, page = root / SCRIPT, root / PAGE
    old = script.read_bytes()
    html = page.read_bytes()
    require(digest(old) == before and before != wanted, "Feil eller uendret lokal versjon")
    code, built = stage(root, wanted)
    idle()
    require(script.read_bytes() == old and page.read_bytes() == html, "TV-filer endret under test")
    backup = {"before": before, "after": wanted, "page": digest(html), "mode": script.stat().st_mode & 0o777}
    (STATE / "backup.json").unlink(missing_ok=True)
    save(STATE / "old.py", old)
    save(STATE / "old.html", html)
    write("pending.json", backup)
    try:
        save(script, code, backup["mode"])
        save(page, built)
        require(script.read_bytes() == code and page.read_bytes() == built
                and health()["innlogging"], "Kontroll etter publisering feilet")
        os.replace(STATE / "pending.json", STATE / "backup.json")
    except Exception:
        restore(root, backup, interrupted=True)
        raise Stop("Publisering feilet. Forrige kode og HTML er gjenopprettet.")
    return {"installert": wanted, "forrige": before}


def dispatch(command, allow_deploy):
    if command == "pi status":
        return {**status(), "publisering_tv": allow_deploy}
    if command == "pi sjekk":
        return health()
    if command in ("pi logg tv", "pi logg web"):
        return log_summary(SERVICES[command.split()[-1]])
    if command in ("pi start tv", "pi stopp tv"):
        action = "start" if command == "pi start tv" else "stop"
        ctl("--no-block", action, TV)
        return {"bestilt": action, "tv": active(TV)}
    if command == "pi omstart web":
        require(prop(WEB, "LoadState") == "loaded", "Ukjent webtjeneste")
        ctl("restart", WEB)
        for _ in range(15):
            if health()["innlogging"]:
                return {"web": active(WEB), "innlogging": True}
            time.sleep(1)
        raise Stop("Web startet på nytt, men innloggingskontrollen feilet")
    require(allow_deploy, "Ukjent oppdrag eller lokal publisering deaktivert")
    if command == "pi angre tv":
        root = tv_root()
        require(active(TV) in ("inactive", "failed"), "TV-jobben er opptatt")
        require((STATE / "backup.json").exists(), "Ingen sikkerhetskopi")
        backup = read("backup.json")
        restore(root, backup)
        return {"gjenopprettet": backup["before"], "webtest": health()}
    match = re.fullmatch(r"pi test tv ([a-f0-9]{64})", command)
    if match:
        stage(tv_root(), match[1])
        return {"testet": match[1]}
    match = re.fullmatch(r"pi publiser tv ([a-f0-9]{64}) ([a-f0-9]{64})", command)
    if match:
        return deploy(tv_root(), match[1], match[2])
    raise Stop("Ukjent oppdrag")


def verify(config, token):
    repo = config["repo"]
    info = api("/repos/" + repo, token)
    require(info["private"] is True and info["id"] == config["repo_id"]
            and info["owner"]["id"] == config["owner"] and info["full_name"] == repo,
            "Prosjektet må fortsatt være privat og ha samme eier")
    issue = api(f"/repos/{repo}/issues/{config['issue']}", token)
    require(issue["id"] == config["issue_id"] and "pull_request" not in issue
            and issue["user"]["id"] == config["owner"], "Uventet sak")
    return issue["state"] == "open"


def eligible(c, cfg, cursor, now):
    body = c.get("body") or ""
    if (c["user"]["id"] != cfg["owner"] or c["user"]["type"] != "User"
            or c["id"] <= cursor or c["created_at"] != c["updated_at"]
            or not body.startswith("pi ") or len(body) > 180 or not body.isascii()
            or not body.isprintable()):
        return False
    created = datetime.fromisoformat(c["created_at"].replace("Z", "+00:00")).timestamp()
    return created > cfg["installed"] and 0 <= now - created <= TTL


def answer(cfg, token, state):
    text = "Pi-drift · " + stamp(time.time()) + "\n\n```json\n" + json.dumps(
        state["result"], ensure_ascii=False, indent=2) + "\n```"
    api(f"/repos/{cfg['repo']}/issues/{cfg['issue']}/comments", token, {"body": text})
    write("cursor.json", {"id": state["id"]})


def poll():
    cfg = read("config.json")
    token = (STATE / "token").read_text().strip()
    if (STATE / "pending.json").exists():
        require(active(TV) in ("inactive", "failed"), "Venter på TV-jobb før gjenoppretting")
        restore(tv_root(), read("pending.json"), interrupted=True)
    if not verify(cfg, token):
        if not cfg.get("paused"):
            write("config.json", {**cfg, "paused": True})
        return
    if cfg.pop("paused", False):
        cfg["installed"] = time.time()
        write("config.json", cfg)
        return
    state = read("cursor.json")
    if "result" in state:
        return answer(cfg, token, state)
    now = time.time()
    path = f"/repos/{cfg['repo']}/issues/{cfg['issue']}/comments?per_page=100&since={stamp(now - TTL - 5)}"
    comments = api(path, token)
    require(len(comments) < 100, "For mange kommentarer. Avventer.")
    for c in sorted(comments, key=lambda item: item["id"]):
        if not eligible(c, cfg, state["id"], time.time()):
            continue
        # Lagre avsenderens kommentar-ID før utføring. En nettfeil skal aldri gi dobbel omstart.
        state = {"id": c["id"], "result": {"oppdrag": c["id"], "feil": "Avbrutt, kontroller status"}}
        write("cursor.json", state)
        try:
            result = {"svar": dispatch(c["body"], cfg["deploy"])}
        except Stop as exc:
            result = {"feil": str(exc)}
        except Exception as exc:
            result = {"feil": type(exc).__name__}
        state["result"] = {"oppdrag": c["id"], **result}
        write("cursor.json", state)
        if verify(cfg, token):
            answer(cfg, token, state)
        return


SERVICE = """[Unit]
Description=Pi-drift via privat GitHub-sak
[Service]
Type=oneshot
ExecStart=/usr/bin/python3 -I %h/.local/share/pi-drift/pi_drift.py poll
UMask=0077
NoNewPrivileges=yes
TimeoutStartSec=240
LimitCORE=0
"""
CLOCK = """[Unit]
Description=Se etter nye driftsoppdrag
[Timer]
OnActiveSec=10s
OnUnitInactiveSec=45s
AccuracySec=5s
[Install]
WantedBy=timers.target
"""
GUIDE = """Privat driftskø for Pi. Lukk saken for å stanse mottak av nye oppdrag.
Bare nye, uredigerte kommentarer fra kontoeieren godtas i ti minutter.
Skriv én linje per kommentar og vent på svar. Bruk aldri passord eller annen fritekst.

- `pi status` viser TV, timer, web, lokal SHA-256 og tidspunkt.
- `pi sjekk` tester at lokale /tv sender gjester til innlogging.
- `pi logg tv` og `pi logg web` teller feil i inntil 150 linjer fra siste døgn.
- `pi start tv` og `pi stopp tv` styrer gjeldende kjøring. Nattplanen fortsetter.
- `pi omstart web` starter Prisanalyse på nytt og sjekker innloggingen.
- Valgfri publisering gjelder bare scripts/tv_serier.py fra prisanalyse/main
  eller den fastlåste filmversjonen bf0904ce.
  Bruk `pi test tv NY_SHA256`, så `pi publiser tv LOKAL_SHA256 NY_SHA256` eller `pi angre tv`.
  Bruk 64 små heksadesimale tegn per kontrollsum. Publisering bygger siden på kopier
  av databasene. Angre gjelder kun siste kode og HTML, aldri databaser eller nøkler.
"""


def install(repo, deploy_enabled):
    require(re.fullmatch(r"naessrobert-ui/[a-zA-Z0-9_.-]+", repo) and repo.split("/")[1] not in (".", ".."),
            "Oppgi eier/prosjekt for privat GitHub-prosjekt")
    tv_root()
    require(prop(WEB, "LoadState") == "loaded", "Fant ikke webtjenesten for brukeren")
    for name, content in (("pi-drift.service", SERVICE), ("pi-drift.timer", CLOCK)):
        unit = UNITS / name
        require(not unit.is_symlink() and (not unit.exists() or unit.read_text() == content),
                "En annen lokal enhet har samme navn. Ingen enhet endret.")
    require(sys.stdin.isatty(), "Kjør installasjonen i terminalen")
    token = getpass.getpass("GitHub-nøkkel (skjult, kun Issues read/write): ").strip()
    require(re.fullmatch(r"github_pat_[a-zA-Z0-9_]+", token), "Forventer en avgrenset GitHub-nøkkel")
    owner = api("/user", token)
    info = api("/repos/" + repo, token)
    require(info["private"] is True and info["has_issues"] and info["full_name"] == repo
            and info["owner"]["id"] == owner["id"] == 236182628, "Feil konto, privat prosjekt eller Issues")
    cfg = {"repo": repo, "repo_id": info["id"], "owner": owner["id"], "deploy": deploy_enabled,
           "installed": time.time()}
    if (STATE / "config.json").exists():
        old = read("config.json")
        require(old["repo_id"] == cfg["repo_id"], "Allerede tilkoblet et annet prosjekt")
        cfg.update(issue=old["issue"], issue_id=old["issue_id"])
        require(verify(cfg, token), "Åpne den eksisterende saken først")
    else:
        issue = api(f"/repos/{repo}/issues", token, {"title": "Pi-drift · driftsoppdrag", "body": GUIDE})
        cfg.update(issue=issue["number"], issue_id=issue["id"])
    write("config.json", cfg)
    save(STATE / "token", token.encode())
    save(STATE / "pi_drift.py", Path(__file__).read_bytes())
    if not (STATE / "cursor.json").exists():
        write("cursor.json", {"id": 0})
    UNITS.mkdir(parents=True, exist_ok=True)
    for name, text in (("pi-drift.service", SERVICE), ("pi-drift.timer", CLOCK)):
        save(UNITS / name, text.encode())
    ctl("daemon-reload")
    ctl("enable", "--now", "pi-drift.timer")
    require(active("pi-drift.timer") == "active", "Timeren er ikke aktiv")
    print(f"Privat sak https://github.com/{repo}/issues/{cfg['issue']}", flush=True)
    greeting = {"tilkoblet": True, "publisering_tv": deploy_enabled, **status()}
    api(f"/repos/{repo}/issues/{cfg['issue']}/comments", token,
        {"body": "Pi-drift klar\n\n```json\n" + json.dumps(greeting, indent=2) + "\n```"})
    print("Pi-drift er aktiv. Første lokale status er levert.")


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    setup = sub.add_parser("install")
    setup.add_argument("repo")
    setup.add_argument("--publiser-tv", action="store_true")
    sub.add_parser("poll")
    sub.add_parser("check")
    args = parser.parse_args()
    require(os.geteuid() != 0, "Kjør som vanlig bruker uten sudo")
    os.umask(0o077)
    if args.command == "check":
        print(json.dumps(status(), indent=2))
        return
    STATE.mkdir(mode=0o700, parents=True, exist_ok=True)
    require(not STATE.is_symlink() and STATE.stat().st_uid == os.getuid(), "Ugyldig lokal mappe")
    STATE.chmod(0o700)
    with (STATE / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.command == "install":
            install(args.repo, args.publiser_tv)
        else:
            poll()


if __name__ == "__main__":
    try:
        main()
    except Stop as exc:
        sys.exit(str(exc))
    except Exception as exc:
        sys.exit(f"Pi-drift stoppet ({type(exc).__name__}). Ingen rå feildata logget.")
