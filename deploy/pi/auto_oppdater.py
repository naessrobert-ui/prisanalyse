"""Hold nettsiden på Pi-en i takt med grenen pi/produksjon på GitHub.

Kjøres av prisanalyse-auto-oppdater.timer hvert tiende minutt:

  1. Henter origin/pi/produksjon. Er det ingenting nytt, stopper den.
  2. Stopper uten å røre noe hvis Pi-en står på en annen gren, eller hvis
     kodefiler er endret lokalt. Da må endringen lagres til GitHub først.
     (Endrede data- og øktfiler, f.eks. værbuffer, hindrer ikke oppdatering.)
  3. Spoler fram (fast-forward). Kolliderer det med lokale filer, stopper den.
  4. Installerer pakker hvis requirements.txt er endret.
  5. Kompilerer endrede .py-filer og kjører tester som er endret, pluss
     tests/test_skatt_routes.py.
  6. Starter nettsiden på nytt og venter på svar fra /login.
  7. Feiler steg 4-6, går den tilbake til forrige versjon og starter på nytt.

Alt logges i journalen:  journalctl --user -u prisanalyse-auto-oppdater -n 50
Manuell kjøring:         python3 deploy/pi/auto_oppdater.py [--tørrkjøring]
"""
from __future__ import annotations

import fcntl
import os
import subprocess as sp
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GREN = os.environ.get("AUTO_OPPDATER_GREN", "pi/produksjon")
TJENESTE = os.environ.get("AUTO_OPPDATER_TJENESTE", "prisanalyse-pi-test.service")
HELSE = os.environ.get("AUTO_OPPDATER_HELSE", "http://127.0.0.1:8800/login")
PY = ROOT / ".venv/bin/python"
KODE = (".py", ".html", ".js", ".css", ".sh", ".txt", ".toml", ".cfg", ".ini", ".service", ".timer")
ALLTID_TEST = ("tests/test_skatt_routes.py",)


def git_dir() -> Path:
    """Git-mappen. I en worktree er .git en fil, så spør git i stedet."""
    r = sp.run(["git", "rev-parse", "--absolute-git-dir"], cwd=ROOT, capture_output=True, text=True, check=True)
    return Path(r.stdout.strip())


FEILET = git_dir() / "auto-oppdater-feilet"


def git(*args: str, sjekk: bool = True) -> str:
    r = sp.run(["git", *args], cwd=ROOT, capture_output=True, text=True)
    if sjekk and r.returncode:
        raise RuntimeError(f"git {' '.join(args)}: {r.stderr.strip() or r.stdout.strip()}")
    return r.stdout.strip()


def logg(*tekst) -> None:
    print(*tekst, flush=True)


def lokale_kodeendringer() -> list[str]:
    filer = git("diff", "--name-only", "HEAD").splitlines()
    return [f for f in filer if f.endswith(KODE) and not f.startswith(("data/", "flask_session/"))]


def kjor(cmd: list[str], tid: int = 900) -> bool:
    r = sp.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=tid)
    if r.returncode:
        logg("Feilet:", " ".join(cmd))
        logg((r.stdout + r.stderr).strip()[-3000:])
    return r.returncode == 0


def helse(sekunder: int = 120) -> bool:
    slutt = time.time() + sekunder
    while time.time() < slutt:
        r = sp.run(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", "5", HELSE],
                   capture_output=True, text=True)
        if r.stdout.strip() in ("200", "302", "303", "401", "403"):
            return True
        if sp.run(["systemctl", "--user", "is-failed", "--quiet", TJENESTE]).returncode == 0:
            return False
        time.sleep(3)
    return False


def restart() -> bool:
    sp.run(["systemctl", "--user", "restart", TJENESTE], check=False)
    return helse()


def kontroller(gammel: str, ny: str) -> bool:
    endret = git("diff", "--name-only", gammel, ny).splitlines()
    if "requirements.txt" in endret:
        logg("requirements.txt er endret. Installerer pakker.")
        if not kjor([str(PY), "-m", "pip", "install", "--disable-pip-version-check", "-q", "-r", "requirements.txt"], 1800):
            return False
    py = [f for f in endret if f.endswith(".py") and (ROOT / f).exists()]
    if py and not kjor([str(PY), "-m", "py_compile", *py]):
        return False
    tester = sorted({f for f in endret if f.startswith("tests/test_") and f.endswith(".py") and (ROOT / f).exists()}
                    | {t for t in ALLTID_TEST if (ROOT / t).exists()})
    if tester:
        logg("Tester:", ", ".join(tester))
        if not kjor([str(PY), "-m", "pytest", "-q", "-p", "no:cacheprovider", *tester]):
            return False
    return restart()


def main(torr: bool = False) -> int:
    with open(git_dir() / "auto-oppdater.lock", "w") as las:
        try:
            fcntl.flock(las, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            logg("En annen oppdatering kjører.")
            return 0
        gren = git("rev-parse", "--abbrev-ref", "HEAD")
        if gren != GREN:
            logg(f"Står på {gren!r}, ikke {GREN!r}. Oppdaterer ikke.")
            return 0
        git("fetch", "-q", "origin", GREN)
        gammel, ny = git("rev-parse", "HEAD"), git("rev-parse", f"origin/{GREN}")
        if gammel == ny:
            return 0
        if FEILET.exists() and FEILET.read_text().strip() == ny:
            return 0   # samme versjon feilet sist; venter på en ny commit
        if sp.run(["git", "merge-base", "--is-ancestor", "HEAD", f"origin/{GREN}"], cwd=ROOT).returncode:
            logg("Pi-en har commits som ikke er på GitHub. Last dem opp først (git push). Oppdaterer ikke.")
            return 1
        lokale = lokale_kodeendringer()
        if lokale:
            logg("Lokale kodeendringer som ikke er lagret til GitHub. Oppdaterer ikke:", *lokale)
            return 1
        logg(f"Ny versjon: {gammel[:8]} -> {ny[:8]}")
        logg(git("log", "--oneline", f"{gammel}..{ny}"))
        if torr:
            return 0
        r = sp.run(["git", "merge", "--ff-only", "-q", f"origin/{GREN}"], cwd=ROOT, capture_output=True, text=True)
        if r.returncode:
            logg("Kunne ikke spole fram (lokale filer ville blitt overskrevet):", r.stderr.strip())
            return 1
        if kontroller(gammel, ny):
            logg(f"Oppdatert til {ny[:8]}. Nettsiden svarer.")
            FEILET.unlink(missing_ok=True)
            return 0
        logg(f"Kontroll feilet. Går tilbake til {gammel[:8]}. Prøver igjen ved neste commit.")
        FEILET.write_text(ny)
        r = sp.run(["git", "reset", "--keep", gammel], cwd=ROOT, capture_output=True, text=True)
        if r.returncode:
            logg("Tilbakerulling feilet:", r.stderr.strip())
            return 2
        logg("Forrige versjon svarer igjen." if restart() else "Forrige versjon svarer heller ikke. Sjekk tjenesten.")
        return 2


if __name__ == "__main__":
    sys.exit(main("--tørrkjøring" in sys.argv[1:]))
