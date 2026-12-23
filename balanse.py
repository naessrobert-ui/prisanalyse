"""Lokal kopi av Brregs regnskaps-API med balansefeltene verdimodellen trenger.

regnskap_siste har bare driftsinntekter, driftsresultat, årsresultat,
eiendeler, EK og sum gjeld. Verdimodellen trenger også bankinnskudd,
kortsiktige investeringer, langsiktig gjeld og tre års driftsresultat. Disse
hentes direkte fra data.brreg.no for selskapene eiertallene faktisk bruker,
og lagres i ~/.local/state/eiertall/balanse.sqlite (ikke i Postgres, slik at
den vanlige regnskapsjobben ikke berøres).

Hvert selskap hentes på nytt etter FRISK_DAGER når siste år mangler, ellers
etter GAMMEL_DAGER. Gir Brreg feil for et selskap, prøves det igjen etter
FEIL_DAGER, og jobben fortsetter med tallene som allerede er lagret. Kjøres fra eiertall.py (refresh) eller alene:

    python balanse.py <fil med ett orgnr per linje> [maks]
"""
from __future__ import annotations

import json
import sqlite3
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from pathlib import Path

from verdimodell import Regnskap, fra_brreg

URL = "https://data.brreg.no/regnskapsregisteret/regnskap/{}"
DB = Path.home() / ".local/state/eiertall/balanse.sqlite"
FRISK_DAGER = 7       # mangler siste år: prøv igjen etter en uke
GAMMEL_DAGER = 60     # har siste år: hent på nytt etter to måneder
FEIL_DAGER = 1        # Brreg svarte med feil: prøv igjen neste døgn
TRAADER = 6
TIMEOUT = 15

FELT = ("driftsinntekter", "driftsresultat", "aarsresultat", "egenkapital", "bank", "investeringer",
        "langsiktig_gjeld", "kortsiktig_gjeld", "finansinntekt", "finanskostnad")


def aapne(db: Path = DB) -> sqlite3.Connection:
    db.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    c = sqlite3.connect(db, timeout=30)
    c.executescript(f"""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS regnskap(org TEXT, aar INTEGER, type TEXT,
            {', '.join(f + ' REAL' for f in FELT)}, PRIMARY KEY(org, aar, type));
        CREATE TABLE IF NOT EXISTS hentet(org TEXT PRIMARY KEY, tid REAL, status INTEGER, siste_aar INTEGER);
    """)
    return c


def trenger_henting(c: sqlite3.Connection, orgs, aar: int, naa: float | None = None) -> list[str]:
    naa = naa or time.time()
    kjent = {o: (t, s, st) for o, t, s, st in c.execute("SELECT org, tid, siste_aar, status FROM hentet")}
    ut = []
    for o in orgs:
        if o not in kjent:
            ut.append(o)
            continue
        tid, siste, status = kjent[o]
        if status not in (200, 404):
            grense = FEIL_DAGER
        else:
            grense = GAMMEL_DAGER if (siste or 0) >= aar else FRISK_DAGER
        if naa - tid > grense * 86400:
            ut.append(o)
    # Aldri hentet først, deretter eldste.
    ut.sort(key=lambda o: kjent.get(o, (0, 0))[0])
    return ut


def _hent(sess, org: str) -> tuple[int, list]:
    """(HTTP-status, poster). 599 = ingen forbindelse, 598 = ugyldig JSON."""
    siste = 599
    for forsok in range(4):
        try:
            r = sess.get(URL.format(org), timeout=TIMEOUT, headers={"Accept": "application/json"})
        except Exception:
            time.sleep(2 ** forsok)
            continue
        siste = r.status_code
        if r.status_code == 404:
            return 404, []
        if r.status_code in (429, 500, 502, 503, 504):
            time.sleep(float(r.headers.get("Retry-After") or 2 ** (forsok + 1)))
            continue
        if r.status_code != 200:
            return r.status_code, []
        try:
            data = r.json()
        except ValueError:
            return 598, []
        return 200, data if isinstance(data, list) else [data]
    return siste, []


def hent(orgs, aar: int, maks: int | None = None, db: Path = DB, logg=print) -> dict:
    """Henter regnskap for orgs som trenger det. Returnerer en liten statistikk."""
    import requests
    with closing(aapne(db)) as c:
        mangler = trenger_henting(c, orgs, aar)
        if maks is not None:
            mangler = mangler[:maks]
        logg(f"Balanse: {len(mangler)} av {len(orgs)} selskaper hentes fra Brreg", flush=True)
        if not mangler:
            return {"hentet": 0, "feil": 0}
        lokal = threading.local()

        def sesjon():
            if not hasattr(lokal, "s"):
                lokal.s = requests.Session()
                lokal.s.headers["User-Agent"] = "prisanalyse.no eiertall"
            return lokal.s

        stat = {"hentet": 0, "feil": 0}
        koder: dict[int, list[str]] = {}
        t0 = time.time()
        with ThreadPoolExecutor(TRAADER) as pool:
            fut = {pool.submit(lambda o: (o, *_hent(sesjon(), o)), o): o for o in mangler}
            for i, f in enumerate(as_completed(fut), 1):
                org, status, poster = f.result()
                if status not in (200, 404):
                    stat["feil"] += 1
                    koder.setdefault(status, []).append(org)
                    # Behold lagrede regnskapstall; merk bare at hentingen feilet.
                    with c:
                        c.execute("""INSERT INTO hentet VALUES (?,?,?,NULL) ON CONFLICT(org)
                                     DO UPDATE SET tid=excluded.tid, status=excluded.status""",
                                  (org, time.time(), status))
                    continue
                rader = {}
                for p in poster:
                    tolket = fra_brreg(p)
                    if tolket:
                        typ, r = tolket
                        rader[(r.aar, typ)] = r
                with c:
                    c.execute("DELETE FROM regnskap WHERE org=?", (org,))
                    c.executemany(
                        f"INSERT INTO regnskap VALUES (?,?,?,{','.join('?' * len(FELT))})",
                        [(org, a, typ, *(getattr(r, k) for k in FELT)) for (a, typ), r in rader.items()])
                    c.execute("INSERT OR REPLACE INTO hentet VALUES (?,?,?,?)",
                              (org, time.time(), status, max((a for a, _ in rader), default=None)))
                stat["hentet"] += 1
                if i % 2000 == 0:
                    logg(f"  {i}/{len(mangler)} ({i / (time.time() - t0):.1f}/s)", flush=True)
        if stat["feil"]:
            detaljer = ", ".join(f"{k}: {len(v)} (f.eks. {', '.join(v[:3])})" for k, v in sorted(koder.items()))
            logg(f"Balanse: Brreg svarte med feil for {stat['feil']} av {len(mangler)} selskaper. "
                 f"Statuskoder: {detaljer}. Prøver igjen neste døgn og bruker lagrede tall så lenge.", flush=True)
        stat["koder"] = {k: len(v) for k, v in koder.items()}
        return stat


def les(orgs, db: Path = DB, typ: str = "SELSKAP") -> dict[str, dict[int, Regnskap]]:
    """orgnr -> {år: Regnskap} fra lokal kopi."""
    ut: dict[str, dict[int, Regnskap]] = {}
    if not db.exists():
        return ut
    orgs = set(orgs)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as c:
        for org, aar, *v in c.execute(f"SELECT org, aar, {', '.join(FELT)} FROM regnskap WHERE type=?", (typ,)):
            if org in orgs:
                ut.setdefault(org, {})[aar] = Regnskap(aar, *v)
    return ut


if __name__ == "__main__":
    liste = [l.strip() for l in Path(sys.argv[1]).read_text().split() if l.strip().isdigit()]
    print(json.dumps(hent(liste, 2025, int(sys.argv[2]) if len(sys.argv) > 2 else None)))
