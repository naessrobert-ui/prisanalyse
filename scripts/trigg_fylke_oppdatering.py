#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
trigg_fylke_oppdatering.py
==========================
Ber web-tjenesten om å forhåndsberegne fylkestallene, ved å kalle det åpne
endepunktet over HTTPS. Web-tjenesten gjør selve DB-jobben.

Hvorfor via HTTP og ikke direkte mot databasen:
  En egen cron-tjeneste på Render har en annen utgående IP enn web-tjenesten,
  og den er ikke nødvendigvis åpnet i RDS-sikkerhetsgruppen (gir
  ConnectionTimeout). Web-tjenesten når derimot databasen. Ved å trigge over
  HTTPS slipper cron-en både DB-tilgang og AWS-nøkler – den trenger bare
  vanlig utgående internett.

På Pi brukes --setup for innlogging og --status for kontroll.
Brukes av den ukentlige Render-cron-jobben. URL styres av FYLKE_OPPDATER_URL
(default peker på produksjon).
"""

from __future__ import annotations

import getpass
import http.cookiejar
import tempfile
from pathlib import Path
import urllib.parse
import json
import os
import sys
import urllib.error
import urllib.request

STANDARD_URL = "https://prisanalyse.no/regnskap/api/fylke/oppdater"
TIMEOUT = int(os.getenv("FYLKE_OPPDATER_TIMEOUT", "90"))


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def main():
    url = os.getenv("FYLKE_OPPDATER_URL", STANDARD_URL).strip() or STANDARD_URL
    key = Path.home() / ".config/prisanalyse-jobs/fylke.code"
    setup = sys.argv[1:] == ["--setup"]
    if setup and not sys.stdin.isatty():
        raise SystemExit("Bruk en interaktiv terminal.")
    client = urllib.request.build_opener(NoRedirect, urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
    if setup or key.is_file():
        if url != STANDARD_URL:
            raise SystemExit("Innlogging krever standardadressen.")
        code = getpass.getpass("Adgangskode for prisanalyse.no: ") if setup else key.read_text()
        data = urllib.parse.urlencode({"code": code.strip()}).encode()
        try:
            client.open("https://prisanalyse.no/login", data=data, timeout=30).close()
        except urllib.error.HTTPError as exc:
            if exc.code not in (302, 303):
                raise
        else:
            raise SystemExit("Innlogging ikke bekreftet. Sjekk koden.")
        with client.open(url + "/status", timeout=30) as response:
            status = json.load(response)
        if not isinstance(status, dict) or "kjorer" not in status:
            raise SystemExit("Uventet status. Avbryter.")
        if setup:
            key.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(mode="w", dir=key.parent, delete=False) as f:
                f.write(code.strip())
            os.replace(f.name, key)
            print("Innlogging bekreftet. Kode lagret lokalt med rettigheter 600.")
        print("Kjører:", status["kjorer"], "Sist oppdatert:", status.get("sist_oppdatert"))
        if setup or status["kjorer"] or "--status" in sys.argv:
            return
    elif "--status" in sys.argv:
        raise SystemExit("Kjør --setup først.")
    req = urllib.request.Request(url, method="POST", headers={"Accept": "application/json"})
    with client.open(req, timeout=TIMEOUT) as response:
        result = json.load(response)
        print("HTTP", response.status, "Status:", result.get("status"))
        if result.get("error") or result.get("status") in ("feil", "error"):
            raise SystemExit(1)


if __name__ == "__main__":
    try:
        main()
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"HTTP {exc.code}. Ved 401 eller 302, kjør --setup på nytt.")
    except (OSError, ValueError) as exc:
        raise SystemExit(f"Feil ved forespørsel eller lagring: {type(exc).__name__}")
