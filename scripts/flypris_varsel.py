#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Send e-postvarsel KUN når flyprismodellen finner noe av betydning.

Kjøres etter den daglige innsamlingen. Målet er 1-2 varsler i uka, ikke ett hver dag.
Sender e-post bare hvis minst én av disse slår til:
  * Netto retning snur: |antall ruter opp − ned| ≥ FLYPRIS_NETTO_TERSKEL, og retningen er
    motsatt av forrige gang den var over terskelen. Samme retning dag etter dag varsles ikke.
  * Norwegian-prisindeksen har endret seg mye siste uke (ikke siste døgn, som er mest støy).
  * Prisspredningen (median−laveste) har endret seg mye siste uke.
Og det er minst FLYPRIS_PAUSE_DAGER siden forrige varsel.

Ellers: ingenting (stille exit 0). Tilstanden (forrige varsel og netto-retning) lagres i
data/flypris_varsel_state.json, som workflowen committer.

Tersklene er kalibrert på historikken august-desember 2026: de gir om lag ett varsel i uka,
aldri mer enn to. Gamle regler (dagsendringer, netto ≥ 10 hver dag) ga varsel 89 av 122 dager.

Miljøvariabler (gjenbruker appens SMTP-oppsett):
    SMTP_HOST, SMTP_PORT (default 587), SMTP_USER, SMTP_PASSWORD
    FLYPRIS_VARSEL_TIL  - mottaker(e), kommaseparert (fallback: MEDIA_DIGEST_TO)
    FLYPRIS_VARSEL_FRA  - avsender (default SMTP_USER / MEDIA_DIGEST_FROM)

Terskler (kan finjusteres uten kodeendring):
    FLYPRIS_NETTO_TERSKEL   - |antall opp − antall ned| for at netto-retningen teller (default 12)
    FLYPRIS_INDEKS_UKE      - indekspoeng endring siste 7 dager som utløser (default 15)
    FLYPRIS_DISPERSJON_UKE  - pp endring i median−laveste-gap siste 7 dager (default 11)
    FLYPRIS_PAUSE_DAGER     - minst så mange dager mellom to varsler (default 3)

Mangler SMTP/mottaker avsluttes jobben stille (exit 0).
"""

from __future__ import annotations

import datetime as dt
import html
import json
import os
import smtplib
import sys
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path

from scripts.flypriser_analyse import DATA_DIR, full_analyse


def _terskel(navn: str, default: float) -> float:
    """Les en numerisk terskel fra miljøet, med trygt fallback til default."""
    try:
        return float(os.environ.get(navn, "").strip() or default)
    except (TypeError, ValueError):
        return default


# Enkeltruter og indeksen svinger mye fra dag til dag. Derfor ser vi på ukeendringer, varsler
# netto-retningen bare når den snur, og holder en pause mellom varslene.
NETTO_TERSKEL = int(_terskel("FLYPRIS_NETTO_TERSKEL", 12))      # |opp − ned|
INDEKS_UKE = _terskel("FLYPRIS_INDEKS_UKE", 15.0)               # indekspoeng siste 7 dager
DISPERSJON_UKE = _terskel("FLYPRIS_DISPERSJON_UKE", 11.0)       # pp siste 7 dager
PAUSE_DAGER = int(_terskel("FLYPRIS_PAUSE_DAGER", 3))           # dager mellom varsler
UKE_DAGER = 7

STATE_PATH = DATA_DIR / "flypris_varsel_state.json"


def _mottakere() -> list[str]:
    raw = os.environ.get("FLYPRIS_VARSEL_TIL") or os.environ.get("MEDIA_DIGEST_TO") or ""
    return [a.strip() for a in raw.replace(";", ",").split(",") if a.strip()]


def les_state(sti: Path | None = None) -> dict:
    sti = sti or STATE_PATH
    try:
        return json.loads(sti.read_text(encoding="utf-8")) if sti.exists() else {}
    except (OSError, ValueError):
        return {}


def skriv_state(state: dict, sti: Path | None = None) -> None:
    sti = sti or STATE_PATH
    sti.parent.mkdir(parents=True, exist_ok=True)
    sti.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def ukeendring(serie: list[dict], felt: str, dager: int = UKE_DAGER) -> float | None:
    """Siste verdi minus verdien for minst `dager` dager siden (nærmeste måling før det)."""
    if not serie:
        return None
    siste = serie[-1]
    try:
        grense = dt.date.fromisoformat(siste["dato"]) - dt.timedelta(days=dager)
    except (KeyError, ValueError):
        return None
    tidligere = [p for p in serie[:-1] if p.get(felt) is not None and dt.date.fromisoformat(p["dato"]) <= grense]
    if not tidligere or siste.get(felt) is None:
        return None
    return round(siste[felt] - tidligere[-1][felt], 1)


def vurder(analyse: dict, state: dict | None = None) -> tuple[dict | None, dict]:
    """Returner (varsel eller None, ny tilstand). Varsel har grunnene når noe er av betydning."""
    state = dict(state or {})
    if not analyse.get("ok"):
        return None, state
    s = analyse["sammendrag"]
    avvik = analyse.get("avvik", [])
    dato = s.get("sist_hentet")
    grunner: list[str] = []

    # Netto retning: bare når den snur (samme retning dag etter dag er ikke nytt)
    opp = sum(1 for a in avvik if a["retning"] == "opp")
    ned = len(avvik) - opp
    netto = opp - ned
    if abs(netto) >= NETTO_TERSKEL:
        regime = 1 if netto > 0 else -1
        if regime != state.get("netto_regime"):
            retning = "opp" if netto > 0 else "ned"
            grunner.append(f"Netto-retningen har snudd: {netto:+d} ruter {retning} "
                           f"({opp} opp, {ned} ned av {len(avvik)} flaggede)")
        state["netto_regime"] = regime

    idx_uke = ukeendring((analyse.get("indeks") or {}).get("norwegian") or [], "indeks")
    if idx_uke is not None and abs(idx_uke) >= INDEKS_UKE:
        grunner.append(f"Norwegian-indeks {idx_uke:+.1f} poeng siste uke")

    disp_uke = ukeendring((analyse.get("dispersjon") or {}).get("serie") or [], "gap_pst")
    if disp_uke is not None and abs(disp_uke) >= DISPERSJON_UKE:
        retning = "krympet (prispress)" if disp_uke < 0 else "økt"
        grunner.append(f"Prisspredning {retning} {abs(disp_uke):.1f} pp siste uke")

    if not grunner:
        return None, state
    forrige = state.get("siste_varsel")
    if forrige and dato:
        try:
            if (dt.date.fromisoformat(dato) - dt.date.fromisoformat(forrige)).days < PAUSE_DAGER:
                print(f"Signal ({'; '.join(grunner)}), men forrige varsel var {forrige}: venter.")
                return None, state
        except ValueError:
            pass
    return {"grunner": grunner, "sammendrag": s, "avvik": avvik, "netto": netto}, state


def bygg_html(varsel: dict) -> str:
    s = varsel["sammendrag"]
    grunner = "".join(f"<li>{html.escape(g)}</li>" for g in varsel["grunner"])
    avvik_rader = "".join(
        "<li style='margin-bottom:6px'>"
        f"<strong>{html.escape(a['navn'])}</strong>: {a['pris']} kr "
        f"({a['endring_pst']:+}% mot normalt {a['basis']} kr)"
        "</li>"
        for a in varsel["avvik"][:15]
    )
    return (
        "<h2>✈️ Flypris-signal – Norwegian</h2>"
        f"<p>Modellen fanget opp følgende {s.get('sist_hentet','')}:</p>"
        f"<ul>{grunner}</ul>"
        + (f"<h3>Flaggede ruter</h3><ul>{avvik_rader}</ul>" if avvik_rader else "")
        + f"<p>Norwegian-indeks: <strong>{s.get('norwegian_indeks')}</strong> "
        f"(median {s.get('norwegian_median_indeks')}), "
        f"prisspredning {s.get('dispersjon_gap_pst')} %.</p>"
        "<p><a href='https://prisanalyse.no/flypriser/norwegian/'>Åpne investor-dashbordet</a></p>"
    )


def _send_mail(subject: str, html_body: str) -> bool:
    smtp_host = os.environ.get("SMTP_HOST", "").strip()
    mottakere = _mottakere()
    if not smtp_host or not mottakere:
        print("Sending hoppet over: SMTP_HOST/FLYPRIS_VARSEL_TIL ikke satt.")
        return False

    smtp_user = os.environ.get("SMTP_USER", "")
    sender = os.environ.get("FLYPRIS_VARSEL_FRA") or os.environ.get("MEDIA_DIGEST_FROM") or smtp_user

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = sender
    msg["To"] = ", ".join(mottakere)
    msg.attach(MIMEText(html_body, "html", "utf-8"))

    port = int(os.environ.get("SMTP_PORT", "587"))
    with smtplib.SMTP(smtp_host, port, timeout=30) as server:
        server.starttls()
        if smtp_user:
            server.login(smtp_user, os.environ.get("SMTP_PASSWORD", ""))
        server.sendmail(sender, mottakere, msg.as_string())
    print(f"E-post sendt til {', '.join(mottakere)} (fra {sender}).")
    return True


def send_epost(varsel: dict) -> bool:
    avvik = varsel["avvik"]
    netto = varsel.get("netto", 0)
    subject = f"✈️ Flypris-signal Norwegian (netto {netto:+d} ruter)" if avvik else "✈️ Flypris-signal Norwegian"
    return _send_mail(subject, bygg_html(varsel))


def send_test() -> bool:
    """Send en bekreftelses-e-post for å verifisere SMTP-oppsettet."""
    html_body = (
        "<h2>✈️ Flypris-varsel – oppsettet virker</h2>"
        "<p>Dette er en testmelding. SMTP/Resend-oppsettet er korrekt, og du vil nå få "
        "e-post automatisk <strong>når modellen fanger et prissignal</strong> "
        "(netto-retningen snur, eller indeksen eller prisspredningen endrer seg mye på en uke), "
        "som regel 1-2 ganger i uka.</p>"
        "<p><a href='https://prisanalyse.no/flypriser/norwegian/'>Åpne investor-dashbordet</a></p>"
    )
    return _send_mail("✈️ Flypris-varsel – testoppsett", html_body)


def main(argv: list[str] | None = None) -> int:
    args = argv if argv is not None else sys.argv[1:]
    if "--test" in args:
        print("Sender test-e-post …")
        send_test()
        return 0
    dry = "--dry-run" in args
    analyse = full_analyse()
    state = les_state()
    varsel, ny_state = vurder(analyse, state)
    if varsel is None:
        print("Ingen signaler av betydning – ingen e-post sendt.")
    else:
        print("Signal:", "; ".join(varsel["grunner"]))
        if dry:
            print("(--dry-run: sender ikke e-post)")
        elif send_epost(varsel):
            ny_state["siste_varsel"] = varsel["sammendrag"].get("sist_hentet")
    if not dry and ny_state != state:
        skriv_state(ny_state)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
