# -*- coding: utf-8 -*-
"""prisanalyse.no/skatt - skattelister på kart (kommune og postnummer).

Offentlige aggregater (uten navn) ligger i data/skatt/ og bygges med
scripts/bygg_skatt_data.py. Persondata (navn og tall per person) ligger aldri
i git, siden repoet er offentlig. Den leses fra, i prioritert rekkefølge:

  1. PostgreSQL, tabellene skatt_vg, skatt_ba og skatt_personer
     (SKATT_DATABASE_URL, ellers REGNSKAP_DATABASE_URL / DATABASE_URL_REGNSKAP).
  2. SQLite: SKATT_DB_PATH eller data/skatt_privat/skatt_personer.sqlite
     (lokal utvikling).

Hele /skatt ligger bak tilgangskoden i app.py (ikke i _PUBLIC_PATHS).
"""

from __future__ import annotations

import gzip
import json
import os
import re
import sqlite3
import threading
import time
from functools import lru_cache
from pathlib import Path

from flask import Blueprint, Response, abort, jsonify, render_template, request

skatt_bp = Blueprint("skatt", __name__, url_prefix="/skatt")

ROOT = Path(__file__).resolve().parent
AGGREGAT_FILER = {
    "kommune": ROOT / "data" / "skatt" / "kommune_aggregater.json",
    "postnr": ROOT / "data" / "skatt" / "postnr_aggregater.json",
    # Årslønnsvekst (SSB/TBU) som sammenligningsgrunnlag for endringene.
    "lonnsvekst": ROOT / "data" / "skatt" / "lonnsvekst.json",
}
LOKAL_DB = ROOT / "data" / "skatt_privat" / "skatt_personer.sqlite"

_KODE = re.compile(r"^\d{4}$")
_MAKS_TREFF = 40

_db_lock = threading.Lock()
_db_state: dict = {}

PERSON_FELT = (
    "navn, fodselsaar, inntekt, formue, skatt, formuesskatt, "
    "personinntekt_est, finansinntekt_est, effektiv_skatt, profil"
)


# ---------------------------------------------------------------------------
# Aggregater (offentlige, uten navn)
# ---------------------------------------------------------------------------

@lru_cache(maxsize=4)
def _aggregat_bytes(niva: str) -> tuple[bytes, bytes]:
    raa = AGGREGAT_FILER[niva].read_bytes()
    return raa, gzip.compress(raa, compresslevel=6)


@lru_cache(maxsize=4)
def _aggregat(niva: str) -> dict:
    return json.loads(_aggregat_bytes(niva)[0])


def _kommunenavn(kode: str | None) -> str | None:
    if not kode:
        return None
    try:
        return _aggregat("kommune")["kommuner"].get(kode, {}).get("navn")
    except FileNotFoundError:
        return None


def _poststed(pnr: str | None) -> str | None:
    if not pnr:
        return None
    try:
        return _aggregat("postnr")["postnr"].get(pnr, {}).get("poststed")
    except FileNotFoundError:
        return None


# ---------------------------------------------------------------------------
# Persondata (privat): PostgreSQL på Pi-en, ellers lokal SQLite
# ---------------------------------------------------------------------------

_PG_SJEKK_SEK = 60.0


def _pg_url() -> str:
    return (
        os.environ.get("SKATT_DATABASE_URL")
        or os.environ.get("REGNSKAP_DATABASE_URL")
        or os.environ.get("DATABASE_URL_REGNSKAP")
        or ""
    ).strip()


def _sqlite_sti() -> Path | None:
    miljo = (os.environ.get("SKATT_DB_PATH") or "").strip()
    for kandidat in (Path(miljo) if miljo else None, LOKAL_DB):
        if kandidat and kandidat.exists():
            return kandidat
    return None


def _pg_klar(url: str) -> bool:
    """Sjekker (med kort cache) at tabellen skatt_personer finnes i PostgreSQL,
    og husker hvilket skjema den ligger i."""
    naa = time.monotonic()
    with _db_lock:
        if _db_state.get("pg_url") == url and naa - _db_state.get("pg_sjekket", -1e9) < _PG_SJEKK_SEK:
            return bool(_db_state.get("pg_ok"))
    ok, feil, skjema = False, None, None
    try:
        import psycopg

        with psycopg.connect(url, connect_timeout=5) as con:
            rad = con.execute(
                "SELECT n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE c.relname = 'skatt_personer' AND c.relkind = 'r' "
                "AND has_table_privilege(c.oid, 'SELECT') "
                "ORDER BY (n.nspname = 'skatt') DESC, (n.nspname = 'public') DESC LIMIT 1"
            ).fetchone()
            if rad:
                ok, skjema = True, rad[0]
            else:
                feil = "tabellen skatt_personer finnes ikke i databasen ennå"
    except Exception as exc:  # noqa: BLE001 - vises som status i UI
        feil = f"{type(exc).__name__}: {exc}"
    with _db_lock:
        _db_state.update(pg_url=url, pg_sjekket=naa, pg_ok=ok, pg_skjema=skjema, feil=feil)
    return ok


def _backend() -> tuple[str, str | None]:
    """('pg', url), ('sqlite', sti), ('feil', None) eller ('mangler', None)."""
    url = _pg_url()
    if url and _pg_klar(url):
        return "pg", url
    sti = _sqlite_sti()
    if sti:
        return "sqlite", str(sti)
    return ("feil" if url else "mangler"), None


def _db_status() -> str:
    art, _ = _backend()
    return "klar" if art in ("pg", "sqlite") else art


def _sporring(sql: str, params: tuple | list = ()) -> list[dict] | None:
    """Kjører en lesespørring mot aktiv backend. SQL skrives med ? og
    tabellnavnene vg/ba/personer; for PostgreSQL blir de skjema.skatt_vg osv."""
    art, kilde = _backend()
    if art == "pg":
        import psycopg
        from psycopg.rows import dict_row

        skjema = str(_db_state.get("pg_skjema") or "public").replace('"', "")
        pg_sql = re.sub(
            r"\b(FROM|JOIN)\s+(vg|ba|personer)\b", lambda m: f'{m.group(1)} "{skjema}".skatt_{m.group(2)}', sql
        ).replace("?", "%s")
        with psycopg.connect(kilde, connect_timeout=5, row_factory=dict_row) as con:
            return list(con.execute(pg_sql, params).fetchall())
    if art == "sqlite":
        con = sqlite3.connect(f"file:{kilde}?mode=ro", uri=True)
        con.row_factory = sqlite3.Row
        try:
            return [dict(r) for r in con.execute(sql, params).fetchall()]
        finally:
            con.close()
    return None


def _status_svar(status: str):
    meldinger = {
        "mangler": "Persondata er ikke koblet til. Kartet viser bare aggregater.",
        "feil": "Får ikke kontakt med persondatabasen: " + str(_db_state.get("feil") or ""),
    }
    return jsonify({"status": status, "melding": meldinger.get(status, "")}), 503


def _aar_param(standard: int) -> int:
    try:
        return int(request.args.get("aar", standard))
    except (TypeError, ValueError):
        abort(400)


def navn_sok(navn: str) -> str:
    return " ".join((navn or "").casefold().split())


# ---------------------------------------------------------------------------
# Ruter
# ---------------------------------------------------------------------------

@skatt_bp.route("/")
def skatt_side():
    return render_template("skatt.html")


@skatt_bp.route("/api/aggregater/<niva>")
def api_aggregater(niva: str):
    if niva not in AGGREGAT_FILER:
        abort(404)
    raa, komprimert = _aggregat_bytes(niva)
    if "gzip" in (request.headers.get("Accept-Encoding") or ""):
        resp = Response(komprimert, mimetype="application/json")
        resp.headers["Content-Encoding"] = "gzip"
    else:
        resp = Response(raa, mimetype="application/json")
    resp.headers["Vary"] = "Accept-Encoding"
    resp.headers["Cache-Control"] = "private, max-age=3600"
    return resp


@skatt_bp.route("/api/status")
def api_status():
    return jsonify({"status": _db_status()})


@skatt_bp.route("/api/kommune/<kode>")
def api_kommune(kode: str):
    if not _KODE.match(kode):
        abort(400)
    aar = _aar_param(2025)
    rader = _sporring(
        f"SELECT p_inntekt, p_formue, p_skatt, {PERSON_FELT} FROM vg WHERE aar = ? AND kommune = ?",
        (aar, kode),
    )
    if rader is None:
        return _status_svar(_db_status())
    lister = {}
    for liste in ("inntekt", "formue", "skatt"):
        p = f"p_{liste}"
        paa = sorted((r for r in rader if r[p] is not None), key=lambda r: r[p])
        lister[liste] = [{"plass": r[p], **r} for r in paa]
    return jsonify({"kode": kode, "navn": _kommunenavn(kode), "aar": aar, "lister": lister})


@skatt_bp.route("/api/postnr/<pnr>")
def api_postnr(pnr: str):
    if not _KODE.match(pnr):
        abort(400)
    aar = _aar_param(2025)
    rader = _sporring(
        f"SELECT plass, {PERSON_FELT} FROM ba WHERE aar = ? AND postnummer = ? ORDER BY plass",
        (aar, pnr),
    )
    if rader is None:
        return _status_svar(_db_status())
    return jsonify({"kode": pnr, "navn": _poststed(pnr), "aar": aar, "lister": {"inntekt": rader}})


@skatt_bp.route("/api/sok")
def api_sok():
    q = navn_sok(request.args.get("q", ""))[:80]
    deler = [d for d in q.split() if len(d) >= 2][:5]
    if not deler:
        return jsonify({"treff": []})
    hvor = " AND ".join("navn_sok LIKE ?" for _ in deler)
    args = [f"%{d.replace(chr(92), '').replace('%', '').replace('_', '')}%" for d in deler]
    treff = _sporring(
        f"SELECT navn, navn_sok, fodselsaar, forste_aar, siste_aar, antall, kommune, postnummer "
        f"FROM personer WHERE {hvor} ORDER BY antall DESC, siste_aar DESC LIMIT {_MAKS_TREFF}",
        args,
    )
    if treff is None:
        return _status_svar(_db_status())
    for t in treff:
        t["kommunenavn"] = _kommunenavn(t.get("kommune"))
        t["poststed"] = _poststed(t.get("postnummer"))
    return jsonify({"treff": treff})


@skatt_bp.route("/api/person")
def api_person():
    nokkel = navn_sok(request.args.get("navn_sok", ""))
    try:
        fodselsaar = int(request.args.get("fodselsaar", ""))
    except ValueError:
        abort(400)
    if not nokkel:
        abort(400)
    vg_rader = _sporring(
        f"SELECT aar, kommune, p_inntekt, p_formue, p_skatt, {PERSON_FELT} "
        f"FROM vg WHERE navn_sok = ? AND fodselsaar = ? ORDER BY aar",
        (nokkel, fodselsaar),
    )
    if vg_rader is None:
        return _status_svar(_db_status())
    ba_rader = _sporring(
        f"SELECT aar, postnummer, plass, {PERSON_FELT} "
        f"FROM ba WHERE navn_sok = ? AND fodselsaar = ? ORDER BY aar",
        (nokkel, fodselsaar),
    ) or []
    for r in vg_rader:
        r["kommunenavn"] = _kommunenavn(r["kommune"])
    for r in ba_rader:
        r["poststed"] = _poststed(r["postnummer"])
    navn = (vg_rader or ba_rader or [{}])[-1].get("navn")
    return jsonify({"navn": navn, "fodselsaar": fodselsaar, "vg": vg_rader, "ba": ba_rader})
