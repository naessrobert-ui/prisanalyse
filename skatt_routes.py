# -*- coding: utf-8 -*-
"""prisanalyse.no/skatt - skattelister på kart (kommune og postnummer).

Offentlige aggregater (uten navn) ligger i data/skatt/ og bygges med
scripts/bygg_skatt_data.py. Persondata (navn og tall per person) ligger aldri
i git, siden repoet er offentlig. Den hentes fra, i prioritert rekkefølge:

  1. SKATT_DB_PATH (sti til skatt_personer.sqlite)
  2. data/skatt_privat/skatt_personer.sqlite (lokal utvikling)
  3. S3: s3://$SKATT_S3_BUCKET|$S3_BUCKET_NAME/skatt/skatt_personer.sqlite.gz,
     lastet ned og pakket ut til en temp-mappe første gang den trengs.

Hele /skatt ligger bak tilgangskoden i app.py (ikke i _PUBLIC_PATHS).
"""

from __future__ import annotations

import gzip
import json
import os
import re
import shutil
import sqlite3
import tempfile
import threading
from functools import lru_cache
from pathlib import Path

from flask import Blueprint, Response, abort, jsonify, render_template, request

skatt_bp = Blueprint("skatt", __name__, url_prefix="/skatt")

ROOT = Path(__file__).resolve().parent
AGGREGAT_FILER = {
    "kommune": ROOT / "data" / "skatt" / "kommune_aggregater.json",
    "postnr": ROOT / "data" / "skatt" / "postnr_aggregater.json",
}
LOKAL_DB = ROOT / "data" / "skatt_privat" / "skatt_personer.sqlite"
S3_NOKKEL = "skatt/skatt_personer.sqlite.gz"

_KODE = re.compile(r"^\d{4}$")
_MAKS_TREFF = 40

_db_lock = threading.Lock()
_db_state: dict = {"sti": None, "status": None, "feil": None, "traad": None}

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
# Persondata (privat)
# ---------------------------------------------------------------------------

def _s3_bucket() -> str:
    return (os.environ.get("SKATT_S3_BUCKET") or os.environ.get("S3_BUCKET_NAME") or "").strip()


def _hent_fra_s3() -> None:
    try:
        import boto3

        bucket = _s3_bucket()
        mappe = Path(tempfile.gettempdir()) / "prisanalyse_skatt"
        mappe.mkdir(parents=True, exist_ok=True)
        gz = mappe / "skatt_personer.sqlite.gz"
        maal = mappe / "skatt_personer.sqlite"
        s3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "eu-north-1"))
        s3.download_file(bucket, S3_NOKKEL, str(gz))
        tmp = maal.with_suffix(".tmp")
        with gzip.open(gz, "rb") as inn, open(tmp, "wb") as ut:
            shutil.copyfileobj(inn, ut, length=4 * 1024 * 1024)
        tmp.replace(maal)
        gz.unlink(missing_ok=True)
        with _db_lock:
            _db_state.update(sti=maal, status="klar", feil=None)
    except Exception as exc:  # noqa: BLE001 - vises som status i UI
        with _db_lock:
            _db_state.update(status="feil", feil=f"{type(exc).__name__}: {exc}")


def _db_status() -> str:
    """'klar', 'laster', 'mangler' eller 'feil'. Starter S3-nedlasting ved behov."""
    with _db_lock:
        if _db_state["status"] in ("klar", "laster"):
            return _db_state["status"]
        if _db_state["status"] == "feil":
            return "feil"
        miljo = (os.environ.get("SKATT_DB_PATH") or "").strip()
        for kandidat in (Path(miljo) if miljo else None, LOKAL_DB):
            if kandidat and kandidat.exists():
                _db_state.update(sti=kandidat, status="klar")
                return "klar"
        if not _s3_bucket():
            _db_state["status"] = "mangler"
            return "mangler"
        _db_state["status"] = "laster"
        t = threading.Thread(target=_hent_fra_s3, name="skatt-s3", daemon=True)
        _db_state["traad"] = t
        t.start()
        return "laster"


def _db() -> sqlite3.Connection | None:
    if _db_status() != "klar":
        return None
    con = sqlite3.connect(f"file:{_db_state['sti']}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    return con


def _status_svar(status: str):
    meldinger = {
        "laster": "Persondata lastes ned. Prøv igjen om noen sekunder.",
        "mangler": "Persondata er ikke lastet opp ennå. Kartet viser bare aggregater.",
        "feil": "Klarte ikke å hente persondata: " + str(_db_state.get("feil") or ""),
    }
    return jsonify({"status": status, "melding": meldinger.get(status, "")}), 503


def _aar_param(standard: int) -> int:
    try:
        return int(request.args.get("aar", standard))
    except (TypeError, ValueError):
        abort(400)


def _rader(rows) -> list[dict]:
    return [dict(r) for r in rows]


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
    con = _db()
    if con is None:
        return _status_svar(_db_status())
    with con:
        lister = {}
        for liste in ("inntekt", "formue", "skatt"):
            rows = con.execute(
                f"SELECT p_{liste} AS plass, {PERSON_FELT}, p_inntekt, p_formue, p_skatt "
                f"FROM vg WHERE aar = ? AND kommune = ? AND p_{liste} IS NOT NULL "
                f"ORDER BY p_{liste}",
                (aar, kode),
            ).fetchall()
            lister[liste] = _rader(rows)
    con.close()
    return jsonify({"kode": kode, "navn": _kommunenavn(kode), "aar": aar, "lister": lister})


@skatt_bp.route("/api/postnr/<pnr>")
def api_postnr(pnr: str):
    if not _KODE.match(pnr):
        abort(400)
    aar = _aar_param(2025)
    con = _db()
    if con is None:
        return _status_svar(_db_status())
    with con:
        rows = con.execute(
            f"SELECT plass, {PERSON_FELT} FROM ba WHERE aar = ? AND postnummer = ? ORDER BY plass",
            (aar, pnr),
        ).fetchall()
    con.close()
    return jsonify({"kode": pnr, "navn": _poststed(pnr), "aar": aar, "lister": {"inntekt": _rader(rows)}})


@skatt_bp.route("/api/sok")
def api_sok():
    q = navn_sok(request.args.get("q", ""))[:80]
    deler = [d for d in q.split() if len(d) >= 2][:5]
    if not deler:
        return jsonify({"treff": []})
    con = _db()
    if con is None:
        return _status_svar(_db_status())
    hvor = " AND ".join("navn_sok LIKE ?" for _ in deler)
    args = [f"%{d}%" for d in deler]
    with con:
        rows = con.execute(
            f"SELECT navn, navn_sok, fodselsaar, forste_aar, siste_aar, antall, kommune, postnummer "
            f"FROM personer WHERE {hvor} ORDER BY antall DESC, siste_aar DESC LIMIT {_MAKS_TREFF}",
            args,
        ).fetchall()
    con.close()
    treff = _rader(rows)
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
    con = _db()
    if con is None:
        return _status_svar(_db_status())
    with con:
        vg = con.execute(
            f"SELECT aar, kommune, p_inntekt, p_formue, p_skatt, {PERSON_FELT} "
            f"FROM vg WHERE navn_sok = ? AND fodselsaar = ? ORDER BY aar",
            (nokkel, fodselsaar),
        ).fetchall()
        ba = con.execute(
            f"SELECT aar, postnummer, plass, {PERSON_FELT} "
            f"FROM ba WHERE navn_sok = ? AND fodselsaar = ? ORDER BY aar",
            (nokkel, fodselsaar),
        ).fetchall()
    con.close()
    vg_rader = _rader(vg)
    ba_rader = _rader(ba)
    for r in vg_rader:
        r["kommunenavn"] = _kommunenavn(r["kommune"])
    for r in ba_rader:
        r["poststed"] = _poststed(r["postnummer"])
    navn = (vg_rader or ba_rader or [{}])[-1].get("navn")
    return jsonify({"navn": navn, "fodselsaar": fodselsaar, "vg": vg_rader, "ba": ba_rader})
