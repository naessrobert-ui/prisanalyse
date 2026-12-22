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

from scripts.bygg_skatt_data import utbytteskatt_for_formuesskatt, utbytteskatt_sats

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
    try:
        postnr_aar = _aggregat("postnr")["aar"]
    except FileNotFoundError:
        postnr_aar = []
    return render_template("skatt.html", postnr_aar=postnr_aar)


# ---------------------------------------------------------------------------
# Boligpriser per postnummer/kommune (fra /bolig sin masterfil)
# ---------------------------------------------------------------------------

_bolig_cache: dict = {}


def _bolig_master_df():
    """Samme normaliserte masterfil som /bolig bruker (cachet der, lest fra S3)."""
    from bolig_historikk_service import CFG, load_normalized_master_cached

    return load_normalized_master_cached(CFG.s3_bucket, CFG.master_key)


def _bolig_aggregater() -> dict:
    import skatt_bolig

    df = _bolig_master_df()
    nokkel = (id(df), 0 if df is None else len(df))
    with _db_lock:
        if _bolig_cache.get("nokkel") == nokkel:
            return _bolig_cache["data"]
    pnr_til_kommune = {
        p: m["kommune"] for p, m in _aggregat("postnr")["postnr"].items() if m.get("kommune")
    }
    data = skatt_bolig.bygg(df, pnr_til_kommune, set(_aggregat("kommune")["kommuner"]))
    with _db_lock:
        _bolig_cache.update(nokkel=nokkel, data=data)
    return data


@skatt_bp.route("/api/aggregater/bolig")
def api_bolig_aggregater():
    try:
        data = _bolig_aggregater()
    except Exception as exc:  # noqa: BLE001 - boligdata er valgfritt på denne siden
        return jsonify({"status": "feil", "melding": f"Boligdata utilgjengelig: {type(exc).__name__}"}), 503
    resp = jsonify(data)
    resp.headers["Cache-Control"] = "private, max-age=3600"
    return resp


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


@lru_cache(maxsize=1)
def _postnr_per_kommune() -> dict[str, tuple[str, ...]]:
    """Kommunenummer -> postnumrene som hører til kommunen (fra postnummerfila)."""
    try:
        meta = _aggregat("postnr")["postnr"]
    except FileNotFoundError:
        return {}
    ut: dict[str, list[str]] = {}
    for pnr, m in meta.items():
        if m.get("kommune"):
            ut.setdefault(m["kommune"], []).append(pnr)
    return {k: tuple(sorted(v)) for k, v in ut.items()}


def _postnr_grense(aar: int, postnumre) -> int | None:
    """Høyeste «plass 15»-inntekt blant postnumrene som har full topp 15.

    Alle med inntekt over denne grensen er med på BA-listen for sitt postnummer.
    """
    try:
        agg = _aggregat("postnr")
    except FileNotFoundError:
        return None
    felt = agg["felt"]
    i_n, i_g = felt.index("n"), felt.index("grense_inntekt")
    per_aar = agg["data"].get(str(aar), {})
    grenser = [
        per_aar[p][i_g] for p in postnumre
        if p in per_aar and per_aar[p][i_n] == 15 and per_aar[p][i_g] is not None
    ]
    return max(grenser) if grenser else None


def _utvidet_inntektsliste(kode: str, aar: int, vg_rader: list[dict]) -> tuple[list[dict], dict] | None:
    """Slår sammen VG-listene for kommunen med BA-listene for postnumrene i den.

    Samme person telles én gang: først matches navn + fødselsår, deretter
    fødselsår + inntekt + formue (tallene er like i begge kilder, mens navn kan
    være skrevet ulikt). Rangeringen er etter inntekt.

    Lista er komplett ned til den laveste av VG-grensen (plass 100) og den
    høyeste plass 15-grensen blant postnumrene. Under det kan personer mangle:
    de som verken er topp 100 i kommunen eller topp 15 i sitt postnummer.
    """
    postnumre = _postnr_per_kommune().get(kode, ())
    ba_rader: list[dict] = []
    if postnumre:
        plassholdere = ",".join("?" for _ in postnumre)
        ba_rader = _sporring(
            f"SELECT plass, postnummer, navn_sok, {PERSON_FELT} FROM ba "
            f"WHERE aar = ? AND postnummer IN ({plassholdere})",
            (aar, *postnumre),
        )
        if ba_rader is None:
            return None

    personer: list[dict] = []
    paa_navn: dict[tuple, dict] = {}
    paa_tall: dict[tuple, dict] = {}
    for r in vg_rader:
        rad = {**r, "kilde": "VG" if r.get("p_inntekt") is not None else "VG (formue/skatt)",
               "vg_plass": r.get("p_inntekt"), "postnummer": None, "ba_plass": None}
        personer.append(rad)
        paa_navn[(navn_sok(r.get("navn_sok") or r["navn"]), r["fodselsaar"])] = rad
        paa_tall[(r["fodselsaar"], r["inntekt"], r["formue"])] = rad

    nye = 0
    for r in ba_rader:
        treff = paa_navn.get((navn_sok(r.get("navn_sok") or r["navn"]), r["fodselsaar"])) \
            or paa_tall.get((r["fodselsaar"], r["inntekt"], r["formue"]))
        if treff is not None:
            if treff["postnummer"] is None:
                treff["postnummer"], treff["ba_plass"] = r["postnummer"], r["plass"]
                if treff["kilde"] == "VG":
                    treff["kilde"] = "VG + BA"
            continue
        nye += 1
        rad = {k: v for k, v in r.items() if k != "plass"}
        rad.update(kilde="BA", vg_plass=None, ba_plass=r["plass"], p_inntekt=None, p_formue=None, p_skatt=None)
        personer.append(rad)
        paa_navn[(navn_sok(r.get("navn_sok") or r["navn"]), r["fodselsaar"])] = rad

    vg_paa_inntekt = [r for r in vg_rader if r.get("p_inntekt") is not None]
    vg_grense = None
    if len(vg_paa_inntekt) >= 100:
        vg_grense = min(r["inntekt"] for r in vg_paa_inntekt)
    ba_grense = _postnr_grense(aar, postnumre)
    kandidater = [g for g in (vg_grense, ba_grense) if g is not None]
    komplett_til = min(kandidater) if kandidater else None

    personer.sort(key=lambda r: (-(r["inntekt"] or 0), r["vg_plass"] or 10_000))
    avvik = 0
    for i, r in enumerate(personer, start=1):
        r["plass"] = i
        r["usikker_plass"] = komplett_til is not None and (r["inntekt"] or 0) < komplett_til
        # En BA-person over VG-grensen burde stått på VG-lista (flyttet, feil postnummer o.l.).
        if r["kilde"] == "BA" and vg_grense is not None and r["inntekt"] >= vg_grense:
            avvik += 1
        r.pop("navn_sok", None)
    for r in vg_rader:
        r.pop("navn_sok", None)

    info = {
        "antall": len(personer),
        "fra_vg": len(vg_rader),
        "nye_fra_ba": nye,
        "postnumre": len(postnumre),
        "vg_grense": vg_grense,
        "ba_grense": ba_grense,
        "komplett_til": komplett_til,
        "komplette_plasser": sum(1 for r in personer if not r["usikker_plass"]),
        "avvik": avvik,
    }
    return personer, info


def _legg_til_utbytteskatt(rader: list[dict], aar: int | None = None) -> None:
    """Legger til utbytte og utbytteskatt som trengs for å betale formuesskatten
    (est.), for dem i utvalget (se utbytteskatt_for_formuesskatt)."""
    for r in rader:
        a = aar if aar is not None else r.get("aar")
        try:
            utb, uskatt = utbytteskatt_for_formuesskatt(a, r.get("formuesskatt"), r.get("finansinntekt_est"), r.get("inntekt"))
        except KeyError:
            utb, uskatt = 0, 0
        r["utbytte_fs"], r["utbytteskatt_fs"] = utb, uskatt


@skatt_bp.route("/api/utbytteskatt-satser")
def api_utbytteskatt_satser():
    from scripts.bygg_skatt_data import FS_ANDEL_AV_INNTEKT, UTBYTTE_FAKTOR
    return jsonify({
        "satser": {str(a): round(100 * utbytteskatt_sats(a), 2) for a in sorted(UTBYTTE_FAKTOR)},
        "fs_andel_av_inntekt": FS_ANDEL_AV_INNTEKT,
    })


@skatt_bp.route("/api/kommune/<kode>")
def api_kommune(kode: str):
    if not _KODE.match(kode):
        abort(400)
    aar = _aar_param(2025)
    utvid = request.args.get("utvid") == "1"
    rader = _sporring(
        f"SELECT p_inntekt, p_formue, p_skatt, navn_sok, {PERSON_FELT} FROM vg WHERE aar = ? AND kommune = ?",
        (aar, kode),
    )
    if rader is None:
        return _status_svar(_db_status())
    _legg_til_utbytteskatt(rader, aar)
    svar = {"kode": kode, "navn": _kommunenavn(kode), "aar": aar}
    if utvid:
        utvidet = _utvidet_inntektsliste(kode, aar, rader)
        if utvidet is None:
            return _status_svar(_db_status())
        svar["utvidet"], svar["utvidet_info"] = utvidet
    for r in rader:
        r.pop("navn_sok", None)
    lister = {}
    for liste in ("inntekt", "formue", "skatt"):
        p = f"p_{liste}"
        paa = sorted((r for r in rader if r[p] is not None), key=lambda r: r[p])
        lister[liste] = [{"plass": r[p], **r} for r in paa]
    if aar==2025:
        enrich25([r for group in lister.values() for r in group]+svar.get("utvidet",[]),_sporring,level=request.args.get('nivaa25',0,type=int))
    svar["lister"] = lister
    return jsonify(svar)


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
    _legg_til_utbytteskatt(rader, aar)
    if aar==2025:
        for r in rader:r["postnummer"]=pnr
        enrich25(rader,_sporring,level=request.args.get('nivaa25',0,type=int))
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
    return jsonify({"treff": treff, "yrker": _yrketreff_2025(deler)})


_MAKS_STEDER = 8


def _stedsrang(sok: str, kode: str, *navn: str) -> int | None:
    """Lavere er bedre. None = ikke treff."""
    if sok == kode:
        return 0
    if sok.isdigit() and kode.startswith(sok):
        return 1
    beste = None
    for n in navn:
        n = navn_sok(n)
        if not n:
            continue
        if n == sok:
            r = 2
        elif n.startswith(sok) or any(d.startswith(sok) for d in re.split(r"[\s\-/]+", n)):
            r = 3
        elif sok in n:
            r = 4
        else:
            continue
        beste = r if beste is None else min(beste, r)
    return beste


@skatt_bp.route("/api/steder")
def api_steder():
    """Søk på kommune (navn eller nummer) og postnummer (nummer eller poststed).

    Bruker bare de offentlige aggregatene, så søket virker uten persondatabasen.
    """
    sok = navn_sok(request.args.get("q", ""))[:60]
    if len(sok) < 2:
        return jsonify({"kommuner": [], "postnr": []})
    kommuner = []
    for kode, m in _aggregat("kommune")["kommuner"].items():
        r = _stedsrang(sok, kode, m.get("navn") or "")
        if r is not None:
            kommuner.append((r, -(m.get("innbyggere") or 0), kode, m))
    kommuner.sort()

    pagg = _aggregat("postnr")
    med_data = set().union(*(set(d) for d in pagg["data"].values()))
    postnr = []
    for pnr, m in pagg["postnr"].items():
        r = _stedsrang(sok, pnr, m.get("poststed") or "")
        if r is not None:
            postnr.append((r, pnr, m))
    postnr.sort()

    return jsonify({
        "kommuner": [
            {"kode": k, "navn": m.get("navn"), "innbyggere": m.get("innbyggere")}
            for _, _, k, m in kommuner[:_MAKS_STEDER]
        ],
        "postnr": [
            {"kode": p, "poststed": m.get("poststed"), "kommune": m.get("kommune"),
             "kommunenavn": _kommunenavn(m.get("kommune")), "har_data": p in med_data}
            for _, p, m in postnr[:_MAKS_STEDER]
        ],
    })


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
    _legg_til_utbytteskatt(vg_rader)
    _legg_til_utbytteskatt(ba_rader)
    enrich25(vg_rader+ba_rader,_sporring,level=request.args.get('nivaa25',0,type=int))
    for r in vg_rader:
        r["kommunenavn"] = _kommunenavn(r["kommune"])
    for r in ba_rader:
        r["poststed"] = _poststed(r["postnummer"])
    navn = (vg_rader or ba_rader or [{}])[-1].get("navn")
    return jsonify({"navn": navn, "fodselsaar": fodselsaar, "vg": vg_rader, "ba": ba_rader, "yrker": _yrkedata_2025(nokkel, fodselsaar)})


_PERIODE_SORTERING = {
    "sum_inntekt", "sum_skatt", "sum_lonn", "sum_finans",
    "snitt_inntekt", "snitt_skatt", "snitt_formue", "maks_formue", "antall_aar",
}
_PERIODE_MAKS = 200


@skatt_bp.route("/api/periode/<niva>/<kode>")
def api_periode(niva: str, kode: str):
    """Summer og snitt per person over en periode for én kommune eller ett postnummer.

    snitt=liste: delt på antall år personen er på listene (kan blåse opp tallene,
    siden år under listegrensen faller bort). snitt=periode: delt på alle år i
    perioden, der år utenfor listene teller som 0 (gir et nedre anslag).
    """
    if niva not in ("kommune", "postnr") or not _KODE.match(kode):
        abort(400)
    try:
        fra = int(request.args.get("fra", 2012))
        til = int(request.args.get("til", 2025))
    except ValueError:
        abort(400)
    if til < fra:
        fra, til = til, fra
    snitt = request.args.get("snitt", "liste")
    if snitt not in ("liste", "periode"):
        abort(400)
    sorter = request.args.get("sorter", "sum_inntekt")
    if sorter not in _PERIODE_SORTERING:
        abort(400)

    tabell, felt = ("vg", "kommune") if niva == "kommune" else ("ba", "postnummer")
    rader = _sporring(
        "SELECT navn_sok, fodselsaar, MAX(navn) AS navn, COUNT(*) AS antall_aar, "
        "MIN(aar) AS forste_aar, MAX(aar) AS siste_aar, SUM(inntekt) AS sum_inntekt, "
        "SUM(skatt) AS sum_skatt, SUM(formue) AS sum_formue, MAX(formue) AS maks_formue, "
        "SUM(personinntekt_est) AS sum_lonn, SUM(finansinntekt_est) AS sum_finans "
        f"FROM {tabell} WHERE {felt} = ? AND aar BETWEEN ? AND ? "
        "GROUP BY navn_sok, fodselsaar",
        (kode, fra, til),
    )
    if rader is None:
        return _status_svar(_db_status())

    # Antall år med data for området i perioden (ikke alle år finnes for postnummer).
    aar_med_data = _sporring(
        f"SELECT COUNT(DISTINCT aar) AS n FROM {tabell} WHERE {felt} = ? AND aar BETWEEN ? AND ?",
        (kode, fra, til),
    ) or [{"n": 0}]
    periode_aar = int(aar_med_data[0]["n"] or 0) or 1

    for r in rader:
        for k in ("sum_inntekt", "sum_skatt", "sum_formue", "maks_formue", "sum_lonn", "sum_finans"):
            r[k] = int(r[k] or 0)
        deler = r["antall_aar"] if snitt == "liste" else periode_aar
        r["snitt_inntekt"] = round(r["sum_inntekt"] / deler)
        r["snitt_skatt"] = round(r["sum_skatt"] / deler)
        # Formue er en beholdning: snitt over årene personen er på listene uansett.
        r["snitt_formue"] = round(r["sum_formue"] / r["antall_aar"])
        r.pop("sum_formue", None)
    rader.sort(key=lambda r: r[sorter], reverse=True)
    for i, r in enumerate(rader[:_PERIODE_MAKS], start=1):
        r["plass"] = i
    navn = _kommunenavn(kode) if niva == "kommune" else _poststed(kode)
    return jsonify({
        "kode": kode, "navn": navn, "fra": fra, "til": til, "snitt": snitt, "sorter": sorter,
        "aar_med_data": periode_aar, "antall_personer": len(rader), "personer": rader[:_PERIODE_MAKS],
    })

from personanalyse import register as register_personanalyse
register_personanalyse(skatt_bp, _sporring)

from personanalyse_eier import register_owners
register_owners(skatt_bp)

def _yrkedata_2025(nokkel, fodselsaar):
    try:
        rader = _sporring("SELECT detaljer FROM skatt.yrke_profiler_2025 WHERE status='treff' AND navn_sok=? AND fodselsaar=?", (nokkel, fodselsaar))
        extra=_sporring("SELECT DISTINCT aar,yrke,firma,kilder FROM skatt.yrke_parti2 WHERE koblet AND navn_sok=? AND fodselsaar=? ORDER BY aar DESC",(nokkel,fodselsaar)) or []
        base=[str(t)+" (2025)" for t in rader[0]['detaljer']] if rader else []
        return base+[" · ".join(str(x) for x in [r["yrke"],r["firma"],r["kilder"],r["aar"]] if x) for r in extra]
    except Exception as exc:
        from flask import current_app
        current_app.logger.warning("Yrkesoppslag feilet (%s)",type(exc).__name__)
        return []

def _yrketreff_2025(deler):
    ordliste=[''.join(c for c in s if c.isalnum() or c in "-.'") for s in deler]
    if sum(len(s) for s in ordliste)<3:
        return []
    vilkar=" AND ".join("navn_sok LIKE ?" for s in ordliste)
    try:
        return _sporring("SELECT navn,fodselsaar,detaljer,status,inntekt,formue,skatt,aar FROM (SELECT id,navn_sok,navn,fodselsaar,detaljer,status,inntekt,formue,skatt,aar FROM skatt.yrke_profiler_2025 WHERE status<>'treff' UNION ALL SELECT id,navn_sok,navn,fodselsaar,jsonb_build_array(concat_ws(' · ',yrke,firma,kommune,kilder)),CASE WHEN avvik THEN 'kilderad' ELSE 'tillegg' END,inntekt,formue,skatt,aar FROM skatt.yrke_parti2 WHERE NOT koblet) samlet WHERE "+vilkar+" ORDER BY (navn_sok=?) DESC,navn_sok,fodselsaar,aar DESC,id LIMIT 20",
            ['%'+s+'%' for s in ordliste]+[' '.join(ordliste)]) or []
    except Exception as exc:
        from flask import current_app
        current_app.logger.warning("Yrkesdata utilgjengelig (%s)",type(exc).__name__)
        return None



def _yrke_eierdata(rows,job):
    import sqlite3
    import time
    from contextlib import closing
    from eiertall import DB,norm
    for r in rows:
        r.update(dict.fromkeys(('profit','sales','ebit','value','gain','combined','scenario')))
        r['coverage']='Kildeavvik' if r['avvik'] else ('Uten fødselsår' if not r['fodselsaar'] else 'Ikke koblet')
    try:
        stamp=time.strftime('%d.%m.%Y %H:%M',time.localtime(DB.stat().st_mtime))
        with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True,timeout=2)) as db:
            db.row_factory=sqlite3.Row
            eligible=[r for r in rows if r['fodselsaar'] and not r['avvik']]
            for i in range(0,len(eligible),200):
                batch=eligible[i:i+200]
                params=[x for r in batch for x in (norm(r['navn']),r['fodselsaar'])]
                sql='SELECT * FROM resultat WHERE (n,b) IN (VALUES '+','.join(['(?,?)']*len(batch))+')'
                owners={(v['n'],v['b']):v for v in db.execute(sql,params)}
                for r in batch:
                    v=owners.get((norm(r['navn']),r['fodselsaar']))
                    if v is None or job not in v['job'].split(', '):
                        continue
                    if (v['income'],v['wealth'])!=(r['inntekt'],r['formue']):
                        r['coverage']='Ulike skattetall'
                        continue
                    for k in ('profit','sales','ebit','value','gain','combined','scenario','coverage'):
                        r[k]=v[k]
        return stamp
    except (OSError,sqlite3.Error):
        abort(503)

@skatt_bp.route('/api/yrkesliste',methods=['GET','POST'])
def yrkesliste_2025():
    import statistics
    if request.method=='GET':
        rows=_sporring("SELECT yrke,count(*) antall FROM skatt.yrker_med_aar GROUP BY yrke ORDER BY lower(yrke)")
        if rows is None:
            abort(503)
        answer=jsonify(yrker=rows)
    else:
        q=request.get_json()
        if not isinstance(q,dict) or any(not isinstance(q.get(k,''),str) or len(q.get(k,''))>120 for k in ('yrke','filter','sort')):
            abort(400)
        mode=q.get('mode','skatt')
        if mode not in ('skatt','resultat','verdi','sum25'):
            abort(400)
        key=q.get('sort','inntekt')
        page=q.get('page',0)
        if type(page)!=int or page<0 or key not in ('navn','firma','fodselsaar','inntekt','formue','skatt','profit','sales','ebit','value','gain','combined','scenario','avg3','gain3','value3','scenario3','sum25','lonn25','andel25'):
            abort(400)
        rows=_sporring('SELECT id,navn,fodselsaar,inntekt,formue,skatt,aar,coalesce(firma,kommune) AS firma,kommune,rolle,kilder,koblet,avvik FROM skatt.yrker_med_aar WHERE yrke=? ORDER BY navn_sok,id',(q.get('yrke',''),))
        if rows is None:
            abort(503)
        words=q.get('filter','').casefold().split()
        if words:
            def match(r):
                label=' '.join(str(r[k] or '') for k in ('navn','firma','kommune','rolle','kilder','fodselsaar')).casefold()
                return all(w in label for w in words)
            rows=[r for r in rows if match(r)]
        total_before=len(rows)
        stamp=None
        if (key in ('sum25','lonn25','andel25') and mode!='sum25'
            or mode=='sum25' and key not in ('navn','fodselsaar','firma','sum25','lonn25','andel25')):
            abort(400)
        if mode=='sum25':
            enrich25(rows,_sporring,occupation=True,level=q.get('level',0),missing_job=q.get('yrke') if q.get('withoutYear') is True else None)
            if q.get('only') is True:
                rows=[r for r in rows if r['sum25'] is not None]
        elif mode!='skatt':
            from yrkeaar import enrich
            stamp=enrich(rows) if rows else None
            primary='profit' if mode=='resultat' else 'value'
            if q.get('only') is True:
                rows=[r for r in rows if r[primary] is not None]
        elif key not in ('navn','firma','fodselsaar','inntekt','formue','skatt'):
            abort(400)
        def sortkey(r):
            return r[key].casefold() if isinstance(r[key],str) else r[key]
        known=[r for r in rows if r[key] is not None]
        known.sort(key=sortkey,reverse=q.get('desc',True) is True)
        ordered=known+[r for r in rows if r[key] is None]
        stats={}
        counts={}
        fields=dict(sum25=('sum25','lonn25','andel25'),skatt=('inntekt','formue','skatt'),resultat=('inntekt','profit','combined'),verdi=('formue','value','scenario'))
        for k in fields[mode]:
            vals=[r[k] for r in rows if r[k] is not None]
            counts[k]=len(vals)
            stats[k]=statistics.median(vals) if vals else None
        page=min(page,max(0,(len(rows)-1)//50))
        answer=jsonify(stamp=stamp,counts=counts,before=total_before,total=len(rows),page=page,stats=stats,rows=ordered[page*50:page*50+50])
    answer.headers['Cache-Control']='private, no-store'
    return answer



from eiertall import register as register_eiertall
register_eiertall(skatt_bp)

from norges_eiere_2025 import register as register_norges_eiere_2025
register_norges_eiere_2025(skatt_bp)

from skattesum import enrich25
