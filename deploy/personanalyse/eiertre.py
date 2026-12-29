"""Les direkte eide norske selskaper, ett nivå av gangen (ingen dataskriving)."""
from contextlib import closing
from pathlib import Path
import math
import re
import sqlite3

from verdimodell import eierandel

ORG = re.compile(r"^[0-9]{9}$")
PAGE_SIZE = 100


def gyldig(q):
    return (isinstance(q, dict)
            and isinstance(q.get("org"), str) and ORG.fullmatch(q["org"])
            and type(q.get("year")) is int and 1900 <= q["year"] <= 2100
            and isinstance(q.get("after", ""), str)
            and (q.get("after", "") == "" or ORG.fullmatch(q["after"])))


def direkte(conn, org, year, after=""):
    """Grupper alle aksjeklasser før paginering; aldri summer ukjente nevnere."""
    from psycopg import sql
    from aksjonaer_routes import _load_table_columns, SHAREHOLDER_TABLE, _qualified_table
    conn.read_only = True
    conn.execute("SET LOCAL statement_timeout='8s'")
    schema, cols = _load_table_columns(conn, SHAREHOLDER_TABLE)

    def col(*names, optional=False):
        k = next((n for n in names if n in cols), None)
        if k is None and not optional:
            raise ValueError("Mangler felt i aksjonærregisteret")
        return sql.Identifier(k) if k else sql.SQL("NULL")

    y = sql.SQL("aar::int") if "aar" in cols else sql.SQL("extract(year from snapshot_date::date)::int")
    stmt = sql.SQL("""
        SELECT orgnr::text, max({title}::text), count(*), max({owned}), max({total})
        FROM {table}
        WHERE {owner}::text=%s AND {year}=%s
          AND orgnr::text ~ '^[0-9]{{9}}$' AND orgnr::text>%s
        GROUP BY orgnr::text ORDER BY orgnr::text LIMIT %s
    """).format(title=col("selskap", "company_name", optional=True),
                owned=col("shares_count", "shares_owned"),
                total=col("company_shares_count", "company_total_shares"),
                owner=col("shareholder_identifier", "fodselsaar_orgnr", "shareholder_birth_year_or_orgnr"),
                year=y, table=_qualified_table(schema, SHAREHOLDER_TABLE))
    rows = conn.execute(stmt, (org, year, after, PAGE_SIZE + 1)).fetchall()
    return rows


def metadata(conn, orgs):
    """Næringskode kan mangle i aksjonærdatabasen; lokal regnskapskopi er reserve."""
    if not orgs:
        return {}
    try:
        with conn.transaction():
            if not conn.execute("SELECT to_regclass('public.entity')").fetchone()[0]:
                return {}
            rows = conn.execute("""
                SELECT e.orgnr::text, e.naeringskode::text,
                    coalesce(to_jsonb(e)->>'naeringskode_beskrivelse',
                             to_jsonb(e)->>'naeringstekst', to_jsonb(e)->>'naering')
                FROM public.entity e WHERE e.orgnr::text=ANY(%s)
            """, (orgs,)).fetchall()
            return {o: (k, t) for o, k, t in rows}
    except Exception:
        return {}


def snapshot(orgs, year, accounts_path=None, model_path=None):
    """Bruk eksisterende lokale, årsmatchede kopier, uten å starte importjobber."""
    from personanalyse import DB as ACCOUNT_DB
    accounts_path = Path(accounts_path or ACCOUNT_DB)
    if model_path is None:
        from eiertall import DB as MODEL_DB
        model_path = MODEL_DB
    model_path = Path(model_path)
    out = {}
    if not orgs:
        return out
    placeholders = ",".join("?" for _ in orgs)
    if accounts_path.exists():
        try:
            with closing(sqlite3.connect(accounts_path.resolve().as_uri() + "?mode=ro", uri=True)) as c:
                rows = c.execute(
                    f"SELECT org, max(equity), max(industry) FROM a WHERE org IN ({placeholders}) AND y=? "
                    "GROUP BY org HAVING count(*)=1", (*orgs, year)).fetchall()
                for org, equity, industry in rows:
                    out[org] = dict(industry=industry, equity=equity)
        except sqlite3.Error:
            pass
    # eiertall-snapshot har ett fast eierår, ikke en historisk serie.
    if year == 2025 and model_path.exists():
        try:
            with closing(sqlite3.connect(model_path.resolve().as_uri() + "?mode=ro", uri=True)) as c:
                rows = c.execute(
                    f"SELECT org,verdi,metode,eide_mangler FROM selskap WHERE org IN ({placeholders})", orgs).fetchall()
                for org, value, method, missing in rows:
                    out.setdefault(org, {}).update(value=value, method=method, missing=missing)
        except sqlite3.Error:
            pass
    return out


def svar(rows, meta, values):
    children = []
    for org, name, count, owned, total in rows[:PAGE_SIZE]:
        share = eierandel([(owned, total)]) if count == 1 else None
        # Verdier er for hele selskapet. Personens andel beregnes i nettleseren langs stien.
        v = values.get(org, {})
        industry, industry_name = meta.get(org, (None, None))
        val = v.get("value")
        mode = "modell" if val is not None else None
        if mode is None and v.get("equity") is not None:
            val, mode = max(0, v["equity"]), "bokfort_ek"
        if val is not None and not math.isfinite(val):
            val, mode = None, None
        children.append(dict(org=org, title=name or org, share=share,
                             industry=industry or v.get("industry"), industry_name=industry_name,
                             value=val, value_source=mode, model_method=v.get("method"),
                             model_missing=v.get("missing")))
    return dict(children=children, next=children[-1]["org"] if len(rows) > PAGE_SIZE else None)


def register(bp, loader=None):
    from flask import jsonify, request, abort, current_app

    @bp.post("/api/eiertre")
    def eiertre():
        if not request.is_json:
            abort(415)
        q = request.get_json(silent=True)
        if not gyldig(q):
            abort(400)
        try:
            if loader is not None:
                result = loader(q["org"], q["year"], q.get("after", ""))
            else:
                from aksjonaer_routes import connect_db
                with connect_db() as conn:
                    rows = direkte(conn, q["org"], q["year"], q.get("after", ""))
                    orgs = [x[0] for x in rows[:PAGE_SIZE]]
                    meta = metadata(conn, orgs)
                result = svar(rows, meta, snapshot(orgs, q["year"]))
        except Exception as exc:
            current_app.logger.warning("Eiertre utilgjengelig (%s)", type(exc).__name__)
            result = dict(error="Kunne ikke hente eide selskaper. Prøv igjen.")
        answer = jsonify(result)
        answer.headers["Cache-Control"] = "private, no-store"
        if "error" in result:
            answer.status_code = 503
        return answer
