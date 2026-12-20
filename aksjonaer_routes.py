# -*- coding: utf-8 -*-

from __future__ import annotations

import os
import re

import boto3
import psycopg
from psycopg import sql
from flask import Blueprint, render_template, request


aksjonaer_bp = Blueprint("aksjonaer", __name__)
SHAREHOLDER_TABLE = "shareholder_orgnr_import"


# ---------------------------------------------------------------------------
# Generelle helpers
# ---------------------------------------------------------------------------
def _find_first_column(columns: set[str], candidates: list[str]) -> str | None:
    for candidate in candidates:
        if candidate in columns:
            return candidate
    return None


def _qualified_column(column_name: str | None, fallback_literal: str = "NULL") -> sql.Composable:
    if not column_name:
        return sql.SQL(fallback_literal)
    return sql.Identifier(column_name)


def _qualified_table(table_schema: str | None, table_name: str) -> sql.Composable:
    if table_schema:
        return sql.SQL("{}.{}").format(sql.Identifier(table_schema), sql.Identifier(table_name))
    return sql.Identifier(table_name)


def _load_table_columns(conn: psycopg.Connection, table_name: str) -> tuple[str | None, set[str]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_schema, column_name
            FROM information_schema.columns
            WHERE table_name = %s
              AND table_schema NOT IN ('information_schema', 'pg_catalog')
            ORDER BY CASE WHEN table_schema = 'public' THEN 0 ELSE 1 END, table_schema
            """,
            (table_name,),
        )
        rows = cur.fetchall()
        if not rows:
            return None, set()

        selected_schema = rows[0][0]
        selected_columns = {row[1] for row in rows if row[0] == selected_schema}
        return selected_schema, selected_columns


def _normalize_orgnr(value: object) -> str:
    return "".join(ch for ch in str(value or "") if ch.isdigit())


# ---------------------------------------------------------------------------
# Fritekst-/tokensøk
# ---------------------------------------------------------------------------
def _normalize_search_text(value: str) -> str:
    return (
        str(value or "")
        .lower()
        .replace("æ", "ae")
        .replace("ø", "o")
        .replace("å", "a")
    )


def _search_tokens(value: str) -> list[str]:
    normalized = _normalize_search_text(value)
    return re.findall(r"[0-9a-z]+", normalized)[:8]


def _normalized_column(column_name: str) -> sql.Composable:
    return sql.SQL(
        "replace(replace(replace(lower({column}), 'æ', 'ae'), 'ø', 'o'), 'å', 'a')"
    ).format(column=sql.Identifier(column_name))


def _build_token_search_where(column_name: str, tokens: list[str]) -> tuple[sql.Composable, list[str]]:
    """
    Bygger:
      normalized_column LIKE %token1%
      AND normalized_column LIKE %token2%

    Eksempel:
      q = "julie næss"
      tokens = ["julie", "naess"]
      matcher "JULIE HELENE HALSE NÆSS"
    """
    if not tokens:
        return sql.SQL("{column} ILIKE %s").format(column=sql.Identifier(column_name)), ["%%"]

    column_expr = _normalized_column(column_name)
    conditions = [
        sql.SQL("{column_expr} LIKE %s").format(column_expr=column_expr)
        for _ in tokens
    ]
    params = [f"%{token}%" for token in tokens]
    return sql.SQL(" AND ").join(conditions), params


def _build_company_filter_where(
    company_col: str,
    orgnr_col: str | None,
    value: str,
) -> tuple[sql.Composable, list[str]]:
    """
    Brukes når en person er valgt og man vil filtrere beholdningen på selskap.

    Eksempel:
      company_filter=ecocar
      company_filter=912078957
    """
    tokens = _search_tokens(value)
    company_where, company_params = _build_token_search_where(company_col, tokens)

    if orgnr_col:
        return (
            sql.SQL("(({company_where}) OR COALESCE({orgnr}::text, '') ILIKE %s)").format(
                company_where=company_where,
                orgnr=sql.Identifier(orgnr_col),
            ),
            [*company_params, f"%{value}%"],
        )

    return company_where, company_params


# ---------------------------------------------------------------------------
# DB-tilkoblinger
# ---------------------------------------------------------------------------
def connect_db() -> psycopg.Connection:
    """
    Bruker IAM-token hvis DB_IAM_AUTH=1.
    Ellers bruker den SHAREHOLDER_DATABASE_URL, med DATABASE_URL som fallback.
    """
    if os.getenv("DB_IAM_AUTH", "").lower() in ("1", "true", "yes"):
        host = os.environ["DBHOST"]
        port = int(os.getenv("DBPORT", "5432"))
        dbname = os.getenv("DBNAME", "postgres")
        user = os.getenv("DBUSER", "postgres")
        region = os.getenv("AWS_REGION") or os.getenv("REGION", "eu-north-1")

        token = boto3.client("rds", region_name=region).generate_db_auth_token(
            DBHostname=host,
            Port=port,
            DBUsername=user,
        )

        return psycopg.connect(
            host=host,
            port=port,
            dbname=dbname,
            user=user,
            password=token,
            sslmode="require",
        )

    database_url = os.getenv("SHAREHOLDER_DATABASE_URL") or os.getenv("DATABASE_URL")
    if not database_url:
        raise RuntimeError(
            "SHAREHOLDER_DATABASE_URL/DATABASE_URL mangler, "
            "eller sett DB_IAM_AUTH=1 med DBHOST/DBUSER."
        )

    return psycopg.connect(database_url)


def _connect_regnskap_db(debug_info: dict[str, object] | None = None) -> psycopg.Connection | None:
    """
    Fallback-tilkobling til regnskapsdatabasen hvis regnskap_siste ikke finnes
    i samme DB-tilkobling som aksjonærdata.
    """
    direct_url = (
        os.getenv("REGNSKAP_DATABASE_URL")
        or os.getenv("DATABASE_URL_REGNSKAP")
        or ""
    ).strip()

    if direct_url:
        if debug_info is not None:
            debug_info["internal_regnskap_connection"] = "direct_url"
        try:
            return psycopg.connect(direct_url)
        except Exception as exc:
            if debug_info is not None:
                debug_info["internal_regnskap_error"] = f"direct_url_connect_failed: {exc}"
            return None

    host = (os.getenv("RDS_HOST") or "").strip()
    if not host:
        if debug_info is not None:
            debug_info["internal_regnskap_connection"] = (
                "missing REGNSKAP_DATABASE_URL/DATABASE_URL_REGNSKAP/RDS_HOST"
            )
            debug_info["internal_regnskap_how_to_fix"] = (
                "Sett REGNSKAP_DATABASE_URL eller DATABASE_URL_REGNSKAP på web-appen, "
                "evt. RDS_HOST/RDS_PORT/RDS_DB/RDS_USER + AWS_REGION for IAM."
            )
        return None

    port = int((os.getenv("RDS_PORT") or "5432").strip())
    dbname = (os.getenv("RDS_DB") or "postgres").strip()
    user = (os.getenv("RDS_USER") or "postgres").strip()
    region = (os.getenv("AWS_REGION") or os.getenv("REGION") or "eu-north-1").strip()

    if debug_info is not None:
        debug_info["internal_regnskap_connection"] = "rds_iam"
        debug_info["internal_regnskap_host"] = host
        debug_info["internal_regnskap_db"] = dbname
        debug_info["internal_regnskap_user"] = user
        debug_info["internal_regnskap_region"] = region

    try:
        token = boto3.client("rds", region_name=region).generate_db_auth_token(
            DBHostname=host,
            Port=port,
            DBUsername=user,
        )
        return psycopg.connect(
            host=host,
            port=port,
            dbname=dbname,
            user=user,
            password=token,
            sslmode="require",
        )
    except Exception as exc:
        if debug_info is not None:
            debug_info["internal_regnskap_error"] = f"rds_iam_connect_failed: {exc}"
        return None


# ---------------------------------------------------------------------------
# Regnskapsoppslag
# ---------------------------------------------------------------------------
def _fetch_regnskap_batch_from_conn(
    conn: psycopg.Connection,
    orgnrs_norm: list[str],
    debug_info: dict[str, object] | None = None,
) -> dict[str, dict[str, object]]:
    """
    Prøver å hente regnskap_siste fra samme DB-tilkobling som aksjonærdata.
    RASK variant: bruker WHERE orgnr = ANY(%s), slik at pkey-indeksen brukes.
    """
    if not orgnrs_norm:
        return {}

    regnskap_schema, regnskap_columns = _load_table_columns(conn, "regnskap_siste")

    if debug_info is not None:
        debug_info["regnskap_schema"] = regnskap_schema
        debug_info["regnskap_columns"] = sorted(regnskap_columns)

    regnskap_orgnr_col = _find_first_column(regnskap_columns, ["orgnr"])
    regnskap_profit_col = _find_first_column(
        regnskap_columns,
        ["aarsresultat", "net_profit", "resultat_etter_skatt"],
    )
    regnskap_equity_col = _find_first_column(
        regnskap_columns,
        ["sum_egenkapital", "equity", "egenkapital"],
    )

    if not regnskap_columns or not regnskap_orgnr_col or not (regnskap_profit_col or regnskap_equity_col):
        if debug_info is not None:
            debug_info["regnskap_lookup_status"] = (
                "Ingen regnskapstabell/kolonner tilgjengelig i denne DB-tilkoblingen."
            )
        return {}

    regnskap_table_ref = _qualified_table(regnskap_schema, "regnskap_siste")

    regnskap_query = sql.SQL(
        """
        SELECT
            {orgnr}::text AS orgnr,
            {orgnr}::text AS orgnr_norm,
            pg_typeof({orgnr})::text AS orgnr_type,
            {profit} AS aarsresultat,
            {equity} AS sum_egenkapital
        FROM {table}
        WHERE {orgnr} = ANY(%s)
        """
    ).format(
        orgnr=sql.Identifier(regnskap_orgnr_col),
        profit=_qualified_column(regnskap_profit_col),
        equity=_qualified_column(regnskap_equity_col),
        table=regnskap_table_ref,
    )

    with conn.cursor() as cur:
        cur.execute(regnskap_query, (orgnrs_norm,))
        mapped = {
            str(orgnr_norm): {
                "orgnr_raw": orgnr,
                "orgnr_type": orgnr_type,
                "aarsresultat": aarsresultat,
                "sum_egenkapital": sum_egenkapital,
            }
            for orgnr, orgnr_norm, orgnr_type, aarsresultat, sum_egenkapital in cur.fetchall()
        }

    if debug_info is not None:
        debug_info["regnskap_db_hits"] = len(mapped)

    return mapped


def _fetch_regnskap_batch_from_internal_db(
    orgnrs_norm: list[str],
    debug_info: dict[str, object] | None = None,
) -> dict[str, dict[str, object]]:
    """
    Fallback hvis aksjonær-DB ikke har regnskap_siste.

    Først prøver vi Fastapi_Backend.fetch_all, siden den allerede har fungerende
    RDS/IAM-oppsett i appen. Hvis det feiler, prøver vi egen psycopg-tilkobling.
    Også her brukes direkte orgnr-oppslag, ikke regexp_replace.
    """
    if not orgnrs_norm:
        if debug_info is not None:
            debug_info["internal_regnskap_status"] = "no_orgnrs"
        return {}

    if debug_info is not None:
        debug_info["internal_regnskap_requested_orgnrs"] = orgnrs_norm
        debug_info["internal_regnskap_requested_count"] = len(orgnrs_norm)

    try:
        from Fastapi_Backend import fetch_all as _fb_fetch_all

        rows = _fb_fetch_all(
            """
            SELECT
                orgnr::text AS orgnr,
                orgnr::text AS orgnr_norm,
                aarsresultat,
                sum_egenkapital
            FROM regnskap_siste
            WHERE orgnr = ANY(%s)
            """,
            [list(orgnrs_norm)],
        )

        mapped = {
            str(row["orgnr_norm"]): {
                "orgnr_raw": row["orgnr"],
                "orgnr_type": "fastapi_backend_db",
                "aarsresultat": row.get("aarsresultat"),
                "sum_egenkapital": row.get("sum_egenkapital"),
            }
            for row in rows
        }

        if debug_info is not None:
            debug_info["internal_regnskap_status"] = "ok"
            debug_info["internal_regnskap_connection"] = "fastapi_backend"
            debug_info["internal_regnskap_rows"] = len(mapped)

        return mapped

    except Exception as exc:
        if debug_info is not None:
            debug_info["internal_regnskap_fastapi_error"] = str(exc)

    conn = _connect_regnskap_db(debug_info=debug_info)
    if not conn:
        if debug_info is not None and "internal_regnskap_status" not in debug_info:
            debug_info["internal_regnskap_status"] = "no_connection"
        return {}

    try:
        schema, cols = _load_table_columns(conn, "regnskap_siste")

        if debug_info is not None:
            debug_info["internal_regnskap_schema"] = schema
            debug_info["internal_regnskap_columns"] = sorted(cols)

        orgnr_col = _find_first_column(cols, ["orgnr"])
        profit_col = _find_first_column(cols, ["aarsresultat", "net_profit", "resultat_etter_skatt"])
        equity_col = _find_first_column(cols, ["sum_egenkapital", "equity", "egenkapital"])

        if not schema or not orgnr_col or not (profit_col or equity_col):
            if debug_info is not None:
                debug_info["internal_regnskap_status"] = "missing_table_or_columns"
            return {}

        table_ref = _qualified_table(schema, "regnskap_siste")

        query = sql.SQL(
            """
            SELECT
                {orgnr}::text AS orgnr,
                {orgnr}::text AS orgnr_norm,
                {profit} AS aarsresultat,
                {equity} AS sum_egenkapital
            FROM {table}
            WHERE {orgnr} = ANY(%s)
            """
        ).format(
            orgnr=sql.Identifier(orgnr_col),
            profit=_qualified_column(profit_col),
            equity=_qualified_column(equity_col),
            table=table_ref,
        )

        with conn.cursor() as cur:
            cur.execute(query, (orgnrs_norm,))
            mapped = {
                str(orgnr_norm): {
                    "orgnr_raw": orgnr,
                    "orgnr_type": "internal_regnskap_db",
                    "aarsresultat": aarsresultat,
                    "sum_egenkapital": sum_egenkapital,
                }
                for orgnr, orgnr_norm, aarsresultat, sum_egenkapital in cur.fetchall()
            }

        if debug_info is not None:
            debug_info["internal_regnskap_status"] = "ok"
            debug_info["internal_regnskap_rows"] = len(mapped)

        return mapped

    except Exception as exc:
        if debug_info is not None:
            debug_info["internal_regnskap_status"] = f"query_failed: {exc}"
        return {}

    finally:
        conn.close()


def _apply_regnskap_to_rows(
    rows: list[dict[str, object]],
    regnskap_map: dict[str, dict[str, object]],
) -> dict[str, object]:
    total_profit_share = 0.0
    total_equity_share = 0.0
    profit_count = 0
    equity_count = 0

    for row in rows:
        org = _normalize_orgnr(row.get("orgnr"))
        regnskap = regnskap_map.get(org) if org else None
        ownership_pct = row.get("ownership_pct")

        owner_profit_share = None
        owner_equity_share = None

        if regnskap and ownership_pct is not None:
            fraction = float(ownership_pct) / 100.0

            if regnskap.get("aarsresultat") is not None:
                owner_profit_share = float(regnskap["aarsresultat"]) * fraction
                total_profit_share += owner_profit_share
                profit_count += 1

            if regnskap.get("sum_egenkapital") is not None:
                owner_equity_share = float(regnskap["sum_egenkapital"]) * fraction
                total_equity_share += owner_equity_share
                equity_count += 1

        row["owner_profit_share"] = owner_profit_share
        row["owner_equity_share"] = owner_equity_share
        row["company_aarsresultat"] = regnskap.get("aarsresultat") if regnskap else None
        row["company_sum_egenkapital"] = regnskap.get("sum_egenkapital") if regnskap else None
        row["regnskap_orgnr_raw"] = regnskap.get("orgnr_raw") if regnskap else None
        row["regnskap_orgnr_norm"] = org if regnskap else None
        row["regnskap_orgnr_type"] = regnskap.get("orgnr_type") if regnskap else None

    return {
        "sum_owner_profit_share": total_profit_share if profit_count else None,
        "sum_owner_equity_share": total_equity_share if equity_count else None,
        "companies_with_profit_data": profit_count,
        "companies_with_equity_data": equity_count,
        "companies_total": len(rows),
    }


# ---------------------------------------------------------------------------
# Route
# ---------------------------------------------------------------------------
def _text_expr(column_name: str | None) -> sql.Composable:
    """Trimmet tekst uten NULL, slik at ' ', '' og NULL behandles likt på tvers av år."""
    if not column_name:
        return sql.SQL("''")
    return sql.SQL("btrim(COALESCE({c}::text, ''))").format(c=sql.Identifier(column_name))


def _load_year_range(cur, table_ref: sql.Composable, aar_col: str | None) -> list[int]:
    if not aar_col:
        return []
    cur.execute(
        sql.SQL("SELECT MIN({a}), MAX({a}) FROM {t}").format(a=sql.Identifier(aar_col), t=table_ref)
    )
    lo, hi = cur.fetchone()
    if lo is None or hi is None:
        return []
    return list(range(int(hi), int(lo) - 1, -1))


def _add(total, value, present: bool = False):
    """Summerer og lar None stå hvis det ikke finnes noen verdi."""
    if value is None:
        return 0 if (present and total is None) else total
    return (total or 0) + value


def _change_status(current, previous) -> str:
    if previous is None and current is not None:
        return "Ny"
    if current is None and previous is not None:
        return "Ute"
    if current is None:
        return ""
    if current > previous:
        return "Økt"
    if current < previous:
        return "Redusert"
    return "Uendret"


def _merge_years(
    raw_rows: list[dict[str, object]],
    key_fields: tuple[str, ...],
    selected_year: int | None,
    previous_year: int | None,
) -> list[dict[str, object]]:
    """
    Slår sammen rader for valgt år og året før til én rad per nøkkel med
    beholdning i begge år og endring. Uten årskolonne returneres radene som før.
    """
    if selected_year is None:
        return raw_rows

    merged: dict[tuple, dict[str, object]] = {}
    for row in raw_rows:
        key = tuple(row.get(f) or "" for f in key_fields)
        entry = merged.get(key)
        row_year = row.get("aar")
        if entry is None:
            entry = dict(row)
            entry.update(
                shares_count=None,
                ownership_pct=None,
                shares_prev=None,
                ownership_pct_prev=None,
            )
            merged[key] = entry
        if row_year == selected_year:
            # Gjeldende år styrer navn/adresse o.l.
            for k, v in row.items():
                if k not in {"shares_count", "ownership_pct", "aar"}:
                    entry[k] = v
            entry["shares_count"] = _add(entry["shares_count"], row.get("shares_count"), present=True)
            entry["ownership_pct"] = _add(entry["ownership_pct"], row.get("ownership_pct"))
        elif row_year == previous_year:
            entry["shares_prev"] = _add(entry["shares_prev"], row.get("shares_count"), present=True)
            entry["ownership_pct_prev"] = _add(entry["ownership_pct_prev"], row.get("ownership_pct"))

    result = []
    for entry in merged.values():
        cur_shares = entry["shares_count"]
        prev_shares = entry["shares_prev"]
        entry["status"] = _change_status(cur_shares, prev_shares) if previous_year else ""
        entry["shares_change"] = (
            (cur_shares or 0) - (prev_shares or 0) if previous_year and (cur_shares or prev_shares) else None
        )
        if previous_year and (entry["ownership_pct"] is not None or entry["ownership_pct_prev"] is not None):
            entry["pct_change"] = round(float(entry["ownership_pct"] or 0) - float(entry["ownership_pct_prev"] or 0), 2)
        else:
            entry["pct_change"] = None
        entry["aar"] = selected_year
        result.append(entry)

    result.sort(
        key=lambda r: (
            r["shares_count"] is None,
            -(float(r["ownership_pct"] or 0)),
            -(float(r["shares_count"] or 0)),
            -(float(r["shares_prev"] or 0)),
        )
    )
    return result


def _change_summary(rows: list[dict[str, object]], previous_year: int | None) -> dict[str, int] | None:
    if not previous_year:
        return None
    summary = {"Ny": 0, "Ute": 0, "Økt": 0, "Redusert": 0, "Uendret": 0}
    for row in rows:
        status = row.get("status")
        if status in summary:
            summary[status] += 1
    return summary


@aksjonaer_bp.route("/aksjonaer")
def aksjonaer_sok():
    q = (request.args.get("q") or "").strip()

    mode = (request.args.get("mode") or "person").strip().lower()
    if mode not in {"person", "company", "combined"}:
        mode = "person"

    debug_enabled = (request.args.get("debug") or "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }

    selected_person = (request.args.get("person") or "").strip()
    selected_identifier = (request.args.get("pid") or "").strip()
    selected_postal_place = (request.args.get("pplace") or "").strip()
    selected_company = (request.args.get("company") or "").strip()
    selected_company_orgnr = (request.args.get("corgnr") or "").strip()

    company_filter = (request.args.get("company_filter") or "").strip()
    owner_filter = (request.args.get("owner_filter") or "").strip()

    requested_year_raw = (request.args.get("aar") or "").strip()
    requested_year = int(requested_year_raw) if requested_year_raw.isdigit() else None

    persons: list[dict[str, object]] = []
    companies: list[dict[str, object]] = []
    rows: list[dict[str, object]] = []
    owners: list[dict[str, object]] = []
    person_totals: dict[str, object] | None = None
    rows_summary: dict[str, int] | None = None
    owners_summary: dict[str, int] | None = None

    available_years: list[int] = []
    selected_year: int | None = None
    previous_year: int | None = None

    debug_info: dict[str, object] = {
        "enabled": debug_enabled,
        "hint": "Legg til ?debug=1 for feilsøking / troubleshooting.",
    }

    error = None

    should_query = bool(q or selected_person or selected_company)

    if should_query:
        if q and len(q) < 2:
            error = "Skriv minst 2 tegn."
        else:
            try:
                with connect_db() as conn:
                    if debug_enabled:
                        with conn.cursor() as cur:
                            cur.execute(
                                """
                                SELECT
                                    current_database(),
                                    current_user,
                                    current_schema(),
                                    inet_server_addr()::text,
                                    inet_server_port()
                                """
                            )
                            db_name, db_user, db_schema, db_host, db_port = cur.fetchone()
                            debug_info["web_db_current_database"] = db_name
                            debug_info["web_db_current_user"] = db_user
                            debug_info["web_db_current_schema"] = db_schema
                            debug_info["web_db_host"] = db_host
                            debug_info["web_db_port"] = db_port

                            cur.execute("SELECT to_regclass('public.regnskap_siste')::text")
                            debug_info["web_db_to_regclass_regnskap_siste"] = cur.fetchone()[0]

                            cur.execute("SELECT to_regclass('public.shareholder_orgnr_import')::text")
                            debug_info["web_db_to_regclass_shareholder_orgnr_import"] = cur.fetchone()[0]

                    shareholder_schema, columns = _load_table_columns(conn, SHAREHOLDER_TABLE)

                    if debug_enabled:
                        debug_info["shareholder_schema"] = shareholder_schema
                        debug_info["shareholder_columns"] = sorted(columns)

                    if not columns:
                        raise RuntimeError(f"Fant ingen kolonner i tabellen {SHAREHOLDER_TABLE}.")

                    shareholder_table_ref = _qualified_table(shareholder_schema, SHAREHOLDER_TABLE)

                    shareholder_col = _find_first_column(columns, ["shareholder_name"])
                    orgnr_col = _find_first_column(columns, ["orgnr"])
                    company_col = _find_first_column(columns, ["selskap", "company_name"])
                    share_class_col = _find_first_column(columns, ["aksjeklasse", "share_class"])
                    shares_col = _find_first_column(columns, ["shares_count", "shares_owned"])
                    company_total_col = _find_first_column(
                        columns,
                        ["company_shares_count", "company_total_shares"],
                    )
                    snapshot_col = _find_first_column(columns, ["snapshot_date"])
                    aar_col = _find_first_column(columns, ["aar"])
                    identifier_col = _find_first_column(
                        columns,
                        ["shareholder_identifier", "fodselsaar_orgnr", "shareholder_birth_year_or_orgnr"],
                    )
                    postal_col = _find_first_column(columns, ["postal_place", "postnr_sted", "postcode_place"])
                    country_col = _find_first_column(columns, ["country_code", "landkode"])

                    if not shareholder_col:
                        raise RuntimeError("Kolonnen shareholder_name mangler i aksjonærtabellen.")

                    identifier_expr = _text_expr(identifier_col)
                    postal_expr = _text_expr(postal_col)
                    country_expr = _text_expr(country_col)

                    with conn.cursor() as cur:
                        # ---------------------------------------------------
                        # År: valgt år (standard siste) og året før
                        # ---------------------------------------------------
                        available_years = _load_year_range(cur, shareholder_table_ref, aar_col)
                        if available_years:
                            selected_year = (
                                requested_year if requested_year in available_years else available_years[0]
                            )
                            previous_year = selected_year - 1 if (selected_year - 1) in available_years else None

                        if aar_col and selected_year is not None:
                            aar_ident = sql.Identifier(aar_col)
                            years_in_scope = [selected_year] + ([previous_year] if previous_year else [])
                            year_scope_where = sql.SQL("{a} = ANY(%s)").format(a=aar_ident)
                            year_scope_params: list[object] = [years_in_scope]
                            is_current = sql.SQL("{a} = {y}").format(a=aar_ident, y=sql.Literal(selected_year))
                            is_previous = (
                                sql.SQL("{a} = {y}").format(a=aar_ident, y=sql.Literal(previous_year))
                                if previous_year
                                else sql.SQL("FALSE")
                            )
                            aar_select = aar_ident
                        else:
                            year_scope_where = sql.SQL("TRUE")
                            year_scope_params = []
                            is_current = sql.SQL("TRUE")
                            is_previous = sql.SQL("FALSE")
                            aar_select = sql.SQL("NULL::int")

                        if debug_enabled:
                            debug_info["available_years"] = available_years
                            debug_info["selected_year"] = selected_year
                            debug_info["previous_year"] = previous_year

                        # ---------------------------------------------------
                        # Personsøk
                        # ---------------------------------------------------
                        if q and mode in {"person", "combined"}:
                            person_tokens = _search_tokens(q)
                            person_where, person_params = _build_token_search_where(
                                shareholder_col,
                                person_tokens,
                            )

                            if debug_enabled:
                                debug_info["person_search_tokens"] = person_tokens

                            person_query = sql.SQL(
                                """
                                SELECT
                                    {shareholder} AS shareholder_name,
                                    {identifier} AS shareholder_identifier,
                                    {postal} AS postal_place,
                                    {country} AS country_code,
                                    COUNT(DISTINCT {orgnr}) FILTER (WHERE {is_current}) AS company_count,
                                    SUM(COALESCE({shares}, 0)) FILTER (WHERE {is_current}) AS total_shares,
                                    COUNT(DISTINCT {orgnr}) FILTER (WHERE {is_previous}) AS company_count_prev,
                                    SUM(COALESCE({shares}, 0)) FILTER (WHERE {is_previous}) AS total_shares_prev,
                                    MAX({snapshot}) AS latest_snapshot_date
                                FROM {table}
                                WHERE ({person_where}) AND {year_scope}
                                GROUP BY 1, 2, 3, 4
                                ORDER BY {shareholder}, total_shares DESC NULLS LAST
                                LIMIT 200;
                                """
                            ).format(
                                shareholder=sql.Identifier(shareholder_col),
                                identifier=identifier_expr,
                                postal=postal_expr,
                                country=country_expr,
                                orgnr=_qualified_column(orgnr_col),
                                shares=_qualified_column(shares_col, fallback_literal="0"),
                                snapshot=_qualified_column(snapshot_col),
                                is_current=is_current,
                                is_previous=is_previous,
                                table=shareholder_table_ref,
                                person_where=person_where,
                                year_scope=year_scope_where,
                            )

                            cur.execute(person_query, [*person_params, *year_scope_params])
                            person_columns = [desc.name for desc in cur.description]
                            persons = [dict(zip(person_columns, row)) for row in cur.fetchall()]

                        # ---------------------------------------------------
                        # Selskapsøk
                        # ---------------------------------------------------
                        if q and mode in {"company", "combined"}:
                            if not company_col:
                                raise RuntimeError("Kolonnen selskap/company_name mangler i aksjonærtabellen.")

                            company_tokens = _search_tokens(q)
                            company_where, company_params = _build_token_search_where(
                                company_col,
                                company_tokens,
                            )

                            if debug_enabled:
                                debug_info["company_search_tokens"] = company_tokens

                            company_query = sql.SQL(
                                """
                                SELECT
                                    COALESCE(
                                        MAX({company}) FILTER (WHERE {is_current}),
                                        MAX({company})
                                    ) AS selskap,
                                    {orgnr} AS orgnr,
                                    COUNT(DISTINCT {shareholder}) FILTER (WHERE {is_current}) AS owner_count,
                                    SUM(COALESCE({shares}, 0)) FILTER (WHERE {is_current}) AS total_shares,
                                    COUNT(DISTINCT {shareholder}) FILTER (WHERE {is_previous}) AS owner_count_prev,
                                    MAX({snapshot}) AS latest_snapshot_date
                                FROM {table}
                                WHERE (({company_where}) OR {orgnr}::text ILIKE %s) AND {year_scope}
                                GROUP BY {orgnr}
                                ORDER BY total_shares DESC NULLS LAST, selskap
                                LIMIT 200;
                                """
                            ).format(
                                company=sql.Identifier(company_col),
                                orgnr=_qualified_column(orgnr_col),
                                shareholder=sql.Identifier(shareholder_col),
                                shares=_qualified_column(shares_col, fallback_literal="0"),
                                snapshot=_qualified_column(snapshot_col),
                                is_current=is_current,
                                is_previous=is_previous,
                                table=shareholder_table_ref,
                                company_where=company_where,
                                year_scope=year_scope_where,
                            )

                            cur.execute(company_query, [*company_params, f"%{q}%", *year_scope_params])
                            company_columns = [desc.name for desc in cur.description]
                            companies = [dict(zip(company_columns, row)) for row in cur.fetchall()]

                        # ---------------------------------------------------
                        # Beholdning for valgt person (valgt år mot året før)
                        # ---------------------------------------------------
                        if selected_person:
                            filters = [
                                sql.SQL("{shareholder} = %s").format(
                                    shareholder=sql.Identifier(shareholder_col)
                                ),
                                year_scope_where,
                            ]
                            params: list[object] = [selected_person, *year_scope_params]

                            if identifier_col and selected_identifier:
                                filters.append(sql.SQL("{e} = %s").format(e=identifier_expr))
                                params.append(selected_identifier)

                            # Med år: poststed filtreres i Python per år, slik at personer
                            # som har flyttet mellom årene ikke får alt merket som nytt.
                            postal_in_python = bool(postal_col and selected_postal_place and selected_year)
                            if postal_col and selected_postal_place and not postal_in_python:
                                filters.append(sql.SQL("{e} = %s").format(e=postal_expr))
                                params.append(selected_postal_place)

                            if company_filter and company_col:
                                company_filter_where, company_filter_params = _build_company_filter_where(
                                    company_col,
                                    orgnr_col,
                                    company_filter,
                                )
                                filters.append(company_filter_where)
                                params.extend(company_filter_params)

                                if debug_enabled:
                                    debug_info["company_filter"] = company_filter
                                    debug_info["company_filter_tokens"] = _search_tokens(company_filter)

                            holdings_query = sql.SQL(
                                """
                                WITH base AS (
                                SELECT
                                    {shareholder} AS shareholder_name,
                                    {identifier} AS shareholder_identifier,
                                    {postal} AS postal_place,
                                    {country} AS country_code,
                                    {orgnr} AS orgnr,
                                    {company} AS selskap,
                                    {share_class} AS aksjeklasse,
                                    {shares} AS shares_count,
                                    {company_total} AS company_shares_count,
                                    CASE
                                        WHEN {company_total} IS NULL
                                          OR {company_total} = 0
                                          OR {shares} IS NULL
                                        THEN NULL
                                        ELSE ROUND(({shares}::numeric / {company_total}::numeric) * 100, 4)
                                    END AS ownership_pct,
                                    {snapshot} AS snapshot_date,
                                    {aar} AS aar
                                FROM {table}
                                WHERE {where_clause}
                                ),
                                ranked AS (
                                    SELECT orgnr, aksjeklasse,
                                           ROW_NUMBER() OVER (
                                               PARTITION BY aar ORDER BY shares_count DESC NULLS LAST
                                           ) AS rn
                                    FROM base
                                ),
                                topkeys AS (
                                    -- Topp 500 i hvert år, og begge år hentes for disse
                                    SELECT DISTINCT orgnr, aksjeklasse FROM ranked WHERE rn <= 500
                                )
                                SELECT b.*
                                FROM base b
                                JOIN topkeys k ON k.orgnr IS NOT DISTINCT FROM b.orgnr AND k.aksjeklasse IS NOT DISTINCT FROM b.aksjeklasse;
                                """
                            ).format(
                                shareholder=sql.Identifier(shareholder_col),
                                identifier=identifier_expr,
                                postal=postal_expr,
                                country=country_expr,
                                orgnr=_qualified_column(orgnr_col),
                                company=_qualified_column(company_col),
                                share_class=_qualified_column(share_class_col),
                                shares=_qualified_column(shares_col, fallback_literal="NULL"),
                                company_total=_qualified_column(company_total_col, fallback_literal="NULL"),
                                snapshot=_qualified_column(snapshot_col),
                                aar=aar_select,
                                table=shareholder_table_ref,
                                where_clause=sql.SQL(" AND ").join(filters),
                            )

                            cur.execute(holdings_query, params)
                            holding_columns = [desc.name for desc in cur.description]
                            raw_rows = [dict(zip(holding_columns, row)) for row in cur.fetchall()]
                            if postal_in_python:
                                kept: list[dict[str, object]] = []
                                for year in {r.get("aar") for r in raw_rows}:
                                    year_rows = [r for r in raw_rows if r.get("aar") == year]
                                    same_place = [
                                        r for r in year_rows if r.get("postal_place") == selected_postal_place
                                    ]
                                    kept.extend(same_place or year_rows)
                                if debug_enabled:
                                    debug_info["postal_filter_rows_before_after"] = [len(raw_rows), len(kept)]
                                raw_rows = kept
                            for raw in raw_rows:
                                raw["orgnr_key"] = _normalize_orgnr(raw.get("orgnr"))
                            rows = _merge_years(
                                raw_rows,
                                ("orgnr_key", "aksjeklasse"),
                                selected_year,
                                previous_year,
                            )
                            rows_summary = _change_summary(rows, previous_year)

                            selected_orgnrs = sorted(
                                {
                                    _normalize_orgnr(row.get("orgnr"))
                                    for row in rows
                                    if row.get("orgnr")
                                }
                            )

                            if debug_enabled:
                                debug_info["selected_orgnrs_norm"] = selected_orgnrs

                            regnskap_map: dict[str, dict[str, object]] = {}

                            if selected_orgnrs:
                                regnskap_map.update(
                                    _fetch_regnskap_batch_from_conn(
                                        conn,
                                        selected_orgnrs,
                                        debug_info if debug_enabled else None,
                                    )
                                )

                                if not regnskap_map:
                                    if debug_enabled:
                                        debug_info["missing_orgnrs_before_internal_db"] = selected_orgnrs

                                    regnskap_map.update(
                                        _fetch_regnskap_batch_from_internal_db(
                                            selected_orgnrs,
                                            debug_info if debug_enabled else None,
                                        )
                                    )

                                    if debug_enabled:
                                        debug_info["regnskap_hits_after_internal_db"] = len(regnskap_map)

                            person_totals = _apply_regnskap_to_rows(rows, regnskap_map)

                        # ---------------------------------------------------
                        # Eiere i valgt selskap (valgt år mot året før)
                        # ---------------------------------------------------
                        if selected_company and company_col:
                            orgnr_digits = _normalize_orgnr(selected_company_orgnr)
                            if orgnr_col and orgnr_digits:
                                # Orgnr alene, slik at navneendringer mellom år ikke gir tomt forrige år
                                company_filters = [
                                    sql.SQL("{orgnr} = %s").format(orgnr=sql.Identifier(orgnr_col))
                                ]
                                company_params: list[object] = [orgnr_digits]
                            else:
                                company_filters = [
                                    sql.SQL("{company} = %s").format(company=sql.Identifier(company_col))
                                ]
                                company_params = [selected_company]

                            company_filters.append(year_scope_where)
                            company_params.extend(year_scope_params)

                            if owner_filter and shareholder_col:
                                owner_filter_where, owner_filter_params = _build_token_search_where(
                                    shareholder_col,
                                    _search_tokens(owner_filter),
                                )
                                company_filters.append(owner_filter_where)
                                company_params.extend(owner_filter_params)

                                if debug_enabled:
                                    debug_info["owner_filter"] = owner_filter
                                    debug_info["owner_filter_tokens"] = _search_tokens(owner_filter)

                            owners_query = sql.SQL(
                                """
                                WITH base AS (
                                SELECT
                                    {shareholder} AS shareholder_name,
                                    {identifier} AS shareholder_identifier,
                                    {postal} AS postal_place,
                                    {country} AS country_code,
                                    {share_class} AS aksjeklasse,
                                    {shares} AS shares_count,
                                    CASE
                                        WHEN {company_total} IS NULL
                                          OR {company_total} = 0
                                          OR {shares} IS NULL
                                        THEN NULL
                                        ELSE ROUND(({shares}::numeric / {company_total}::numeric) * 100, 4)
                                    END AS ownership_pct,
                                    {snapshot} AS snapshot_date,
                                    {aar} AS aar
                                FROM {table}
                                WHERE {where_clause}
                                ),
                                ranked AS (
                                    SELECT shareholder_name, shareholder_identifier, aksjeklasse,
                                           ROW_NUMBER() OVER (
                                               PARTITION BY aar ORDER BY shares_count DESC NULLS LAST
                                           ) AS rn
                                    FROM base
                                ),
                                topkeys AS (
                                    -- Topp 500 i hvert år, og begge år hentes for disse
                                    SELECT DISTINCT shareholder_name, shareholder_identifier, aksjeklasse FROM ranked WHERE rn <= 500
                                )
                                SELECT b.*
                                FROM base b
                                JOIN topkeys k ON k.shareholder_name = b.shareholder_name AND k.shareholder_identifier = b.shareholder_identifier AND k.aksjeklasse IS NOT DISTINCT FROM b.aksjeklasse;
                                """
                            ).format(
                                shareholder=sql.Identifier(shareholder_col),
                                identifier=identifier_expr,
                                postal=postal_expr,
                                country=country_expr,
                                share_class=_qualified_column(share_class_col),
                                shares=_qualified_column(shares_col, fallback_literal="NULL"),
                                company_total=_qualified_column(company_total_col, fallback_literal="NULL"),
                                snapshot=_qualified_column(snapshot_col),
                                aar=aar_select,
                                table=shareholder_table_ref,
                                where_clause=sql.SQL(" AND ").join(company_filters),
                            )

                            cur.execute(owners_query, company_params)
                            owner_columns = [desc.name for desc in cur.description]
                            raw_owners = [dict(zip(owner_columns, row)) for row in cur.fetchall()]
                            owners = _merge_years(
                                raw_owners,
                                ("shareholder_name", "shareholder_identifier", "aksjeklasse"),
                                selected_year,
                                previous_year,
                            )
                            owners_summary = _change_summary(owners, previous_year)

            except Exception as exc:
                error = f"Klarte ikke hente aksjonærdata: {exc}"

    return render_template(
        "aksjonaer_sok.html",
        q=q,
        mode=mode,
        persons=persons,
        companies=companies,
        rows=rows,
        owners=owners,
        selected_person=selected_person,
        selected_identifier=selected_identifier,
        selected_postal_place=selected_postal_place,
        selected_company=selected_company,
        selected_company_orgnr=selected_company_orgnr,
        company_filter=company_filter,
        owner_filter=owner_filter,
        person_totals=person_totals,
        rows_summary=rows_summary,
        owners_summary=owners_summary,
        available_years=available_years,
        selected_year=selected_year,
        previous_year=previous_year,
        debug_info=debug_info,
        error=error,
    )
