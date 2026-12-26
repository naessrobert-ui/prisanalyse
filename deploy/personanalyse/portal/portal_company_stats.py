"""Read-only geographic aggregates for the Skatt portal's company cohort, 2025.

Use the same one-row-per-legal-entity ranking source as the company search.
Never join through ownership edges or append subsidiary/consolidated accounts.
Totals of legal-entity accounts and equity values are gross, not unique value
creation: intercompany items and the holding chain may still overlap.
"""
from __future__ import annotations
from collections import defaultdict
from decimal import Decimal
import re

from flask import request, abort
from fylke_registry import list_fylker, resolve_fylke, kommune_navn, nace_seksjon, nace_seksjon_intervall
from portal_companies import company_join

YEAR = 2025
COUNTS = ("companies", "metadata_n", "sales_n", "ebit_n", "value_n", "model_n", "margin_n")
SUMS = ("sales", "ebit", "value", "margin_sales", "margin_ebit")
NACE_DIGITS = "regexp_replace(coalesce(e.naeringskode::text,''),'[^0-9]','','g')"


def industry_filter(raw):
    code = str(raw or "").strip().upper()
    if not code:
        return "", (), "Alle næringer"
    if len(code) > 8:
        abort(422, description="Bruk en NACE-hovedgruppe eller næringskode.")
    if re.fullmatch(r"[A-U]", code):
        interval = nace_seksjon_intervall(code)
        if interval:
            label, lo, hi = interval
            return (
                f"substring({NACE_DIGITS},1,2) BETWEEN %s AND %s AND length({NACE_DIGITS})>=2",
                (f"{lo:02}", f"{hi:02}"), label,
            )
    if re.fullmatch(r"\d{1,2}(?:\.\d{1,3}|\d{1,3})?", code):
        prefix = code.replace(".", "")
        return f"{NACE_DIGITS} LIKE %s", (prefix+"%",), "NACE "+code
    abort(422, description="Ugyldig næringskode. Bruk f.eks. 68, 47.11 eller L.")


def sections():
    result = {}
    for div in range(1, 100):
        code, name = nace_seksjon(f"{div:02}")
        if code != "?":
            result[code] = name
    return result


def stats_query(join, condition=""):
    if not condition:
        condition = "TRUE"
    # Scan ranking once and join registry metadata, not ownership edges or
    # consolidated accounts. Geometry is fetched separately by the browser.
    return f"""SELECT
      CASE WHEN trim(coalesce(e.kommunenummer::text,'')) ~ '^[0-9]{{1,4}}$'
           AND trim(e.kommunenummer::text) !~ '^0+$'
           THEN lpad(trim(e.kommunenummer::text),4,'0') ELSE '' END AS code,
      count(*) companies,
      count(*) FILTER (WHERE e.orgnr IS NOT NULL) metadata_n,
      count(v.sales) sales_n, sum(v.sales) sales,
      count(v.ebit) ebit_n, sum(v.ebit) ebit,
      count(v.val) value_n, sum(v.val) value,
      count(v.val) FILTER (WHERE v.modell IS TRUE) model_n,
      count(*) FILTER (WHERE v.sales>0 AND v.ebit IS NOT NULL) margin_n,
      sum(v.sales) FILTER (WHERE v.sales>0 AND v.ebit IS NOT NULL) margin_sales,
      sum(v.ebit) FILTER (WHERE v.sales>0 AND v.ebit IS NOT NULL) margin_ebit
    FROM eierskap.selskapsverdi_2025 v
    LEFT JOIN public.entity e ON {join}
    WHERE {condition}
    GROUP BY 1 ORDER BY 1"""


def aggregate(rows):
    counts = {k: 0 for k in COUNTS}
    sums = {k: None for k in SUMS}
    for row in rows:
        for k in COUNTS:
            counts[k] += int(row[k])
        for k in SUMS:
            if row[k] is not None:
                n = Decimal(str(row[k]))
                sums[k] = n if sums[k] is None else sums[k] + n
    return {**counts, **sums}


def serialize(row):
    # Convert at the boundary after ratio and sum calculations.
    out = {k: int(row[k]) for k in COUNTS}
    out.update({k: round(row[k]) if row[k] is not None else None for k in SUMS})
    den, num = row["margin_sales"], row["margin_ebit"]
    out["margin"] = float(100*Decimal(str(num))/Decimal(str(den))) if den is not None and den>0 and num is not None else None
    return out


def company_statistics(c, args):
    condition, params, industry_name = industry_filter(args.get("industry"))
    county = str(args.get("county") or "").strip()
    town = str(args.get("municipality") or "").strip()
    fylker = list_fylker()
    if county and county not in {f["nummer"] for f in fylker} and county != "unknown":
        abort(422, description="Ukjent fylke.")
    if town and not re.fullmatch(r"\d{4}", town):
        abort(422, description="Ugyldig kommunenummer.")
    raw = c.execute(stats_query(company_join(c), condition), params).fetchall()
    by_county = defaultdict(list)
    rows = []
    selected = []
    for row in raw:
        code = row["code"]
        county_info = resolve_fylke(code)
        county_code = county_info["nummer"] if county_info else "unknown"
        label = (kommune_navn(code) or "Kommunenr. "+code) if code else "Ukjent kommune"
        # Keep invalid/historical geography visible as unattributed, not a zero.
        item = dict(code=code, name=label, county=county_code, **serialize(row))
        rows.append(item)
        by_county[county_code].append(row)
        if (not county or county_code==county) and (not town or code==town):
            selected.append(row)
    county_names = {f["nummer"]: f["navn"] for f in fylker}
    county_names["unknown"] = "Ukjent / eldre fylke"
    county_rows = [
        dict(code=k, name=county_names[k], **serialize(aggregate(rr)))
        for k, rr in by_county.items()
    ]
    return dict(
        year=YEAR, scope="selskapsverdi_2025", industry=args.get("industry") or "",
        industry_name=industry_name, industries=sections(),
        counties=county_names, county_rows=county_rows, rows=rows,
        national=serialize(aggregate(raw)), totals=serialize(aggregate(selected)),
        county=county, municipality=town,
        note="Verdigrunnlag 2025. Geografi er selskapets registrerte kommune, ikke nødvendigvis driftssted. Bruttosummer per juridisk enhet, ikke BNP eller konsolidert verdiskaping; konserninterne poster og verdier kan overlappe.",
    )


def register(bp, m):
    @bp.get("/api/portal/bedriftsstatistikk")
    @m.guard
    def portal_company_statistics():
        with m.db() as c:
            m.start(c)
            return company_statistics(c, request.args)
