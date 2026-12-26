"""Read-only geographic statistics of registered owner candidates, portal only.

No people or individual locations are returned. All sums have explicit coverage.
The existing ranking's definition of comparable real/taxable wealth is reused.
"""
from collections import defaultdict
from decimal import Decimal
from flask import abort, request
from norges_eiere_2025 import areas, COUNTIES
from portal_advanced_rank import rank_source

MIN_CELL = 10
METRICS = ("share_value", "real_wealth", "wealth", "income", "tax", "compare_wealth", "compare_real", "gap")
TAX_OK = """NOT coalesce(usikker,false) AND fleks IS NULL
    AND taxmatch IS NOT NULL AND lower(taxmatch::text) NOT IN ('','false','f','0')"""


def aggregation_sql(source, scope):
    """One grouped query, no individual rows leave PostgreSQL.

    Correctly link assessed tax only to a unique non-NULL value in the 2025
    tax-list sources with matching name, birth year, income and wealth.
    Do not choose between conflicting tax values or infer taxes from models.
    """
    if scope not in ("owners", "all"):
        raise ValueError("Invalid scope")
    owner_filter = "AND posts>0" if scope == "owners" else ""
    return f"""
      WITH candidates AS (
        SELECT * FROM {source}
        WHERE NOT coalesce(usikker,false) AND fleks IS NULL {owner_filter}
      ), tax_values AS (
        SELECT navn_sok n, fodselsaar::text b, inntekt income, formue wealth,
            CASE WHEN count(DISTINCT skatt)=1 THEN min(skatt) END tax
        FROM (
            SELECT navn_sok, fodselsaar, inntekt, formue, skatt FROM skatt.skatt_vg WHERE aar=2025
            UNION ALL
            SELECT navn_sok, fodselsaar, inntekt, formue, skatt FROM skatt.skatt_ba WHERE aar=2025
        ) t WHERE fodselsaar BETWEEN 1800 AND 2025
          AND inntekt IS NOT NULL AND formue IS NOT NULL
        GROUP BY 1,2,3,4
      ), metrics AS (
        SELECT country, kommunenr,
           CASE WHEN country='NO' AND left(place,4) ~ '^[0-9]{{4}}$'
                AND substring(place,5,1) IN ('',' ') THEN left(place,4) END post,
           posts,
           CASE WHEN posts>0 AND n_val=posts THEN val END share_value,
           CASE WHEN gap_kr IS NOT NULL THEN p.formue
                WHEN posts=0 AND ({TAX_OK}) THEN p.wealth
                WHEN posts>0 AND n_val=posts AND NOT ({TAX_OK}) THEN val END real_wealth,
           CASE WHEN {TAX_OK} THEN p.wealth END wealth,
           CASE WHEN {TAX_OK} THEN p.income END income,
           CASE WHEN {TAX_OK} THEN t.tax END tax,
           CASE WHEN gap_kr IS NOT NULL THEN p.wealth END compare_wealth,
           CASE WHEN gap_kr IS NOT NULL THEN p.formue END compare_real,
           gap_kr gap
        FROM candidates p LEFT JOIN tax_values t
          ON p.n=t.n AND p.ident::text=t.b AND p.income=t.income AND p.wealth=t.wealth
          AND p.taxmatch IS NOT NULL
      )
      SELECT coalesce(country,'') country, kommunenr, post,
          count(*) count, count(*) FILTER(WHERE posts>0) owner_count,
          {", ".join(f"count({k}) n_{k},sum({k}) {k}" for k in METRICS)}
       FROM metrics GROUP BY 1,2,3
    """


def empty():
    return {"count": 0, "owner_count": 0, **{f"n_{k}": 0 for k in METRICS},
            **{k: Decimal(0) for k in METRICS}}


def add(a, row):
    for k in ("count", "owner_count", *(f"n_{m}" for m in METRICS)):
        a[k] += int(row[k])
    for k in METRICS:
        if row[k] is not None:
            a[k] += Decimal(row[k])


def finish(a, key, label):
    # Do not expose amounts or exact coverage for groups under MIN_CELL;
    # independently suppress a sparse metric in a large group.
    suppressed = 0 < a["count"] < MIN_CELL
    hide = lambda n: None if 0 < n < MIN_CELL else n
    result = {"key": key, "label": label, "suppressed": suppressed,
              "count": None if suppressed else a["count"],
              "owner_count": None if suppressed else hide(a["owner_count"])}
    for k in METRICS:
        n = a[f"n_{k}"]
        result[k] = a[k] if n >= MIN_CELL and not suppressed else None
        result[f"n_{k}"] = None if suppressed else hide(n)
    # Both ratios are computed over exactly the same comparable subset.
    base, real, gap = result["compare_wealth"], result["compare_real"], result["gap"]
    result["gap_pct"] = 100 * gap / base if gap is not None and base is not None and base > 0 else None
    result["taxable_share_pct"] = 100 * base / real if base is not None and real is not None and real > 0 else None
    return result


def summarise(rows, area_map, counties):
    """Aggregate only grouped postcode/municipality rows, no person records.

    Prefer valid explicit municipality; otherwise use postcode only if it
    identifies a single municipality. Foreign and unresolved geography stay
    in separate totals. Candidate index rows may not be unique people.
    """
    post_towns = defaultdict(set)
    for code, (_, posts) in area_map.items():
        for post in posts:
            post_towns[str(post).zfill(4)].add(str(code))
    total = empty()
    by_county, by_town, by_post = defaultdict(empty), defaultdict(empty), defaultdict(lambda: defaultdict(empty))
    extras = defaultdict(empty)
    for r in rows:
        add(total, r)
        country = r["country"]
        if country != "NO":
            add(extras["foreign" if country else "unknown"], r)
            continue
        town = str(r["kommunenr"] or "")
        post = str(r["post"] or "")
        if town not in area_map:
            matches = post_towns.get(post, set())
            town = next(iter(matches)) if len(matches) == 1 else ""
        if not town:
            add(extras["unknown_no"], r)
            continue
        add(by_town[town], r)
        add(by_county[town[:2]], r)
        add(by_post[town][post if post else "unknown"], r)

    def groups(data, names):
        return [finish(a, k, names.get(k,k)) for k, a in sorted(data.items())]

    return {
        "total": finish(total, "all", "Hele utvalget"),
        "counties": groups(by_county, counties),
        "municipalities": groups(by_town, {k:v[0] for k,v in area_map.items()}),
        "postcodes": {town: groups(values, {"unknown": "Ukjent postnummer"})
                      for town, values in by_post.items()},
        "other": groups(extras, {
            "foreign": "Registrert i utlandet", "unknown": "Ukjent land",
            "unknown_no": "Norge, ukjent/tvetydig kommune"}),
        "min_cell": MIN_CELL
    }


def register(bp, model):
    @bp.get("/api/portal/eierstatistikk")
    @model.guard
    def portal_owner_stats():
        scope = request.args.get("scope", "owners")
        if scope not in ("owners","all"):
            abort(400)
        with model.db() as c:
            model.start(c)
            c.execute("SET LOCAL statement_timeout='25s'")
            c.execute("SET LOCAL work_mem='32MB'")
            source, stats, _, _ = rank_source(c, 0, False, False)
            rows = c.execute(aggregation_sql(source, scope)).fetchall()
        return dict(**summarise(rows, areas(), COUNTIES), scope=scope, year=2025,
                    version=str(stats["updated"]))

