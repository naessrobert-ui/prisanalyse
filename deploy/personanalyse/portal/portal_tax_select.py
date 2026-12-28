"""Portal: «Skatt» – velg utvalg etter formue, inntekt, lønn og alder og se skatten.

Read-only. Grunnlaget er skattelisteradene (VG + BA) for valgt inntektsår, dvs.
bare personene som er med i de publiserte listene, ikke hele befolkningen.

* Ligningsformue, inntekt og skatt er tall fra skattelistene.
* Lønn (personinntekt) og formuesskatt er anslag som allerede ligger i tabellene.
* Virkelig formue (bare 2025) er eiermodellens anslag: skattbar formue + merverdi
  på aksjer. Den kobles bare når én unik eierkandidat har samme navn, fødselsår,
  inntekt og formue, og har full verdidekning (samme regel som eierstatistikken).
  Personer uten aksjer i eiermodellen får virkelig formue = ligningsformue.

Alle summer, medianer og fordelinger beregnes i PostgreSQL over hele utvalget,
før sideinndeling.
"""
from __future__ import annotations

import math

from flask import abort, request

YEARS = range(2012, 2026)
REAL_YEAR = 2025
PAGE_SIZE = 50
MAX_PAGE = 200
BASES = ("ligning", "virkelig")
SORTS = {
    "skatt": "skatt", "formuesskatt": "formuesskatt", "inntekt": "inntekt",
    "lonn": "lonn", "formue": "formue", "virkelig": "virkelig",
    "alder": "alder", "effektiv": "effektiv", "navn": "navn",
}
RANGES = ("formue", "inntekt", "lonn", "alder", "skatt")
WEALTH_BANDS = (  # nedre grense, etikett
    (None, "Negativ / 0"), (1, "Under 1,76 mill."), (1_760_000, "1,76–20 mill."),
    (20_000_000, "20–100 mill."), (100_000_000, "100 mill.–1 mrd."),
    (1_000_000_000, "Over 1 mrd."),
)
AGE_BANDS = ((0, "Under 30"), (30, "30–39"), (40, "40–49"), (50, "50–59"),
             (60, "60–69"), (70, "70–79"), (80, "80+"))

TAX_OK = """NOT coalesce(usikker,false) AND fleks IS NULL
    AND taxmatch IS NOT NULL AND lower(taxmatch::text) NOT IN ('','false','f','0')"""


def _int(v, lo, hi):
    if v is None or v == "":
        return None
    if type(v) is not int or not lo <= v <= hi:
        abort(400)
    return v


def parse(q):
    if not isinstance(q, dict):
        abort(400)
    year = q.get("aar", REAL_YEAR)
    basis = q.get("grunnlag", "ligning")
    sort = q.get("sort", "skatt")
    direction = q.get("dir", "desc")
    page = q.get("page", 0)
    kommune = q.get("kommune", "")
    if (type(year) is not int or year not in YEARS or basis not in BASES
            or (basis == "virkelig" and year != REAL_YEAR)
            or sort not in SORTS or direction not in ("asc", "desc")
            or type(page) is not int or not 0 <= page <= MAX_PAGE
            or not isinstance(kommune, str) or (kommune and not kommune.isdigit()) or len(kommune) > 4):
        abort(400)
    if sort == "virkelig" and basis != "virkelig":
        sort = "formue"
    bounds = {}
    for k in RANGES:
        lim = (0, 130) if k == "alder" else (-10**15, 10**15)
        lo, hi = _int(q.get(k + "_min"), *lim), _int(q.get(k + "_max"), *lim)
        if lo is not None and hi is not None and lo > hi:
            abort(400)
        bounds[k] = (lo, hi)
    return dict(year=year, basis=basis, sort=sort, direction=direction, page=page,
                kommune=kommune, bounds=bounds,
                kun_formuesskatt=q.get("kun_formuesskatt") is True)


def base_sql(year, with_real, rank_source_sql=None):
    """Én rad per skattelisteperson. VG og BA dedupliseres på navn, fødselsår og tall."""
    tax = f"""
      SELECT (array_agg(navn ORDER BY pri))[1] navn, navn_sok, fodselsaar, inntekt, formue, skatt,
             (array_agg(formuesskatt ORDER BY pri) FILTER (WHERE formuesskatt IS NOT NULL))[1] formuesskatt,
             (array_agg(personinntekt_est ORDER BY pri) FILTER (WHERE personinntekt_est IS NOT NULL))[1] personinntekt_est,
             max(kommune) kommune, max(postnummer) postnummer
      FROM (
        SELECT navn, navn_sok, fodselsaar, inntekt, formue, skatt, formuesskatt,
               personinntekt_est, kommune::text kommune, NULL::text postnummer, 1 pri
        FROM skatt.skatt_vg WHERE aar={int(year)}
        UNION ALL
        SELECT navn, navn_sok, fodselsaar, inntekt, formue, skatt, formuesskatt,
               personinntekt_est, NULL::text, postnummer::text, 2
        FROM skatt.skatt_ba WHERE aar={int(year)}
      ) u
      WHERE fodselsaar BETWEEN 1800 AND {int(year)}
      GROUP BY navn_sok, fodselsaar, inntekt, formue, skatt"""
    if not with_real:
        return f"(SELECT t.*, NULL::numeric virkelig, false modell FROM ({tax}) t) b"
    # Virkelig formue fra eiermodellen, bare ved én entydig kandidat.
    real = f"""
      SELECT n, ident::text b, income, wealth,
             CASE WHEN count(*)=1 THEN min(
               CASE WHEN gap_kr IS NOT NULL THEN formue
                    WHEN posts=0 THEN wealth END) END virkelig
      FROM {rank_source_sql}
      WHERE {TAX_OK}
      GROUP BY 1,2,3,4"""
    return f"""(SELECT t.*, coalesce(r.virkelig, CASE WHEN r.n IS NULL THEN t.formue END) virkelig,
                  r.virkelig IS NOT NULL modell
               FROM ({tax}) t LEFT JOIN ({real}) r
                 ON r.n=t.navn_sok AND r.b=t.fodselsaar::text
                AND r.income=t.inntekt AND r.wealth=t.formue) b"""


def where_sql(a, kommune_post):
    year = a["year"]
    cols = {"formue": "virkelig" if a["basis"] == "virkelig" else "formue",
            "inntekt": "inntekt", "lonn": "personinntekt_est",
            "alder": f"({int(year)}-fodselsaar)", "skatt": "skatt"}
    where, params = [], []
    for k, (lo, hi) in a["bounds"].items():
        if lo is not None:
            where.append(f"{cols[k]} >= %s"); params.append(lo)
        if hi is not None:
            where.append(f"{cols[k]} <= %s"); params.append(hi)
    if a["basis"] == "virkelig":
        where.append("virkelig IS NOT NULL")
    if a["kun_formuesskatt"]:
        where.append("formuesskatt > 0")
    if a["kommune"]:
        where.append("(kommune=%s OR postnummer=ANY(%s::text[]))")
        params += [a["kommune"], list(kommune_post)]
    return " AND ".join(where) or "TRUE", params


def band_case(col, bands):
    parts = []
    for i, (lo, _) in reversed(list(enumerate(bands))):
        if lo is None:
            continue
        parts.append(f"WHEN {col} >= {int(lo)} THEN {i}")
    return f"CASE {' '.join(parts)} ELSE 0 END"


def query(c, a, rank_source_sql=None, kommune_post=()):
    with_real = a["year"] == REAL_YEAR and rank_source_sql is not None
    src = base_sql(a["year"], with_real, rank_source_sql)
    cond, params = where_sql(a, kommune_post)
    wcol = "virkelig" if a["basis"] == "virkelig" else "formue"
    filtered = f"""SELECT *, ({int(a['year'])}-fodselsaar) alder,
          CASE WHEN inntekt>0 THEN 100.0*skatt/inntekt END effektiv,
          personinntekt_est lonn FROM {src} WHERE {cond}"""

    summary = c.execute(f"""
      WITH f AS ({filtered})
      SELECT count(*) antall,
        sum(skatt) sum_skatt, sum(inntekt) sum_inntekt, sum(formue) sum_formue,
        sum(virkelig) sum_virkelig, count(virkelig) n_virkelig, count(*) FILTER (WHERE modell) n_modell,
        sum(formuesskatt) sum_formuesskatt, count(formuesskatt) n_formuesskatt,
        count(*) FILTER (WHERE formuesskatt>0) betaler_formuesskatt,
        sum(personinntekt_est) sum_lonn, count(personinntekt_est) n_lonn,
        percentile_cont(.5) WITHIN GROUP (ORDER BY skatt) median_skatt,
        percentile_cont(.5) WITHIN GROUP (ORDER BY formuesskatt) FILTER (WHERE formuesskatt>0) median_formuesskatt,
        percentile_cont(.5) WITHIN GROUP (ORDER BY {wcol}) median_formue,
        percentile_cont(.5) WITHIN GROUP (ORDER BY inntekt) median_inntekt,
        percentile_cont(.5) WITHIN GROUP (ORDER BY effektiv) median_effektiv
      FROM f""", params).fetchone()

    def bands(expr, labels):
        rows = c.execute(f"""
          WITH f AS ({filtered})
          SELECT {expr} k, count(*) antall, sum(skatt) skatt, sum(formuesskatt) formuesskatt,
                 count(*) FILTER (WHERE formuesskatt>0) betalere, sum(inntekt) inntekt
          FROM f GROUP BY 1 ORDER BY 1""", params).fetchall()
        by = {r["k"]: r for r in rows}
        out = []
        for i, (_, label) in enumerate(labels):
            r = by.get(i)
            out.append(dict(label=label, antall=r["antall"] if r else 0,
                            skatt=r["skatt"] if r else None,
                            formuesskatt=r["formuesskatt"] if r else None,
                            betalere=r["betalere"] if r else 0,
                            effektiv=(100 * r["skatt"] / r["inntekt"]) if r and r["inntekt"] and r["skatt"] is not None and r["inntekt"] > 0 else None))
        return out

    by_wealth = bands(band_case(wcol, WEALTH_BANDS), WEALTH_BANDS)
    by_age = bands(band_case(f"({int(a['year'])}-fodselsaar)", AGE_BANDS), AGE_BANDS)

    order = SORTS[a["sort"]]
    nulls = "NULLS LAST"
    rows = c.execute(f"""
      WITH f AS ({filtered})
      SELECT navn, fodselsaar, alder, inntekt, lonn, formue, virkelig, modell, skatt,
             formuesskatt, effektiv, kommune, postnummer
      FROM f ORDER BY {order} {a['direction']} {nulls}, navn_sok, fodselsaar
      LIMIT %s OFFSET %s""", (*params, PAGE_SIZE + 1, a["page"] * PAGE_SIZE)).fetchall()
    more = len(rows) > PAGE_SIZE
    return dict(
        aar=a["year"], grunnlag=a["basis"], virkelig_tilgjengelig=with_real,
        summary=summary, formuesbånd=by_wealth, aldersbånd=by_age,
        rows=rows[:PAGE_SIZE], page=a["page"], page_size=PAGE_SIZE, more=more,
        sort=a["sort"], dir=a["direction"],
    )


def _kommune_post(kode):
    if not kode:
        return ()
    try:
        from skatt_routes import _postnr_per_kommune
        return _postnr_per_kommune().get(kode, ())
    except Exception:  # noqa: BLE001 – kartdata er valgfritt
        return ()


def register(bp, model):
    @bp.post("/api/portal/skatteutvalg")
    @model.guard
    def portal_tax_select():
        a = parse(request.get_json(silent=True))
        with model.db() as c:
            model.start(c)
            c.execute("SET LOCAL statement_timeout='30s'")
            c.execute("SET LOCAL work_mem='64MB'")
            source = None
            if a["year"] == REAL_YEAR:
                try:
                    from portal_advanced_rank import rank_source
                    with c.transaction():  # savepoint: en feil her skal ikke avbryte resten
                        source, _, _, _ = rank_source(c, 0, False, False)
                except Exception:  # noqa: BLE001 – eiermodellen mangler: bare skattelistetall
                    if a["basis"] == "virkelig":
                        raise
                    source = None
            return query(c, a, source, _kommune_post(a["kommune"]))
