"""Portal: «Skatt» – velg utvalg etter formue, inntekt, lønn og alder og se skatten.

Read-only. Grunnlaget er skattelisteradene (VG + BA) for valgt inntektsår, dvs.
bare personene som er med i de publiserte listene, ikke hele befolkningen.

* Ligningsformue, inntekt og skatt er tall fra skattelistene.
* Lønn (personinntekt) og formuesskatt er anslag som allerede ligger i tabellene.
* Virkelig formue (bare 2025) er eiermodellens anslag: skattbar formue + merverdi
  på aksjer. Den kobles bare når én unik eierkandidat har samme navn, fødselsår,
  inntekt og formue, og har full verdidekning (samme regel som eierstatistikken).
  Bare entydige, skattebekreftede nullposter i eierindeksen får virkelig formue
  = ligningsformue. Manglende/uklare treff er ukjent, ikke null.
* Registrert land/poststed fra eierindeksen for entydige 2025-koblinger,
  ikke dokumentasjon av skattemessig bosted.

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
    "alder": "alder", "effektiv": "effektiv", "navn": "navn", "bosted": "country",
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
    if sort == "virkelig" and year != REAL_YEAR:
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


def base_sql(year, with_real, rank_source_sql=None, *, tax_source_sql=None):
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
    if tax_source_sql is not None:
        tax = tax_source_sql  # only used by read-only synthetic SQL regression
    if not with_real:
        return f"(SELECT t.*, NULL::numeric virkelig, false modell, NULL::text country, NULL::text place FROM ({tax}) t) b"
    # Count ALL same-name/year candidates before applying the quality criteria.
    # An excluded or competing owner must not silently become zero holdings.
    real = f"""
      SELECT n, ident::text b, min(income) income, min(wealth) wealth,
             CASE WHEN count(*)=1 THEN min(
               CASE WHEN ({TAX_OK}) AND gap_kr IS NOT NULL AND posts>0 THEN formue
                    WHEN ({TAX_OK}) AND posts=0 THEN wealth END) END virkelig,
             CASE WHEN count(*)=1 THEN bool_or(posts>0 AND ({TAX_OK}) AND gap_kr IS NOT NULL)
                  ELSE false END modell,
             CASE WHEN count(*)=1 THEN min(CASE WHEN ({TAX_OK}) AND upper(trim(country::text)) ~ '^[A-Z]{{2}}$'
                    AND upper(trim(country::text)) NOT IN ('XX','ZZ') THEN upper(trim(country::text)) END) END country,
             CASE WHEN count(*)=1 THEN min(CASE WHEN ({TAX_OK}) THEN nullif(trim(place::text),'') END) END place
      FROM {rank_source_sql}
      GROUP BY 1,2"""
    return f"""(SELECT t.*, r.virkelig,
                  coalesce(r.modell,false) modell, r.country, r.place
               FROM ({tax}) t LEFT JOIN ({real}) r
                 ON r.n=t.navn_sok AND r.b=t.fodselsaar::text
                AND r.income=t.inntekt AND r.wealth=t.formue) b"""


def regression_sql(c):
    """Run the exact wealth-join SQL with synthetic cohorts on PostgreSQL."""
    names = ("model", "zero", "ambiguous", "incomplete", "unknown", "excluded", "mismatch")
    vals = ",".join(f"('{n}',1980,100,200)" for n in names)
    tax = f"SELECT * FROM (VALUES {vals}) t(navn_sok,fodselsaar,inntekt,formue)"
    source = """(VALUES
      ('model','1980',100,200,1,100,300,false,NULL::int,'yes','NO','OSLO'),
      ('zero','1980',100,200,0,NULL,200,false,NULL,'yes','CH','GENEVE'),
      ('ambiguous','1980',100,200,0,NULL,200,false,NULL,'yes','NO','OSLO'),
      ('ambiguous','1980',100,200,1,300,500,true,NULL,'yes','NO','OSLO'),
      ('incomplete','1980',100,200,1,NULL,200,false,NULL,'yes','NO','OSLO'),
      ('excluded','1980',100,200,0,NULL,200,true,NULL,'yes','NO','OSLO'),
      ('mismatch','1980',110,200,1,300,500,false,NULL,'yes','NO','OSLO')
    ) p(n,ident,income,wealth,posts,gap_kr,formue,usikker,fleks,taxmatch,country,place)"""
    rows = c.execute("SELECT navn_sok,virkelig,modell,country,place FROM " +
                     base_sql(2025, True, source, tax_source_sql=tax)).fetchall()
    got = {r["navn_sok"]: (r["virkelig"], r["modell"]) for r in rows}
    assert got == {**dict.fromkeys(names, (None, False)),
                   "model": (300, True), "zero": (200, False)}, "Uavklart eierkobling tolket som formue"
    addresses = {r["navn_sok"]: (r["country"], r["place"]) for r in rows}
    assert addresses == {**dict.fromkeys(names, (None, None)),
                         "model": ("NO","OSLO"), "zero": ("CH","GENEVE"),
                         "incomplete": ("NO","OSLO")}, "Uavklart eierkobling tolket som bosted"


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
        count(country) n_land, count(*) FILTER (WHERE country IS NOT NULL AND country<>'NO') n_utland,
        sum(skatt) sum_skatt, sum(inntekt) sum_inntekt, sum(formue) sum_formue,
        sum(virkelig) sum_virkelig, count(virkelig) n_virkelig, count(*) FILTER (WHERE modell) n_modell,
        sum(formuesskatt) sum_formuesskatt, count(formuesskatt) n_formuesskatt,
        count(*) FILTER (WHERE formuesskatt>0) betaler_formuesskatt,
        sum(skatt) FILTER (WHERE formuesskatt IS NOT NULL AND skatt IS NOT NULL) skatt_med_formuesskatt,
        sum(formuesskatt) FILTER (WHERE skatt IS NOT NULL) formuesskatt_med_skatt,
        count(*) FILTER (WHERE formuesskatt IS NOT NULL AND skatt IS NOT NULL) n_sammenlignbar_skatt,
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
                 count(formuesskatt) n_formuesskatt,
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
                            n_formuesskatt=r["n_formuesskatt"] if r else 0,
                            effektiv=(100 * r["skatt"] / r["inntekt"]) if r and r["inntekt"] and r["skatt"] is not None and r["inntekt"] > 0 else None))
        return out

    by_wealth = bands(band_case(wcol, WEALTH_BANDS), WEALTH_BANDS)
    by_age = bands(band_case(f"({int(a['year'])}-fodselsaar)", AGE_BANDS), AGE_BANDS)

    order = SORTS[a["sort"]]
    nulls = "NULLS LAST"
    rows = c.execute(f"""
      WITH f AS ({filtered})
      SELECT navn, fodselsaar, alder, inntekt, lonn, formue, virkelig, modell, skatt,
             formuesskatt, effektiv, kommune, postnummer, country, place
      FROM f ORDER BY {order} {a['direction']} {nulls}, {'place ASC NULLS LAST,' if a['sort']=='bosted' else ''} navn_sok, fodselsaar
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
