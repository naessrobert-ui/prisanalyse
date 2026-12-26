"""Portal-only advanced ranking on the existing 2025 owner database.

Legacy routes and tables stay unchanged. All filtering, sorting and aggregation occur
in PostgreSQL before pagination; the percentage is never added across people.
"""
from decimal import Decimal
import math
import os
import re

import psycopg
from psycopg.rows import dict_row
from flask import request, abort, jsonify

from norges_eiere_2025 import (
    source25, postcodes, areas, COUNTIES, formue_sql,
    PERSONFELT, ALDRI_NEGATIV, kursdato,
)

SORTS = {
    "val", "val3", "profit", "equity", "sales", "ebit", "gain", "scenario",
    "wageplus", "avg3", "divs", *PERSONFELT, "gap_kr", "gap_pct",
}
GAPS = {"gap_kr", "gap_pct"}


def private(data):
    r = jsonify(data)
    r.headers["Cache-Control"] = "private, no-store"
    return r


def has_column(c, name):
    return c.execute(
        """SELECT EXISTS(
            SELECT FROM pg_attribute
            WHERE attrelid='eierskap.person_arsdata_2025'::regclass
              AND attname=%s AND NOT attisdropped
        ) ok""",
        (name,),
    ).fetchone()["ok"]


def rank_source(c, level, wanted_naa, want_families):
    """Same source and real-wealth expression as the existing advanced/rikekart rank."""
    stats = c.execute("SELECT * FROM eierskap.status_2025").fetchone()
    stats["modell"] = has_column(c, "n_modell")
    stats["naa"] = has_column(c, "val_naa")
    stats["familier"] = c.execute(
        "SELECT to_regclass('eierskap.familiesum_2025') IS NOT NULL ok"
    ).fetchone()["ok"]
    stats["uten"] = c.execute(
        "SELECT to_regclass('eierskap.utenaksjer_2025') IS NOT NULL AND "
        "to_regclass('eierskap.merke_2025') IS NOT NULL ok"
    ).fetchone()["ok"]
    naa = wanted_naa and stats["naa"]
    fam = want_families and stats["familier"]
    if level:
        stats["skatt"] += c.execute(
            "SELECT count(*) extra FROM eierskap.fleks_2025 WHERE tier<=%s",
            (level,),
        ).fetchone()["extra"]
    raw = source25(level)
    ekstra = "NULL::text kommunenr,false usikker,NULL::int fleks"
    raw = f"(SELECT *,{ekstra} FROM {raw}" + (
        " UNION ALL SELECT * FROM eierskap.utenaksjer_2025" if stats["uten"] else ""
    ) + ") alle25"
    expr = formue_sql(naa)
    if fam:
        raw = f"""(SELECT *,{expr} formue,false adv_family FROM {raw}
             WHERE id NOT IN (SELECT id FROM eierskap.familie_2025)
             UNION ALL SELECT f.*,{ekstra},
             (SELECT sum({formue_sql(naa,'p.')}) FROM eierskap.familie_2025 m
              JOIN eierskap.person_arsdata_2025 p USING(id) WHERE m.hoved=f.id),
              true adv_family FROM eierskap.familiesum_2025 f) formue25"""
    else:
        raw = f"(SELECT *,{expr} formue,false adv_family FROM {raw}) formue25"

    # Do not create a false zero using formue_sql's fallback coalesce(gain,0).
    # Require a real tax link and stored gain + complete value coverage, not a
    # family aggregate or an address/name-only candidate. A zero/negative taxable
    # wealth is valid for the absolute gap, but never a percentage denominator.
    complete = (
        "NOT adv_family AND NOT coalesce(usikker,false) AND fleks IS NULL"
        " AND posts>0 AND n_val=posts AND n_gain=posts"
        " AND taxmatch IS NOT NULL AND lower(taxmatch::text) NOT IN ('','false','f','0')"
        " AND wealth IS NOT NULL AND val IS NOT NULL AND gain IS NOT NULL"
    )
    if level:
        # source25() swaps in all weak match rows at the chosen level; do not
        # compare the assumed tax amount against a different owner's model.
        complete += f" AND id NOT IN (SELECT id FROM eierskap.fleks_2025 WHERE tier<={level})"
    if naa:
        if has_column(c, "n_val_naa"):
            complete += " AND val_naa IS NOT NULL AND n_val_naa=posts"
        else:
            complete = "FALSE"
    if not has_column(c, "n_gain"):
        complete = "FALSE"
    raw = f"(SELECT *,CASE WHEN {complete} THEN formue-wealth END gap_kr FROM {raw}) gap25"
    raw = f"""(SELECT *,CASE WHEN wealth>0 AND gap_kr IS NOT NULL
               THEN 100::numeric*gap_kr/nullif(wealth,0) END gap_pct FROM {raw}) ranked25"""
    return raw, stats, naa, fam


def parse_args(args):
    if not isinstance(args, dict):
        abort(400)
    level = args.get("level", 0)
    key = args.get("sort", "formue")
    direction = args.get("dir", "desc")
    term = args.get("term", "")
    page = args.get("page", 0)
    minimum = args.get("minimum", 0)
    if (
        type(level) != int or level not in (0, 1, 2)
        or not isinstance(key, str) or key not in SORTS
        or direction not in ("asc", "desc")
        or not isinstance(term, str) or len(term) > 100
        or type(page) != int or not 0 <= page <= 100000
        or type(minimum) != int or minimum not in (0, 5, 20, 50, 100)
        or args.get("id") is not None
        or args.get("kurs", "2025") not in ("2025", "naa")
    ):
        abort(400)
    bounds = {k: args.get(k) for k in ("belop_min", "belop_max", "fodt_fra", "fodt_til")}
    for k, value in bounds.items():
        if value is None:
            continue
        if k.startswith("fodt"):
            if type(value) != int or not 1800 <= value <= 2100:
                abort(400)
        elif key == "gap_pct":
            if type(value) not in (int, float) or not math.isfinite(value) or abs(value) > 10**15:
                abort(400)
            bounds[k] = Decimal(str(value))
        elif type(value) != int or abs(value) > 10**15:
            abort(400)
    for lo, hi in (("belop_min", "belop_max"), ("fodt_fra", "fodt_til")):
        if bounds[lo] is not None and bounds[hi] is not None and bounds[lo] > bounds[hi]:
            abort(400)
    aksjer = args.get("aksjer", "")
    land = args.get("land", "")
    if aksjer not in ("", "med", "uten") or type(land) != str or (
        land not in ("", "utland") and not re.fullmatch(r"[A-Z0-9]{2,3}", land)
    ):
        abort(400)
    codes = postcodes(args.get("county", ""), args.get("town", ""), args.get("post", ""))
    return level, key, direction, term, page, minimum, bounds, aksjer, land, codes


def predicate(args, stats, fam, key, term, level, minimum, bounds, aksjer, land, codes):
    where, params = [], []
    if codes:
        fra = args.get("town") or args.get("county")
        where.append(
            "(country='NO' AND left(place,4)=ANY(%s::text[]) "
            "AND substring(place,5,1) IN ('',' ') OR kommunenr=ANY(%s::text[]))"
        )
        params += [codes, [] if args.get("post") or not fra else [k for k in areas() if k.startswith(fra)]]
    for word in term.lower().split()[:8]:
        match = "strpos(n||' '||lower(place)||' '||ident,%s)>0"
        params.append(word)
        if stats["uten"]:
            hvem = (
                "SELECT coalesce(f.hoved,m.id) FROM eierskap.merke_2025 m "
                "LEFT JOIN eierskap.familie_2025 f USING(id)"
                if fam else "SELECT m.id FROM eierskap.merke_2025 m"
            )
            match = f"({match} OR id IN ({hvem} WHERE strpos(lower(m.merke),%s)>0))"
            params.append(word)
        where.append(match)
    if stats["uten"]:
        where.append("(fleks IS NULL OR fleks>%s)")
        params.append(level)
        if not term.strip():
            where.append("NOT usikker")
    if aksjer:
        where.append("posts=0" if aksjer == "uten" else "posts>0")
    if minimum:
        where.append("biggest >= %s::numeric/100")
        params.append(minimum)
    for bound, op in (("belop_min", ">="), ("belop_max", "<=")):
        if bounds[bound] is not None:
            where.append(f"{key} {op} %s")
            params.append(bounds[bound])
    for bound, op in (("fodt_fra", ">="), ("fodt_til", "<=")):
        if bounds[bound] is not None:
            where.append(f"ident {op} %s")
            params.append(str(bounds[bound]))
    minst = bounds["belop_min"] is not None and key in ALDRI_NEGATIV
    # Gap is already defined only for full coverage. Show partial legacy
    # values when explicitly requested, but never fill an incomplete gap.
    if key not in PERSONFELT and key not in GAPS and args.get("partial") is not True and not term.strip() and not minst:
        metric = {"scenario": "gain", "wageplus": "profit"}.get(key, key)
        where.append(f"n_{metric}=posts")
    if not term.strip():
        where.append(key + " IS NOT NULL")
    if args.get("no") is True:
        where.append("country='NO'")
    if land == "utland":
        where.append("country NOT IN ('NO','')")
    elif land:
        where.append("country=%s")
        params.append(land)
    if args.get("tax") is True:
        where.append("taxmatch IS NOT NULL")
    return " AND ".join(where) or "TRUE", params


def gap_summary(c, source, key, cond, params):
    """One grouped query for ranking totals and the matched wealth-comparison subset.

    Ordinary rankings retain their original sum/count over the full WHERE result.
    Gap percentage still uses positive individual taxable baselines for ranking.
    Every comparison aggregate uses the same subset of those filtered rows.
    """
    comparison = "gap_pct" if key == "gap_pct" else "gap_kr"
    ranking_sum = "0::numeric" if key in GAPS else f"sum({key})"
    by_post = {p: k for k, (_, posts) in areas().items() for p in posts}
    c.execute("SET LOCAL work_mem='32MB'")
    c.execute("SET LOCAL enable_sort=off")
    rows = c.execute(
        f"""SELECT coalesce(country,'') land,
           CASE WHEN kommunenr IS NOT NULL THEN 'k'||kommunenr
                WHEN country='NO' THEN left(place,4) END post,
           count(*) FILTER(WHERE posts=0) uten, count(*) antall,
           {ranking_sum} rangsum,
           count({comparison}) sammenlignbare,
           sum(gap_kr) FILTER(WHERE {comparison} IS NOT NULL) avvik,
           sum(wealth) FILTER(WHERE {comparison} IS NOT NULL) grunnlag
           FROM {source} WHERE {cond} GROUP BY 1,2""",
        params,
    ).fetchall()

    def empty():
        return dict(antall=0, sammenlignbare=0, avvik=Decimal(0), grunnlag=Decimal(0), rangsum=Decimal(0))

    def add(dst, row):
        dst["antall"] += row["antall"]
        dst["sammenlignbare"] += row["sammenlignbare"]
        dst["avvik"] += Decimal(row["avvik"] or 0)
        dst["grunnlag"] += Decimal(row["grunnlag"] or 0)
        dst["rangsum"] += Decimal(row["rangsum"] or 0)

    def finish(x):
        n = x["sammenlignbare"]
        absolute = x["avvik"] if n else None
        base = x["grunnlag"] if n else None
        # All five totals refer to exactly the rows included in this gap measure.
        # For gap_pct the individual denominators are already positive; for
        # gap_kr signed tax wealth is allowed, so ratios of sums are only shown
        # when their aggregate denominator is positive.
        real = base + absolute if n else None
        ratio = 100 * absolute / base if n and base > 0 else None
        share = 100 * base / real if n and real > 0 else None
        return dict(
            antall=x["antall"], sammenlignbare=n, avvik=absolute, grunnlag=base,
            skattbar_formue=base, reell_formue=real, avvik_pct=ratio, skattbar_andel_pct=share,
            belop=ratio if key == "gap_pct" else absolute if key == "gap_kr" else x["rangsum"],
        )

    steder, land, post = {}, {}, {}
    samlet = empty()
    uten = 0
    for r in rows:
        uten += r["uten"]
        fast = r["post"][1:] if r["post"] and r["post"][:1] == "k" and r["post"][1:] in areas() else None
        k = (fast or by_post.get(r["post"]) or "ukjent") if r["land"] == "NO" else "utland" if r["land"] else "ukjent"
        add(samlet, r)
        add(steder.setdefault(k, empty()), r)
        add(land.setdefault(r["land"], empty()), r)
        if k[:1].isdigit() and not fast:
            add(post.setdefault(r["post"], empty()), r)
    n = samlet["antall"]
    flere = 0
    if n <= 50000:
        flere = n - c.execute(
            f"SELECT count(*) k FROM (SELECT DISTINCT n,ident FROM {source} WHERE {cond}) x",
            params,
        ).fetchone()["k"]
    return dict(
        **finish(samlet), uten=uten, flere=flere, metric=key,
        aggregation="weighted_pct" if key == "gap_pct" else "sum_kr",
        land={k: finish(v) for k, v in land.items()},
        steder={k: finish(v) for k, v in steder.items()},
        post={k: v["antall"] for k, v in post.items()},
        postbelop={k: finish(v)["belop"] for k, v in post.items()},
    )


def register(bp):
    @bp.post("/api/portal/avansert")
    def portal_advanced_rank():
        args = request.get_json(silent=True)
        level, key, direction, term, page, minimum, bounds, aksjer, land, codes = parse_args(args)
        url = next(
            os.environ[k] for k in ("SKATT_DATABASE_URL", "REGNSKAP_DATABASE_URL", "DATABASE_URL_REGNSKAP")
            if os.environ.get(k)
        )
        with psycopg.connect(url, connect_timeout=5, row_factory=dict_row) as c:
            c.read_only = True
            c.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            c.execute("SET LOCAL statement_timeout='12s'")
            source, stats, naa, fam = rank_source(c, level, args.get("kurs") == "naa", args.get("familie") is True)
            sqlkey = "val_naa" if naa and key == "val" else key
            cond, params = predicate(args, stats, fam, sqlkey, term, level, minimum, bounds, aksjer, land, codes)
            if args.get("oversikt") is True:
                summary = gap_summary(c, source, sqlkey, cond, params)
                return private(summary)
            rows = c.execute(
                f"""SELECT * FROM {source} WHERE {cond}
                    ORDER BY {sqlkey} {direction.upper()} NULLS LAST,id LIMIT 51 OFFSET %s""",
                (*params, page * 50),
            ).fetchall()
            if stats["uten"] and rows:
                merker = {
                    r["id"]: r["merke"] for r in c.execute(
                        "SELECT id,merke FROM eierskap.merke_2025 WHERE id=ANY(%s)",
                        ([r["id"] for r in rows],),
                    )
                }
                for r in rows:
                    r["merke"] = merker.get(r["id"])
            if naa:
                for r in rows:
                    for k in ("val", "company_val", "n_val"):
                        if r.get(k + "_naa") is not None:
                            r[k] = r[k + "_naa"]
            stats["kursdato"] = kursdato() if stats["naa"] else None
            geo = None
            if args.get("areas") is True:
                geo = dict(
                    counties=COUNTIES, towns={k: v[0] for k, v in areas().items()},
                    poster={k: v[1] for k, v in areas().items()},
                )
            return private(dict(
                areas=geo, stats=stats, version=str(stats["updated"]),
                rows=rows[:50], more=len(rows) > 50, sort=key, direction=direction,
            ))
