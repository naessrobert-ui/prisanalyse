"""Separate private portal. No database writes; do not alter existing app routes."""
from __future__ import annotations
from contextlib import closing
from pathlib import Path
from collections import defaultdict
from functools import wraps
import json, math, os, re, sqlite3
from datetime import datetime
from decimal import Decimal
from flask import request, jsonify, abort, current_app, render_template, make_response
from werkzeug.exceptions import HTTPException
import psycopg
from psycopg.rows import dict_row

ROOT=Path(__file__).resolve().parent
YEAR=2025
ORG=re.compile(r"^[0-9]{9}$")
LIMIT=40
OWNER_FIELDS="id,n,ident,posts,n_val,val,taxmatch"
RANK_FIELDS="org,val,val_naa,modell,bors,sales,ebit,profit,equity,avg3,divs,enhetsjustert"
REGISTRY_SOURCE="https://data.stortinget.no/dokumentasjon-og-hjelp/representanter/"

def norm(x):return " ".join(str(x or "").casefold().split())

def number(x):
    try:
        z=float(x)
        return z if math.isfinite(z) else None
    except (ValueError,TypeError,OverflowError):return None

def money(x):
    n=number(x);return round(n) if n is not None else None

def product(a,b):
    x,y=number(a),number(b)
    return None if x is None or not 0<x<=1 or y is None else round(x*y)

def display(n):return str(n or "").title()

def private(response):
    response.headers["Cache-Control"]="private, no-store"
    response.headers["X-Robots-Tag"]="noindex, nofollow"
    return response

def db_url():
    return next(os.environ[k] for k in ("SKATT_DATABASE_URL","REGNSKAP_DATABASE_URL","DATABASE_URL_REGNSKAP") if os.environ.get(k))

def db():
    conn=psycopg.connect(db_url(),connect_timeout=5,row_factory=dict_row)
    conn.read_only=True
    conn.isolation_level=psycopg.IsolationLevel.REPEATABLE_READ
    return conn

def start(c):
    c.execute("SET LOCAL statement_timeout='12s'")

def guard(f):
    @wraps(f)
    def wrapper(*a,**kw):
        try:return private(jsonify(f(*a,**kw)))
        except HTTPException:raise
        except Exception as exc:
            current_app.logger.warning("Skatteportal %s utilgjengelig (%s)",f.__name__,type(exc).__name__)
            return private(make_response(jsonify(error="Kunne ikke hente data. Prøv igjen."),503))
    return wrapper

def birth(x):
    try:
        b=int(x)
        if 1800<=b<=2025:return b
    except (ValueError,TypeError,OverflowError):pass
    return None

def tokens(q):
    return [x for x in norm(q[:100]).split() if len(x)>=2][:6]

def owner_hits(c,words):
    # Search name and optional birth year, no address on result cards.
    where=[];args=[]
    for w in words:
        if re.fullmatch(r"(18|19|20)\d\d",w):
            where.append("ident::text=%s");args.append(w)
        else:
            where.append("strpos(n,%s)>0");args.append(w)
    return c.execute(f"""SELECT {OWNER_FIELDS},count(*) OVER(PARTITION BY n,ident) AS key_count FROM eierskap.person_arsdata_2025
        WHERE {' AND '.join(where)} ORDER BY (n=%s) DESC,n,id LIMIT %s""",
        (*args," ".join(w for w in words if not re.fullmatch(r"(18|19|20)\d\d",w)),LIMIT+1)).fetchall()

def tax_hits(c,words):
    where=[];args=[]
    for w in words:
        if re.fullmatch(r"(18|19|20)\d\d",w):
            where.append("fodselsaar=%s");args.append(int(w))
        else:
            where.append("strpos(navn_sok,%s)>0");args.append(w)
    return c.execute(f"""SELECT navn,navn_sok,fodselsaar,antall,siste_aar,count(*) OVER(PARTITION BY navn_sok,fodselsaar) AS key_count
        FROM skatt.skatt_personer WHERE {' AND '.join(where)}
        ORDER BY antall DESC,siste_aar DESC,navn_sok LIMIT %s""",(*args,LIMIT+1)).fetchall()

def occupation_hits(c,words):
    where=[];args=[]
    for w in words:
        if re.fullmatch(r"(18|19|20)\d\d",w):
            where.append("fodselsaar=%s");args.append(int(w))
        else:
            where.append("strpos(navn_sok,%s)>0");args.append(w)
    return c.execute(f"""SELECT navn_sok,fodselsaar,min(navn) navn,
        bool_and(coalesce(koblet,false)) linked
        FROM skatt.yrkesoek_2025 WHERE {' AND '.join(where)} AND fodselsaar IS NOT NULL
        GROUP BY navn_sok,fodselsaar ORDER BY navn_sok LIMIT %s""",(*args,LIMIT+1)).fetchall()

def key_owner(r):return (norm(r["n"]),birth(r["ident"]))
def key_tax(r):return (norm(r["navn_sok"]),birth(r["fodselsaar"]))

def owner_card(o,t=None):
    b=birth(o["ident"])
    return dict(name=t["navn"] if t else display(o["n"]),birth=b,id=str(o["id"]),kind="owner",
        owner_id=str(o["id"]),tax_key=t["navn_sok"] if t else None,source="Aksjonærregisteret · 2025"+(" + skattelister" if t else ""),
        match_note="Samme navn og fødselsår, med eksisterende skattekobling." if t else "Eierkandidat. Skattelistetreff vises separat hvis koblingen ikke er sikker.")

def tax_card(t):
    return dict(name=t["navn"],birth=birth(t["fodselsaar"]),id=t["navn_sok"],kind="tax",
        owner_id=None,tax_key=t["navn_sok"],source="Skattelister",match_note="Eierkandidater kobles ikke bare på grunnlag av navnelikhet.")

def occ_card(t):
    return dict(name=t["navn"],birth=birth(t["fodselsaar"]),id=t["navn_sok"],kind="occupation",
        owner_id=None,tax_key=None,source="Kildebelagt yrkesliste",match_note="Separat yrkeskilde; mulig personkobling må kontrolleres.")

def combine(owners,taxes,occs):
    og=defaultdict(list);tg=defaultdict(list)
    for o in owners:
        if key_owner(o)[1] is not None:og[key_owner(o)].append(o)
    for t in taxes:
        if key_tax(t)[1] is not None:tg[key_tax(t)].append(t)
    result=[];merged=set()
    for o in owners:
        k=key_owner(o)
        if k[1] is None:continue
        group=tg.get(k,[])
        t=group[0] if len(group)==1 and len(og[k])==1 and o.get("key_count",1)==1 and group[0].get("key_count",1)==1 and o["taxmatch"] not in (None,False,"") else None
        if t:merged.add(k)
        result.append(owner_card(o,t))
    result.extend(tax_card(t) for t in taxes if key_tax(t)[1] and key_tax(t) not in merged)
    result.extend(occ_card(t) for t in occs if key_tax(t)[1] and not (t["linked"] and key_tax(t) in tg))
    # Best exact matches first, not highest fortune.
    return result

def tax_for(c,n,b):
    return c.execute("SELECT navn,navn_sok,fodselsaar FROM skatt.skatt_personer WHERE navn_sok=%s AND fodselsaar=%s",(n,b)).fetchall()

def owners_for(c,n,b):
    return c.execute(f"SELECT {OWNER_FIELDS} FROM eierskap.person_arsdata_2025 WHERE n=%s AND ident::text=%s",(n,str(b))).fetchall()

def occupations_for(c,n,b,only_linked=False):
    rows=c.execute("""SELECT yrke,firma,rolle,kilder,koblet,avvik,inntekt,formue,skatt
         FROM skatt.yrkesoek_2025 WHERE navn_sok=%s AND fodselsaar=%s
         ORDER BY yrke,firma""",(n,b)).fetchall()
    if only_linked:rows=[r for r in rows if r["koblet"]]
    return rows

def tax_history(c,n,b):
    # Reuse the existing app's explicitly confirmed alias links when available.
    keys={(n,b)}
    try:
        from skatt_routes import grupper,koblede_par
        target=("s",n,b);g=grupper((target,),koblede_par())
        keys.update((x[1],x[2]) for x in g if x[0]=="s" and g[x]==g[target])
    except (ImportError,KeyError):pass
    out=[]
    for table,source in (("skatt_vg","VG"),("skatt_ba","BA")):
        for nn,bb in keys:
            rows=c.execute(f"""SELECT DISTINCT aar,inntekt,formue,skatt,formuesskatt,personinntekt_est,finansinntekt_est,effektiv_skatt
                FROM skatt.{table} WHERE navn_sok=%s AND fodselsaar=%s ORDER BY aar""",(nn,bb)).fetchall()
            out.extend(dict(year=r["aar"],income=money(r["inntekt"]),wealth=money(r["formue"]),tax=money(r["skatt"]),source=source,wealth_tax_est=money(r["formuesskatt"]),wage_est=money(r["personinntekt_est"]),financial_income_est=money(r["finansinntekt_est"]),effective_tax_est=number(r["effektiv_skatt"])) for r in rows)
    unique={tuple(sorted(r.items())):r for r in out}
    return sorted(unique.values(),key=lambda r:(r["year"],r["source"]))

def exact_metrics(history,occ_rows):
    relevant=[(r["income"],r["wealth"],r["tax"]) for r in history if r["year"]==YEAR]
    if not relevant:
        relevant=[(money(r["inntekt"]),money(r["formue"]),money(r["skatt"])) for r in occ_rows if not r["avvik"]]
    # Disagreeing sources are shown in history, not silently collapsed.
    unique=set(relevant)
    return next(iter(unique)) if len(unique)==1 else (None,None,None)

def valuation_note(r):
    if not r or r.get("val") is None:return "Mangler verdigrunnlag"
    if r.get("bors"):return "Børsverdi ved årsskiftet"
    if r.get("modell") is False:return "Bokført EK / uten full modell"
    return "Modellverdi" if r.get("modell") is True else "Metode ikke oppgitt"

def coverage(o):
    if not o:return "Ingen sikker eierkobling"
    return f"{o['n_val'] if o['n_val'] is not None else 0}/{o['posts']} eierposter med verdi"

def holdings(c,o):
    ids=[o["id"]]
    if c.execute("SELECT to_regclass('eierskap.sammen_2025') AS t").fetchone()["t"] is not None:
        ids.extend(r["id"] for r in c.execute("SELECT id FROM eierskap.sammen_2025 WHERE hoved=%s",(o["id"],)).fetchall())
    rows=c.execute("""SELECT p.org,p.title,p.share,p.owns_other,p.classes,
        v.val,v.modell,v.bors,v.sales,v.ebit,v.equity,v.profit,v.enhetsjustert
        FROM eierskap.poster_2025 p LEFT JOIN eierskap.selskapsverdi_2025 v USING(org)
        WHERE p.id=ANY(%s) ORDER BY p.share*v.val DESC NULLS LAST,p.org,p.id LIMIT 501""",(ids,)).fetchall()
    result=[]
    for r in rows[:500]:
        result.append(dict(org=r["org"],title=r["title"] or r["org"],share=number(r["share"]),
            company_value=money(r["val"]),owner_value=product(r["share"],r["val"]),sales=money(r["sales"]),
            ebit=money(r["ebit"]),equity=money(r["equity"]),profit=money(r["profit"]),model_note=valuation_note(r),
            owns_other=r["owns_other"],classes=r["classes"],enhetsjustert=r["enhetsjustert"]))
    return result,len(rows)>500

def person(c,kind,id_,b):
    o=None;t=None;occ=[];history=[];name="";note=""
    if kind=="owner":
        o=c.execute(f"SELECT {OWNER_FIELDS} FROM eierskap.person_arsdata_2025 WHERE id=%s AND ident::text=%s",(int(id_),str(b))).fetchone()
        if not o:abort(404)
        n=norm(o["n"]);name=display(n)
        matches=tax_for(c,n,b)
        if o["taxmatch"] not in (None,False,"") and len(matches)==1 and len(owners_for(c,n,b))==1:t=matches[0]
        note="Eierkandidat; skattehistorikk kobles kun ved entydig navn/år og eksisterende skattekobling."
    else:
        n=norm(id_)
        if kind=="tax":
            matches=tax_for(c,n,b)
            if len(matches)!=1:abort(404)
            t=matches[0];name=t["navn"]
            candidates=owners_for(c,n,b)
            if len(candidates)==1 and candidates[0]["taxmatch"] not in (None,False,""):o=candidates[0]
            note="Skattelistetreff; eierposter vises kun ved eksisterende, entydig kobling."
        else:
            occ=occupations_for(c,n,b)
            if not occ:abort(404)
            name=n.title()
            note="Yrkesliste – ikke en bekreftet kobling til aksjonærregisteret."
    if t:
        name=t["navn"];n=t["navn_sok"]
        history=tax_history(c,n,b)
        occ=occupations_for(c,n,b,only_linked=True)
    if kind=="occupation":
        history=[dict(year=2025,income=money(x["inntekt"]),wealth=money(x["formue"]),tax=money(x["skatt"]),source=x["kilder"] or "Yrkesliste") for x in occ if not x["avvik"]]
    income,wealth,tax=exact_metrics(history,occ)
    if not t and kind=="owner":
        # Do not silently borrow tax figures from a different name/year candidate.
        income=wealth=tax=None
    hs,more=holdings(c,o) if o else ([],False)
    version=str(c.execute("SELECT updated FROM eierskap.status_2025").fetchone()["updated"])
    return dict(name=name,birth=b,source=("Aksjonærregisteret · skattelister" if o and t else "Aksjonærregisteret" if o else "Skattelister" if t else "Yrkesliste"),
        match_note=note,metrics=dict(income=income,wealth=wealth,tax=tax,share_value=money(o["val"]) if o else None),
        tax_history=history,occupations=[dict(occupation=x["yrke"],firm=x["firma"],role=x["rolle"],source=x["kilder"],conflict=bool(x["avvik"])) for x in occ],
        holdings=hs,holdings_more=more,version=version,coverage=coverage(o))

def storting(c):
    data=json.loads((ROOT/"storting_2025_2029.json").read_text())
    aliases=sorted({a for r in data["rows"] for a in r["aliases"]})
    years=sorted({str(r["fodselsaar"]) for r in data["rows"]})
    raw=c.execute(f"SELECT {OWNER_FIELDS} FROM eierskap.person_arsdata_2025 WHERE n=ANY(%s) AND ident::text=ANY(%s)",(aliases,years)).fetchall()
    by=defaultdict(dict)
    for o in raw:by[key_owner(o)][o["id"]]=o
    rows=[]
    for r in data["rows"]:
        candidates={}
        for name in r["aliases"]:candidates.update(by[(name,r["fodselsaar"])])
        o=next(iter(candidates.values())) if len(candidates)==1 else None
        note="Navn og fødselsår – én kandidat, identitet må kontrolleres." if o else "Flere kandidater – avklar." if candidates else "Ingen navne-/årstreff; ikke bevis på at vedkommende ikke eier aksjer."
        if o and r.get("alias_source") and o["n"] not in r["aliases"][:2]:
            note="Navnevariant underbygget av offentlig kilde. Eierpostene er fortsatt et kandidatgrunnlag."
        rows.append(dict(name=r["navn"],birth=r["fodselsaar"],party=r["parti"],district=r["valgkrets"],source=data["source"],
                         match_count=len(candidates),owner_id=str(o["id"]) if o else None,
                         share_value=money(o["val"]) if o else None,coverage=coverage(o),
                         reg_interest=r["reg_interest"],match_note=note,alias_source=r.get("alias_source") if o else None))
    return dict(rows=rows,source_date=data["source_date"],source=data["source"],interests_source=data["interests_source"],period=data["period"])

def direct_graph(org):
    """One bounded graph lookup (same share source; unknown multi-class ownership stays unknown)."""
    from aksjonaer_routes import connect_db,_load_table_columns,SHAREHOLDER_TABLE,_qualified_table
    from psycopg import sql
    with connect_db() as conn:
        conn.read_only=True
        conn.execute("SET LOCAL statement_timeout='8s'")
        schema,cols=_load_table_columns(conn,SHAREHOLDER_TABLE)
        def col(*names,optional=False):
            k=next((x for x in names if x in cols),None)
            if not k and not optional:raise ValueError("Mangler aksjonærfelt")
            return sql.Identifier(k) if k else sql.SQL("NULL")
        year=sql.SQL("aar::int") if "aar" in cols else sql.SQL("extract(year from snapshot_date::date)::int")
        q=sql.SQL("""SELECT orgnr::text,max({title}::text),count(*),max({owned}),max({total})
            FROM {table} WHERE {owner}::text=%s AND {year}=2025 AND orgnr::text ~ '^[0-9]{{9}}$'
            GROUP BY orgnr::text ORDER BY orgnr::text LIMIT 1001""").format(
            title=col("selskap","company_name",optional=True),owned=col("shares_count","shares_owned"),
            total=col("company_shares_count","company_total_shares"),owner=col("shareholder_identifier","fodselsaar_orgnr","shareholder_birth_year_or_orgnr"),
            year=year,table=_qualified_table(schema,SHAREHOLDER_TABLE))
        return conn.execute(q,(org,)).fetchall()

def raw_accounts(org):
    try:
        from balanse import DB
        with closing(sqlite3.connect(DB.resolve().as_uri()+"?mode=ro",uri=True,timeout=2)) as c:
            c.row_factory=sqlite3.Row
            rows=c.execute("""SELECT aar,type,driftsresultat,driftsinntekter,egenkapital FROM regnskap
            WHERE org=? AND aar BETWEEN 2023 AND 2025 AND type IN ('SELSKAP','KONSERN') ORDER BY aar DESC,type""",(org,)).fetchall()
            return [dict(r) for r in rows]
    except Exception:return []

def ranking(c,orgs):
    rows=c.execute(f"SELECT {RANK_FIELDS} FROM eierskap.selskapsverdi_2025 WHERE org=ANY(%s)",(list(orgs),)).fetchall()
    return {r["org"]:{**{k:money(r[k]) for k in ("val","val_naa","sales","ebit","profit","equity","avg3","divs")},
         **{k:r[k] for k in ("modell","bors","enhetsjustert")}} for r in rows}

def graph_share(row):
    count,owned,total=row[2:]
    n,t=number(owned),number(total)
    return n/t if count==1 and n is not None and t is not None and 0<n<=t else None

def eiertre(c,org,after,kurs,edges):
    truncated=len(edges)>1000
    edges=edges[:1000]
    values=ranking(c,[org,*[r[0] for r in edges]])
    def v(r):
        return (r.get("val_naa") if kurs=="naa" and r.get("val_naa") is not None else r.get("val")) if r else None
    children=[dict(org=r[0],title=r[1] or r[0],share=graph_share(r),ranking=values.get(r[0]),industry_name=None) for r in edges]
    def sortkey(r):
        a,b=r["share"],v(r["ranking"])
        value=a*b if a is not None and b is not None else None
        return (value is None,-value if value is not None else 0,r["org"])
    children.sort(key=sortkey)
    nxt=after+100
    page=children[after:nxt]
    version=str(c.execute("SELECT updated FROM eierskap.status_2025").fetchone()["updated"])
    # Industry code for selected page only; no external calls.
    try:
        with c.transaction():
            meta=c.execute("SELECT orgnr::text org,naeringskode::text kode FROM public.entity WHERE orgnr::text=ANY(%s)",([r["org"] for r in page],)).fetchall()
            md={r["org"]:r["kode"] for r in meta}
            for r in page:r["industry_name"]=md.get(r["org"])
    except Exception:pass
    return dict(org=org,ranking=values.get(org),accounts=raw_accounts(org) if after==0 else [],
                children=page,next=str(nxt) if nxt<len(children) else None,version=version,kurs=kurs,
                truncated=truncated,sort_note="Viser opptil 1000 direkte selskaper; listen kan være ufullstendig." if truncated else "Sortert etter direkte eierpostens verdi, ukjente sist.")

def register(bp):
    @bp.get("/portal")
    def skatt_portal():
        return private(make_response(render_template("skatt_portal.html")))

    @bp.get("/api/portal/sok")
    @guard
    def portal_sok():
        q=request.args.get("q","")
        words=tokens(q)
        if not words or all(re.fullmatch(r"(18|19|20)\d\d",w) for w in words):return dict(hits=[],more=False)
        with db() as c:
            start(c)
            o,t,y=owner_hits(c,words),tax_hits(c,words),occupation_hits(c,words)
        hits=combine(o[:LIMIT],t[:LIMIT],y[:LIMIT])
        exact=" ".join(w for w in words if not re.fullmatch(r"(18|19|20)\d\d",w))
        hits.sort(key=lambda r:(norm(r["name"])!=exact,norm(r["name"]),r["birth"],r["kind"]))
        return dict(hits=hits[:LIMIT],more=len(hits)>LIMIT or any(len(v)>LIMIT for v in (o,t,y)))

    @bp.get("/api/portal/person")
    @guard
    def portal_person():
        kind=request.args.get("kind");id_=request.args.get("id","");b=birth(request.args.get("birth"))
        if kind not in ("owner","tax","occupation") or not b or not 1<=len(id_)<=125 or (kind=="owner" and not re.fullmatch(r"[1-9][0-9]{0,8}",id_)):abort(400)
        with db() as c:
            start(c)
            return person(c,kind,id_,b)

    @bp.get("/api/portal/storting")
    @guard
    def portal_storting():
        with db() as c:
            start(c)
            return storting(c)

    @bp.post("/api/portal/eiertre")
    @guard
    def portal_eiertre():
        q=request.get_json(silent=True)
        if not isinstance(q,dict):abort(400)
        org=q.get("org");after=q.get("after","");kurs=q.get("kurs","2025")
        if not isinstance(org,str) or not ORG.fullmatch(org) or kurs not in ("2025","naa") or not isinstance(after,str) or (after and not re.fullmatch(r"[0-9]{1,4}",after)):abort(400)
        offset=int(after or 0)
        if offset>1000 or offset%100:abort(400)
        edges=direct_graph(org)
        with db() as c:
            start(c)
            return eiertre(c,org,offset,kurs,edges)
