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
import sys
import search_table
import nhh_matching
import portal_companies
from portal_wage import select_wage
from psycopg.rows import dict_row

ROOT=Path(__file__).resolve().parent
YEAR=2025
ORG=re.compile(r"^[0-9]{9}$")
LIMIT=40
OWNER_FIELDS="id,n,ident,posts,n_val,n_gain,val,taxmatch,income,wealth,gain,wage"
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
        except HTTPException as e:
            if e.code==422:return private(make_response(jsonify(error=e.description),422))
            raise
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

def has_table(c,t):
    return c.execute("SELECT to_regclass(%s) AS t",(t,)).fetchone()["t"] is not None

def people_source(c):
    """One existing database: include the supplemental no-direct-share cohort."""
    a=f"SELECT {OWNER_FIELDS},true from_owner FROM eierskap.person_arsdata_2025"
    if has_table(c,"eierskap.utenaksjer_2025"):
        a+=f" UNION ALL SELECT {OWNER_FIELDS},false from_owner FROM eierskap.utenaksjer_2025"
    return "("+a+") p"

def marked(c,rows):
    if not rows or not has_table(c,"eierskap.merke_2025"):return rows
    ids=list({r["id"] for r in rows})
    by=defaultdict(list)
    for r in c.execute("SELECT id,merke FROM eierskap.merke_2025 WHERE id=ANY(%s)",(ids,)).fetchall():
        if r["merke"] and r["merke"] not in by[r["id"]]:by[r["id"]].append(r["merke"])
    return [{**r,"marks":by[r["id"]]} for r in rows]

def owner_hits(c,words):
    source=people_source(c);can_mark=has_table(c,"eierskap.merke_2025")
    where=[];args=[]
    for w in words:
        if re.fullmatch(r"(18|19|20)\d\d",w):
            where.append("ident::text=%s");args.append(w)
        else:
            where.append("(strpos(n,%s)>0"+(" OR id IN (SELECT id FROM eierskap.merke_2025 WHERE strpos(lower(merke),%s)>0)" if can_mark else "")+")")
            args.append(w)
            if can_mark:args.append(w)
    rows=c.execute(f"""SELECT p.*,count(*) OVER(PARTITION BY n,ident,from_owner) AS key_count FROM {source}
        WHERE {' AND '.join(where)} ORDER BY (n=%s) DESC,n,id LIMIT %s""",
        (*args," ".join(w for w in words if not re.fullmatch(r"(18|19|20)\d\d",w)),LIMIT+1)).fetchall()
    return marked(c,rows)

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

def groups(owners,taxes,occs,aliases=None):
    """Display grouping, not a permanent merge of database identities."""
    aliases=aliases or {}
    g=defaultdict(lambda:{"owner":[],"tax":[],"occ":[]})
    def add(kind,row,key):
        mapped=aliases.get(key,key)
        g[mapped][kind].append({**row,"_alias_from":key[0]} if mapped!=key else row)
    for o in owners:add("owner",o,key_owner(o))
    for t in taxes:add("tax",t,key_tax(t))
    for y in occs:add("occ",y,key_tax(y))
    return g


def group_card(k,group):
    n,b=k;o,t,y=group["owner"],group["tax"],group["occ"]
    real_owner=[r for r in o if r.get("from_owner",True)]
    marks=sorted({m for r in o for m in r.get("marks",[])})
    labels=[]
    if t:labels.append("Skatt")
    if real_owner:labels.append("Eierskap")
    if y:labels.append("Yrke")
    if marks:labels.extend(marks)
    if o and not real_owner and not marks:labels.append("Personindeks 2025")
    count=max([len(real_owner),*[r.get("key_count",1) for r in real_owner]])
    tax_count=max([len(t),*[r.get("key_count",1) for r in t]])
    if count>1 or tax_count>1:note="Flere kandidater med samme navn og fødselsår – åpne gruppen for kontroll."
    elif any(r.get("_alias_from") for r in o+y+t):note="NHH-kildene har samsvarende navn, inntekt og formue i 2025. Fødselsår fra det kjente treffet."
    elif len(labels)>1:note="Samlet visning av identisk navn og fødselsår. Koblingens sikkerhet vises på profilen."
    else:note="Navn og fødselsår fra tilgjengelig kilde."
    name=next((r.get("navn") for r in t+y if r.get("navn") and not r["navn"].isupper() and not r.get("_alias_from")),None) or display(n)
    return dict(name=name,birth=b,id=n,kind="group",owner_id=str(real_owner[0]["id"]) if count==1 and len(real_owner)==1 else None,
                tax_key=n if t else None,source=" · ".join(dict.fromkeys(labels)),match_note=note,owner_candidates=count)

def combine(owners,taxes,occs):
    return [group_card(k,g) for k,g in groups(owners,taxes,occs).items() if k[0]]

def tax_for(c,n,b):
    return c.execute("SELECT navn,navn_sok,fodselsaar FROM skatt.skatt_personer WHERE navn_sok=%s AND fodselsaar=%s",(n,b)).fetchall()

def owners_for(c,n,b):
    return c.execute(f"SELECT {OWNER_FIELDS},true from_owner FROM eierskap.person_arsdata_2025 WHERE n=%s AND ident::text=%s",(n,str(b))).fetchall()

def indexed_people(c,n,b):
    source=people_source(c)
    where="p.n=%s AND ident::text=%s" if b is not None else "p.n=%s AND coalesce(ident::text,'') !~ '^(18|19|20)[0-9]{2}$'"
    params=(n,str(b)) if b is not None else (n,)
    return marked(c,c.execute(f"SELECT p.* FROM {source} WHERE {where} ORDER BY from_owner DESC,id",params).fetchall())


def occupations_for(c,n,b,only_linked=False):
    where="fodselsaar=%s" if b is not None else "(fodselsaar IS NULL OR fodselsaar NOT BETWEEN 1800 AND 2025)"
    params=(n,b) if b is not None else (n,)
    rows=c.execute(f"""SELECT yrke,firma,rolle,kilder,koblet,avvik,inntekt,formue,skatt
         FROM skatt.yrkesoek_2025 WHERE navn_sok=%s AND {where}
         ORDER BY yrke,firma""",params).fetchall()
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
    relevant=[r for r in history if r["year"]==YEAR]
    # Published tax-list values take precedence, and disagreements within the same
    # evidence tier remain unknown. Null is never treated as zero.
    official=[r for r in relevant if r.get("source") in ("VG","BA")]
    used=official or relevant
    if used:
        def unique(field):
            values={r[field] for r in used if r.get(field) is not None}
            return next(iter(values)) if len(values)==1 else None
        return tuple(unique(k) for k in ("income","wealth","tax"))
    relevant=[(money(r["inntekt"]),money(r["formue"]),money(r["skatt"])) for r in occ_rows if not r["avvik"]]
    return next(iter(set(relevant))) if len(set(relevant))==1 else (None,None,None)

def real_wealth(owners,people,tax_wealth):
    """Same 2025 estimate as the legacy ranking: wealth + stored gain, else share value.
    The stored gain already subtracts estimated tax value of shares, avoiding double counting.
    Never combine a separate unconfirmed tax candidate with an owner value.
    """
    if len(owners)>1:return None,"Flere eierkandidater; ingen samlet formue beregnet."
    r=owners[0] if len(owners)==1 else (people[0] if len(people)==1 else None)
    if r:
        w,g,v=(number(r.get(k)) for k in ("wealth","gain","val"))
        if w is not None:
            if g is not None:
                note="Rikekartets modell: skattbar formue "+format(round(w),",").replace(","," ")+" + merverdi "+format(round(g),",").replace(","," ")+" kr. Merverdi trekker fra anslått skatteverdi av aksjene."
                if tax_wealth is not None and round(w)!=tax_wealth:note+=" Skatteverdien i eiermodellen avviker fra den separate skattelisteraden."
                if r.get("posts") and r.get("n_val")!=r.get("posts"):note+=" Ufullstendig verdidekning."
                return round(w+g),note
            return round(w),"Kun skattbar formue i eiergrunnlaget; beregnet merverdi mangler."
        if v is not None and len(owners)==1:
            note="Kun modellens aksjeverdi; ingen koblet skattbar formue."
            if r.get("posts") and r.get("n_val")!=r.get("posts"):note+=" Ufullstendig verdidekning."
            return round(v),note
    if not owners and tax_wealth is not None:
        return tax_wealth,"Kun skattbar formue; ingen sikker aksjeverdi."
    return None,"Mangler tilstrekkelig grunnlag for formuesanslag."

def wealth_gap(owners,people,tax_wealth,real,ambiguous=False):
    """Compare only when the model has the same tax baseline and an actual gain.
    Percent is points relative to positive tax wealth, not a ratio. Missing
    share valuation must not look like a confirmed zero discrepancy.
    """
    r=owners[0] if len(owners)==1 else (people[0] if not owners and len(people)==1 else None)
    if ambiguous or r is None or len(owners)!=1 or tax_wealth is None or real is None or not r.get("posts") or r.get("n_val")!=r.get("posts") or r.get("n_gain")!=r.get("posts"):
        return None,None,"Mangler sammenlignbart skatte- og verdigrunnlag."
    if r.get("usikker") or str(r.get("taxmatch") or "").lower() in ("","false","f","0") or number(r.get("val")) is None or money(r.get("wealth"))!=tax_wealth or number(r.get("gain")) is None:
        return None,None,"Skattekobling, skattegrunnlag eller beregnet merverdi mangler, er usikkert eller avviker."
    gap=real-tax_wealth
    pct=round(100*gap/tax_wealth,6) if tax_wealth>0 else None
    note="Reell formue (est.) minus skattbar formue. Prosent av positiv skattbar formue."
    if r.get("posts") and r.get("n_val")!=r.get("posts"):note+=" Ufullstendig verdidekning."
    if pct is None:note+=" Prosent er ikke definert ved null eller negativ skattbar formue."
    return gap,pct,note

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
    selected=None
    if kind=="owner":
        selected=c.execute(f"SELECT {OWNER_FIELDS},true from_owner FROM eierskap.person_arsdata_2025 WHERE id=%s AND ident::text=%s",(int(id_),str(b))).fetchone()
        if not selected:abort(404)
        n=norm(selected["n"])
    else:n=norm(id_)
    aliases=nhh_matching.load(c,sys.modules[__name__])
    canonical=aliases.get((n,b))
    if canonical and selected is None:n,b=canonical
    linked_aliases=[k for k,v in aliases.items() if v==(n,b)]
    people=indexed_people(c,n,b)
    for an,ab in linked_aliases:
        people.extend({**r,"_alias_from":an} for r in indexed_people(c,an,ab) if not r["from_owner"])
    candidates=[r for r in people if r["from_owner"]]
    # An owner chosen explicitly from an ambiguous group can be inspected, but other sources stay separate.
    o=next(iter(candidates)) if len(candidates)==1 else selected
    trows=tax_for(c,n,b) if b is not None else []
    occ=occupations_for(c,n,b)
    for an,ab in linked_aliases:
        occ.extend({**r,"_alias_from":an} for r in occupations_for(c,an,ab))
    if not people and not trows and not occ:abort(404)
    t=trows[0] if len(trows)==1 else None
    name=next((r["navn"] for r in trows if r["navn"] and not r["navn"].isupper()),None) or display(n)
    separate_selected=selected is not None and len(candidates)>1
    history=tax_history(c,n,b) if t and not separate_selected else []
    # Keep all media-list values distinct, preserving source and year.
    active_occ=occ if not separate_selected else []
    for x in active_occ:
        if not x["avvik"] and any(x[k] is not None for k in ("inntekt","formue","skatt")):
            history.append(dict(year=2025,income=money(x["inntekt"]),wealth=money(x["formue"]),tax=money(x["skatt"]),source=x["kilder"] or "Yrkesliste"))
    # An NHH-only input contains published income/wealth but not necessarily assessed tax.
    supplemental=[r for r in people if any("nhh" in m.casefold() for m in r.get("marks",[]))]
    if not any(r["year"]==YEAR for r in history) and len(supplemental)==1 and not separate_selected:
        r=supplemental[0]
        if r.get("income") is not None or r.get("wealth") is not None:
            history.append(dict(year=YEAR,income=money(r.get("income")),wealth=money(r.get("wealth")),tax=None,source="NHH-merket personindeks"))
    income,wealth,tax=exact_metrics(history,[])
    year_rows=[r for r in history if r["year"]==YEAR]
    official=[r for r in year_rows if r["source"] in ("VG","BA")]
    wage,wage_note,wage_method=select_wage(b,
        [r.get("wage_est") for r in official],
        [money(r.get("wage")) for r in ([selected] if separate_selected else people)],
        official or year_rows,
        ambiguous=not separate_selected and (len(candidates)>1 or len(trows)>1))
    hs,more=holdings(c,o) if o else ([],False)
    version=str(c.execute("SELECT updated FROM eierskap.status_2025").fetchone()["updated"])
    marks=sorted({m for r in people if not separate_selected or r["id"]==selected["id"] for m in r.get("marks",[])})
    occupations=[dict(occupation=x["yrke"],firm=x["firma"],role=x["rolle"],source=x["kilder"],conflict=bool(x["avvik"])) for x in active_occ]
    for mark in marks:
        parts=mark.split(" · ",1)
        occupations.append(dict(occupation=parts[-1],firm=parts[0] if len(parts)>1 else None,role=None,source="NHH / K7-listen" if "nhh" in mark.casefold() else "Kildemerke i Prisanalyse",conflict=False))
    sources=[]
    if t:sources.append("Skattelister")
    if candidates:sources.append("Aksjonærregisteret")
    if active_occ:sources.append("Yrkesopplysninger")
    if marks:sources.extend(marks)
    if not sources:sources.append("Personindeks 2025")
    if separate_selected:note="Valgt eierkandidat. Andre personer med identisk navn og fødselsår er ikke slått sammen."
    elif len(candidates)>1 or len(trows)>1:note="Flere kandidater med samme navn og fødselsår. Tall fra usikre eierposter summeres ikke; velg en eierkandidat nedenfor."
    elif linked_aliases:note="NHH-oppføringer er samlet fordi navnevariant, inntekt og formue samsvarer i 2025. Fødselsåret kommer fra det kjente treffet; kildene er beholdt."
    elif len(sources)>1 and not (o and t and o["taxmatch"] not in (None,False,"")):note="Samlet visning basert på identisk fullt navn og fødselsår. Kildeidentiteten er ikke uavhengig bekreftet."
    else:note="Kildeopplysningene vises separat; beregnet aksjeverdi er ikke skattemessig formue."
    if b is None:note="Fødselsår mangler. Ikke slått sammen med personer med kjent fødselsår."
    metric_source="Skattelister 2025 (VG/BA)" if any(r["year"]==2025 and r["source"] in ("VG","BA") for r in history) else "Kildebelagte personopplysninger 2025" if any(r["year"]==2025 for r in history) else "Ingen skatteoppføring for 2025"
    if len({(r["income"],r["wealth"],r["tax"]) for r in history if r["year"]==2025})>1:metric_source += " · se eventuelle kildeavvik i tabellen"
    alternatives=[dict(name=display(r["n"]),birth=b,id=str(r["id"]),kind="owner",source="Aksjonærregisteret",match_note="Åpne bare denne eierkandidaten.") for r in candidates] if len(candidates)>1 and not separate_selected else []
    real,rnote=real_wealth([o] if separate_selected and o else candidates,people,wealth)
    gap,gap_pct,gap_note=wealth_gap([o] if separate_selected and o else candidates,people,wealth,real,ambiguous=separate_selected or len(trows)>1)
    return dict(name=name,birth=b,source=" · ".join(dict.fromkeys(sources)),match_note=note,metric_source=metric_source,real_wealth_note=rnote,wage_note=wage_note,wage_method=wage_method,
        metrics=dict(wage=wage,income=income,wealth=wealth,tax=tax,share_value=money(o["val"]) if o else None,real_wealth=real,wealth_gap=gap,wealth_gap_pct=gap_pct),wealth_gap_note=gap_note,
        tax_history=history,occupations=occupations,owner_candidates=alternatives,holdings=hs,holdings_more=more,version=version,coverage=coverage(o))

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
        sort=request.args.get("sort","name");dir_=request.args.get("dir","asc")
        try:page=int(request.args.get("page","0"))
        except ValueError:abort(400)
        if sort not in search_table.SORTS or dir_ not in ("asc","desc") or not 0<=page<=400:abort(400)
        filters={}
        for k in ("gap_min","gap_max","pct_min","pct_max"):
            raw=request.args.get(k,"")
            if raw:
                v=number(raw)
                if v is None or abs(v)>1e16:abort(400)
                filters[k]=v
        if any(filters.get(a,-math.inf)>filters.get(b,math.inf) for a,b in (("gap_min","gap_max"),("pct_min","pct_max"))):abort(400)
        if not words or all(re.fullmatch(r"(18|19|20)\d\d",w) for w in words):
            return dict(hits=[],total=0,page=0,page_size=search_table.PAGE_SIZE,more=False,sort=sort,direction=dir_)
        with db() as c:
            start(c)
            return search_table.table(c,sys.modules[__name__],words,sort,dir_,page,filters)
    
    @bp.get("/api/portal/person")
    @guard
    def portal_person():
        kind=request.args.get("kind");id_=request.args.get("id","");b=birth(request.args.get("birth"))
        if kind not in ("owner","tax","occupation","group") or (not b and kind!="group") or not 1<=len(id_)<=125 or (kind=="owner" and not re.fullmatch(r"[1-9][0-9]{0,8}",id_)):abort(400)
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

    portal_companies.register(bp,sys.modules[__name__])
    from portal_advanced_rank import register as register_advanced_rank
    register_advanced_rank(bp)
    import portal_company_stats, portal_owner_stats
    portal_company_stats.register(bp,sys.modules[__name__])
    portal_owner_stats.register(bp,sys.modules[__name__])
    import portal_tax_select
    portal_tax_select.register(bp,sys.modules[__name__])
