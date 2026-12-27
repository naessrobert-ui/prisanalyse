"""Read-only company search and ownership views for the private Skatt portal."""
from __future__ import annotations
from collections import defaultdict
from math import isfinite
import re

from flask import request, abort
from psycopg import sql
from psycopg.rows import dict_row

YEAR = 2025
PAGE = 50
ORG = re.compile(r"^[0-9]{9}$")
SORTS = {
    "name": "lower(e.navn)", "org": "v.org", "industry": "e.naeringskode",
    "municipality": "e.kommunenummer", "value": "v.val", "sales": "v.sales",
    "ebit": "v.ebit", "profit": "v.profit", "equity": "v.equity",
}
METRICS = ("value","sales","ebit","profit","equity")
OWNER_PAGE = 100
# A bounded graph traversal. These limits control query time and are surfaced in UI.
MAX_PARENT_COMPANIES = 20
MAX_DEPTH = 4
MAX_PATHS = 500
PER_PARENT = 50

def textparam(args, key, maxlen=100):
    val = str(args.get(key, "")).strip()
    if len(val)>maxlen: abort(400, description="For langt søkefelt.")
    return val

def intparam(args,key,default=0,maximum=1000):
    try: n=int(args.get(key,default))
    except (ValueError,TypeError): abort(400)
    if not 0<=n<=maximum: abort(400)
    return n

def rangeparam(args,key):
    raw=textparam(args,key,32).replace(",",".")
    if not raw:return None
    try:n=float(raw)
    except ValueError:abort(422,description="Ugyldig beløp.")
    if not isfinite(n) or abs(n)>1e15:abort(422,description="Ugyldig beløp.")
    return n

def municipalities(query):
    """Accept exact code or a name from the app's committed municipality data."""
    if re.fullmatch(r"[0-9]{4}",query):return [query]
    try:
        from fylke_registry import _kommunenavn_kart
        table=_kommunenavn_kart()
    except (ImportError, OSError):
        table={}
    if not table:
        table={"0301":"Oslo","4601":"Bergen","5001":"Trondheim","1103":"Stavanger"}
    q=query.casefold()
    exact=[k for k,v in table.items() if str(v).casefold()==q]
    return exact or [k for k,v in table.items() if q in str(v).casefold()]

def municipality_name(code):
    try:
        from fylke_registry import kommune_navn
        return kommune_navn(code)
    except (ImportError,OSError):
        return None

def company_join(c):
    """Use the native entity key type so exact and page joins can use its index."""
    r=c.execute("""SELECT data_type FROM information_schema.columns
                   WHERE table_schema='public' AND table_name='entity' AND column_name='orgnr'""").fetchone()
    if r and r["data_type"] in ("bigint","integer","smallint","numeric","decimal"):
        # Ranking orgs are strings; guard conversion of malformed source IDs.
        return "e.orgnr = CASE WHEN v.org ~ '^[0-9]{9}$' THEN v.org::bigint END"
    return "e.orgnr = v.org"

def named_company(m,r):
    org=str(r["org"])
    code=r.get("municipality")
    return {
        "org":org,
        "name":r.get("name") or org,
        "industry":r.get("industry"),"municipality":code,
        "municipality_name":municipality_name(code) if code else None,
        "orgform":r.get("orgform"),"ranked":bool(r.get("ranked")),
        "value":m.money(r.get("value")),"sales":m.money(r.get("sales")),
        "ebit":m.money(r.get("ebit")),"profit":m.money(r.get("profit")),
        "equity":m.money(r.get("equity")),
        "value_note":m.valuation_note({"val":r.get("value"),"bors":r.get("bors"),"modell":r.get("modell")}),
    }

def search_companies(c,m,args):
    q=textparam(args,"q")
    industry=textparam(args,"industry",50)
    kommune=textparam(args,"municipality",80)
    scope=textparam(args,"scope",15) or "model"
    sort=textparam(args,"sort",20) or "value"
    direction=textparam(args,"dir",5) or "desc"
    page=intparam(args,"page",maximum=40000)
    if scope not in ("model","registry") or sort not in SORTS or direction not in ("asc","desc"):
        abort(422,description="Ugyldig sortering eller utvalg.")
    if scope=="registry" and len(q)<2 and not kommune and not industry:
        abort(422,description="Velg navn, organisasjonsnummer, næring eller kommune for søk i hele registeret.")
    if q and len(q)<2:
        abort(422,description="Skriv minst to tegn i navnesøket.")
    where=[]; params=[]
    if industry:
        # Accept code/prefix or existing common-name dictionary when available.
        if not re.fullmatch(r"[0-9.]{1,7}",industry):
            try:
                from Fastapi_Backend import resolve_naeringskode_prefix
                industry=str(resolve_naeringskode_prefix(industry))
            except ImportError: pass
        if not re.fullmatch(r"[0-9.]{1,7}",industry):
            abort(422,description="Bruk en næringskode (f.eks. 68, 47.11 eller 03).")
        prefix=industry.replace(".","")
        where.append("regexp_replace(coalesce(e.naeringskode::text,''),'[^0-9]','','g') LIKE %s")
        params.append(prefix+"%")
    if kommune:
        codes=municipalities(kommune)
        if not codes:abort(422,description="Ukjent kommune. Bruk kommunenavn eller firesifret kommunenummer.")
        where.append("lpad(e.kommunenummer::text,4,'0')=ANY(%s)")
        params.append(codes)
    if q:
        digits=re.sub(r"[ .-]","",q)
        if ORG.fullmatch(digits):
            if scope=="model":where.append("v.org=%s")
            else:where.append("e.orgnr=%s")
            params.append(digits)
        else:
            for term in q.casefold().split():
                where.append("strpos(lower(coalesce(e.navn,'')),%s)>0")
                params.append(term)
    for name in ("sales","ebit","value"):
        low=rangeparam(args,"min_"+name); high=rangeparam(args,"max_"+name)
        if low is not None and high is not None and low>high:
            abort(422,description="Minimum er større enn maksimum.")
        for op,x in ((">=",low),("<=",high)):
            if x is not None:
                where.append(f"{SORTS[name]} {op} %s")
                params.append(x)
    clause=" WHERE "+" AND ".join(where) if where else ""
    join=company_join(c)
    # e.navn etc are known registry columns; v is the existing audited 2025 ranking source.
    meta="e.navn name,e.naeringskode::text industry,e.kommunenummer::text municipality,e.orgform::text orgform"
    rank="v.org IS NOT NULL ranked,v.val value,v.sales,v.ebit,v.profit,v.equity,v.bors,v.modell"
    org="v.org" if scope=="model" else "e.orgnr::text"
    sortexpr=org if sort=="org" else SORTS[sort]
    sortsql=f"{sortexpr} {direction.upper()} NULLS LAST,{org} ASC"
    # Fast unfiltered/numeric-filtered model route: rank and page before metadata join.
    need_metadata=bool(q and not ORG.fullmatch(re.sub(r"[ .-]","",q)) or industry or kommune or sort in ("name","industry","municipality"))
    if scope=="model" and not need_metadata:
        total=c.execute("SELECT count(*) n FROM eierskap.selskapsverdi_2025 v"+clause,params).fetchone()["n"]
        page=min(page,max(0,(total-1)//PAGE))
        query=f"""WITH chosen AS (
            SELECT v.* FROM eierskap.selskapsverdi_2025 v {clause}
            ORDER BY {sortsql} LIMIT %s OFFSET %s
        ) SELECT v.org,{meta},{rank} FROM chosen v LEFT JOIN public.entity e ON {join}
        ORDER BY {sortsql}"""
    else:
        base=("eierskap.selskapsverdi_2025 v LEFT JOIN public.entity e ON "+join if scope=="model"
              else "public.entity e LEFT JOIN eierskap.selskapsverdi_2025 v ON v.org=e.orgnr::text")
        total=c.execute("SELECT count(*) n FROM "+base+clause,params).fetchone()["n"]
        page=min(page,max(0,(total-1)//PAGE))
        query=f"SELECT {org} org,{meta},{rank} FROM {base}{clause} ORDER BY {sortsql} LIMIT %s OFFSET %s"
    rows=c.execute(query,(*params,PAGE,page*PAGE)).fetchall()
    return {"hits":[named_company(m,r) for r in rows],"total":int(total),"page":page,"page_size":PAGE,
            "more":(page+1)*PAGE<total,"sort":sort,"direction":direction,"scope":scope,"year":YEAR}

def company_meta(c,m,org):
    # Use entity and ranking independently; even an unranked registry company has a profile.
    e=c.execute("""SELECT orgnr::text org,navn name,naeringskode::text industry,
             kommunenummer::text municipality,orgform::text orgform
             FROM public.entity WHERE orgnr=%s LIMIT 1""",(org,)).fetchone()
    ranking=m.ranking(c,[org]).get(org)
    if not e and not ranking:abort(404)
    meta=dict(e or {"org":org,"name":org})
    r=ranking or {}
    meta.update(value=r.get("val"),sales=r.get("sales"),ebit=r.get("ebit"),profit=r.get("profit"),
                equity=r.get("equity"),ranked=bool(ranking),bors=r.get("bors"),modell=r.get("modell"))
    return named_company(m,meta),ranking

def latest_accounts(c,m,org):
    # Only the known regnskap_siste columns; never overwrite 2025 model numbers.
    if not m.has_table(c,"public.regnskap_siste"):return []
    try:
        with c.transaction():
            rows=c.execute("""SELECT regnskapsaar aar,sum_driftsinntekter sales,driftsresultat ebit,
                aarsresultat profit,sum_egenkapital equity,sum_eiendeler assets
                FROM public.regnskap_siste WHERE orgnr=%s ORDER BY regnskapsaar DESC NULLS LAST LIMIT 3""",(org,)).fetchall()
            return [{"aar":r["aar"],**{k:m.money(r[k]) for k in ("sales","ebit","profit","equity","assets")}}
                    for r in rows]
    except Exception:
        # The local app may expose a different account schema. Do not fabricate numbers.
        return []

def owner_query(conn,orgs,limit=OWNER_PAGE,offset=0):
    """Fetch direct owner groups in one bounded query; percentages unknown for multi-class rows."""
    from aksjonaer_routes import _load_table_columns, SHAREHOLDER_TABLE, _qualified_table
    schema,columns=_load_table_columns(conn,SHAREHOLDER_TABLE)
    def choose(*names,optional=False):
        c=next((n for n in names if n in columns),None)
        if not c and not optional:raise ValueError("Mangler aksjonærfelt")
        return sql.Identifier(c) if c else sql.SQL("NULL")
    org_col=choose("orgnr")
    year_clause=(sql.SQL("{}::int=%s").format(sql.Identifier("aar")) if "aar" in columns
                 else sql.SQL("extract(year from snapshot_date::date)=%s"))
    # Equality on native company key, no cast in predicate, for index use.
    q=sql.SQL("""WITH grouped AS (
        SELECT {org}::text target, {name}::text name, {ident}::text ident,
        {postal}::text postal, {country}::text country,
        count(*) n,max({owned})::numeric owned,max({total})::numeric total
        FROM {tbl}
        WHERE {org} IN ({keys}) AND {year}
        GROUP BY 1,2,3,4,5
    ), scored AS (
       SELECT *,CASE WHEN n=1 AND owned>=0 AND total>0 AND owned<=total THEN owned/total END share
       FROM grouped
    ), ranked AS (
       SELECT *,count(*) OVER(PARTITION BY target) all_count,
       row_number() OVER(PARTITION BY target ORDER BY share DESC NULLS LAST,name,ident,postal,country) rn
       FROM scored
    ) SELECT * FROM ranked WHERE rn>%s AND rn<=%s ORDER BY target,rn""").format(
        org=org_col,name=choose("shareholder_name"),
        ident=choose("shareholder_identifier","fodselsaar_orgnr","shareholder_birth_year_or_orgnr"),
        postal=choose("postal_place","postnr_sted","postcode_place",optional=True),
        country=choose("country_code","landkode",optional=True),
        owned=choose("shares_count","shares_owned"),total=choose("company_shares_count","company_total_shares"),
        tbl=_qualified_table(schema,SHAREHOLDER_TABLE),keys=sql.SQL(",").join([sql.Placeholder()]*len(orgs)),
        year=year_clause)
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(q,(*orgs,YEAR,offset,offset+limit)).fetchall()

def direct_owners(orgs,limit=OWNER_PAGE,offset=0):
    from aksjonaer_routes import connect_db
    with connect_db() as conn:
        conn.read_only=True
        conn.execute("SET LOCAL statement_timeout='12s'")
        return owner_query(conn,orgs,limit,offset)

def format_owner(m,row):
    ident=str(row.get("ident") or "").strip()
    name=str(row.get("name") or "").strip() or "Ukjent eier"
    country=str(row.get("country") or "").strip().upper()
    norwegian=country in ("","NO","NOR","NORGE","NORWAY")
    kind="company" if norwegian and ORG.fullmatch(ident) else "person" if m.birth(ident) is not None and len(ident)==4 else "other"
    return {"name":name,"kind":kind,"org":ident if kind=="company" else None,
            "birth":m.birth(ident) if kind=="person" else None,
            "country":country or None,"share":m.number(row.get("share")),
            "link":None,"personal_key":m.norm(name) if kind=="person" else None,
            "note":"Andel ukjent (flere aksjeklasser eller manglende aksjetall)." if row.get("share") is None else None,
            "candidate_allowed":kind=="person" and norwegian}

def add_person_links(c,m,owners):
    """Link only unique exact normalized name/year candidates. Keep candidate label."""
    pairs={(r["personal_key"],r["birth"]) for r in owners if r.get("candidate_allowed")}
    if pairs:
        ns,ys=zip(*sorted(pairs))
        raw=c.execute("""WITH k AS (SELECT * FROM unnest(%s::text[],%s::text[]) x(n,b))
            SELECT p.id,p.n,p.ident::text ident FROM eierskap.person_arsdata_2025 p
            JOIN k ON p.n=k.n AND p.ident::text=k.b""",(list(ns),[str(y) for y in ys])).fetchall()
        by=defaultdict(set)
        for r in raw:by[(m.norm(r["n"]),m.birth(r["ident"]))].add(r["id"])
    else:by={}
    for r in owners:
        allowed=r.pop("candidate_allowed",False)
        key=r.pop("personal_key",None)
        if allowed and len(by.get((key,r["birth"]),()))==1:
            r["link"]={"kind":"group","id":key,"birth":r["birth"]}
            r["link_note"]="Samme navn og fødselsår (kandidat, ikke bekreftet identitet)."
        elif r["kind"]=="person":
            r["link_note"]="Ingen entydig personkobling."

def owner_rows(m,raw,value):
    rows=[]
    for row in raw:
        r=format_owner(m,row)
        r["owner_value"]=m.product(r["share"],value)
        rows.append(r)
    return rows

def company_profile(c,m,org,page=0):
    meta,ranking=company_meta(c,m,org)
    # A failure to fetch ownership is made explicit, not interpreted as absence.
    raw=None; children=None; child_warning=None; owner_warning=None
    try:
        raw=direct_owners([org],OWNER_PAGE,page*OWNER_PAGE)
        if page and not raw:
            first=direct_owners([org],1)
            total=int(first[0]["all_count"]) if first else 0
            page=max(0,(total-1)//OWNER_PAGE)
            raw=direct_owners([org],OWNER_PAGE,page*OWNER_PAGE)
    except Exception:owner_warning="Eierregisteret svarte ikke. Prøv på nytt."
    owners=owner_rows(m,raw or [],meta["value"])
    try:
        with c.transaction():add_person_links(c,m,owners)
    except Exception:
        for r in owners:
            r.pop("personal_key",None);r.pop("candidate_allowed",None)
            r["link"]=None;r["link_note"]="Personkoblingen kunne ikke kontrolleres."
    try:
        edges=m.direct_graph(org)
        with c.transaction():
            children=m.eiertre(c,org,0,"2025",edges)
    except Exception:child_warning="Underliggende selskaper kunne ikke hentes. Prøv på nytt."
    owner_total=int(raw[0]["all_count"]) if raw else 0
    return {"company":meta,"ranking":ranking,"accounts":m.raw_accounts(org),
            "latest_accounts":latest_accounts(c,m,org),"owners":owners,
            "owner_total":owner_total if raw is not None else None,"owner_page":page,"owner_page_size":OWNER_PAGE,
            "owner_more":(page+1)*OWNER_PAGE<owner_total,"owner_warning":owner_warning,
            "children":children,"child_warning":child_warning,"year":YEAR}

def trace_indirect(m,org,fetch):
    """Trace individual *paths*, never sum overlapping or uncertain paths."""
    frontier=[(org,[org],1.0,[])]
    out=[];truncated=False;uncertain=0;cycles=0;examined=0
    cache={}
    for depth in range(MAX_DEPTH):
        need=[]
        for target,_,_,_ in frontier:
            if target not in cache and target not in need:need.append(target)
        if len(cache)+len(need)>MAX_PARENT_COMPANIES:
            need=need[:max(0,MAX_PARENT_COMPANIES-len(cache))]
            truncated=True
        if need:
            rows=fetch(need,PER_PARENT)
            cache.update({k:[] for k in need})
            for r in rows:cache[r["target"]].append(r)
            if any(r["all_count"]>PER_PARENT for r in rows):truncated=True
        next_frontier=[]
        for target,path,share,names in frontier:
            if target not in cache:truncated=True;continue
            for row in cache[target]:
                r=format_owner(m,row)
                a=r["share"]
                if a is None or a<=0 or a>1:
                    uncertain+=1;continue
                combined=share*a
                if r["kind"]=="company":
                    parent=r["org"]
                    if parent in path:cycles+=1;continue
                    if depth+1>=MAX_DEPTH:truncated=True;continue
                    if len(next_frontier)<MAX_PATHS:
                        next_frontier.append((parent,path+[parent],combined,names+[r["name"]]))
                    else:truncated=True
                elif r["kind"]=="person" and len(path)>1:
                    if len(out)>=MAX_PATHS:truncated=True;continue
                    r["path_orgs"]=path[1:]
                    r["path_names"]=names
                    r["effective_share"]=combined
                    out.append(r)
        examined=len(cache)
        frontier=next_frontier
        if not frontier:break
    out.sort(key=lambda r:(-r["effective_share"],r["name"].casefold(),r["path_orgs"]))
    return {"paths":out,"truncated":truncated,"uncertain_edges":uncertain,"cycles":cycles,"companies_examined":examined,
            "max_depth":MAX_DEPTH,"per_parent":PER_PARENT,"max_companies":MAX_PARENT_COMPANIES,"max_paths":MAX_PATHS}

def register(bp,m):
    @bp.get("/api/portal/bedrifter")
    @m.guard
    def portal_companies_search():
        with m.db() as c:
            m.start(c)
            return search_companies(c,m,request.args)

    @bp.get("/api/portal/bedrift")
    @m.guard
    def portal_company_profile():
        org=textparam(request.args,"org",9)
        if not ORG.fullmatch(org):abort(400)
        page=intparam(request.args,"page",maximum=10000)
        with m.db() as c:
            m.start(c)
            return company_profile(c,m,org,page)

    @bp.get("/api/portal/bedrift/indirekte")
    @m.guard
    def portal_indirect_owners():
        org=textparam(request.args,"org",9)
        if not ORG.fullmatch(org):abort(400)
        # The graph lookup uses the existing shareholder database, then a bounded
        # batch against the portal DB. It never writes or calls external services.
        data=trace_indirect(m,org,direct_owners)
        with m.db() as c:
            m.start(c)
            meta,_=company_meta(c,m,org)
            for r in data["paths"]:r["path_value"]=m.product(r["effective_share"],meta["value"])
            try:
                with c.transaction():add_person_links(c,m,data["paths"])
            except Exception:
                for r in data["paths"]:
                    r.pop("personal_key",None);r.pop("candidate_allowed",None)
                    r["link"]=None;r["link_note"]="Personkoblingen kunne ikke kontrolleres."
        return data
