"""Full-cohort, read-only portal search summary and stable global sorting."""
from collections import defaultdict
import nhh_matching
from flask import abort
import re

MAX_KEYS=20000
PAGE_SIZE=50
SORTS=("name","birth","occupation","wage","income","wealth","tax","share_value","real_wealth")

def search_keys(c,m,words):
    can_mark=m.has_table(c,"eierskap.merke_2025")
    sources=[]
    wp=[];ap=[];wt=[];at=[];wy=[];ay=[]
    for w in words:
        if re.fullmatch(r"(18|19|20)\d\d",w):
            wp.append("ident::text=%s");ap.append(w)
            wt.append("fodselsaar=%s");at.append(int(w))
            wy.append("fodselsaar=%s");ay.append(int(w))
        else:
            wp.append("(strpos(n,%s)>0"+(" OR id IN (SELECT id FROM eierskap.merke_2025 WHERE strpos(lower(merke),%s)>0)" if can_mark else "")+")")
            ap.append(w)
            if can_mark:ap.append(w)
            wt.append("strpos(navn_sok,%s)>0");at.append(w)
            wy.append("strpos(navn_sok,%s)>0 OR strpos(lower(coalesce(yrke,'')||' '||coalesce(firma,'')||' '||coalesce(rolle,'')),%s)>0");ay.extend((w,w))
    psource=m.people_source(c)
    sources.append(c.execute(f"SELECT DISTINCT n,ident::text ident FROM {psource} WHERE {' AND '.join('('+x+')' for x in wp)} LIMIT %s",(*ap,MAX_KEYS+1)).fetchall())
    sources.append(c.execute(f"SELECT DISTINCT navn_sok AS n,fodselsaar::text ident FROM skatt.skatt_personer WHERE {' AND '.join('('+x+')' for x in wt)} LIMIT %s",(*at,MAX_KEYS+1)).fetchall())
    sources.append(c.execute(f"SELECT DISTINCT navn_sok AS n,fodselsaar::text ident FROM skatt.yrkesoek_2025 WHERE {' AND '.join('('+x+')' for x in wy)} LIMIT %s",(*ay,MAX_KEYS+1)).fetchall())
    if any(len(x)>MAX_KEYS for x in sources):abort(422,description="For mange treff. Begrens søket til maksimalt 20 000 personer.")
    keys={(m.norm(r["n"]),m.birth(r["ident"])) for rows in sources for r in rows if m.norm(r["n"])}
    if len(keys)>MAX_KEYS:abort(422,description="For mange treff. Begrens søket til maksimalt 20 000 personer.")
    return keys

def matched_rows(c,m,keys):
    ns,bs=zip(*sorted(((n,str(b) if b is not None else "") for n,b in keys)))
    params=(list(ns),list(bs))
    source=m.people_source(c).replace(m.OWNER_FIELDS,m.OWNER_FIELDS+",wage")
    # Name and year use exactly the same key as the existing individual profile.
    owner=c.execute(f"""WITH k AS (SELECT * FROM unnest(%s::text[],%s::text[]) AS x(n,b))
        SELECT p.* FROM {source} JOIN k ON p.n=k.n AND
        CASE WHEN p.ident::text ~ '^(18|19|20)[0-9]{{2}}$' THEN p.ident::text ELSE '' END=k.b""",params).fetchall()
    owner=m.marked(c,owner)
    common="WITH k AS (SELECT * FROM unnest(%s::text[],%s::text[]) AS x(n,b)) "
    tax=c.execute(common+"""SELECT p.navn,p.navn_sok,p.fodselsaar FROM skatt.skatt_personer p JOIN k ON p.navn_sok=k.n AND (CASE WHEN p.fodselsaar BETWEEN 1800 AND 2025 THEN p.fodselsaar::text ELSE '' END)=k.b""",params).fetchall()
    occ=c.execute(common+"""SELECT p.navn,p.navn_sok,p.fodselsaar,p.yrke,p.firma,p.rolle,p.kilder,p.koblet,p.avvik,p.inntekt,p.formue,p.skatt FROM skatt.yrkesoek_2025 p JOIN k ON p.navn_sok=k.n AND (CASE WHEN p.fodselsaar BETWEEN 1800 AND 2025 THEN p.fodselsaar::text ELSE '' END)=k.b""",params).fetchall()
    hist=[]
    for table,label in (("skatt_vg","VG"),("skatt_ba","BA")):
        rows=c.execute(common+f"""SELECT DISTINCT p.navn_sok,p.fodselsaar,p.inntekt,p.formue,p.skatt,p.personinntekt_est
            FROM skatt.{table} p JOIN k ON p.navn_sok=k.n AND p.fodselsaar::text=k.b WHERE p.aar=2025""",params).fetchall()
        hist.extend({**r,"source":label} for r in rows)
    return owner,tax,occ,hist

def unique(values):
    a={v for v in values if v is not None}
    return next(iter(a)) if len(a)==1 else None

def summarize(m,keys,owners,taxes,occupations,history,aliases=None):
    aliases=aliases or {}
    groups=m.groups(owners,taxes,occupations,aliases)
    hx=defaultdict(list)
    for r in history:
        k=m.key_tax(r);hx[aliases.get(k,k)].append(r)
    out=[]
    for key in keys:
        g=groups.get(key,{"owner":[],"tax":[],"occ":[]})
        if not any(g.values()):continue
        c=m.group_card(key,g)
        allowners=g["owner"];direct=[r for r in allowners if r.get("from_owner",True)]
        o=direct[0] if len(direct)==1 else None
        taxrows=hx[key] if len(g["tax"])<=1 else []
        # If no ordinary 2025 tax source exists, keep source-specific values.
        if taxrows:
            relevant=[dict(year=2025,income=m.money(x["inntekt"]),wealth=m.money(x["formue"]),tax=m.money(x["skatt"]),source=x["source"]) for x in taxrows]
            wage=unique(m.money(r["personinntekt_est"]) for r in taxrows)
            metric_source="VG/BA 2025"
        else:
            relevant=[dict(year=2025,income=m.money(x["inntekt"]),wealth=m.money(x["formue"]),tax=m.money(x["skatt"]),source=x["kilder"] or "Yrkesliste") for x in g["occ"] if not x["avvik"]]
            wage=None
            metric_source="Yrkesliste 2025" if relevant else None
        if not relevant:
            nhh=[r for r in allowners if any("nhh" in x.casefold() for x in r.get("marks",[]))]
            if len(nhh)==1:
                r=nhh[0];relevant=[dict(year=2025,income=m.money(r.get("income")),wealth=m.money(r.get("wealth")),tax=None,source="NHH-merket personindeks")]
                metric_source="NHH-merket personindeks"
        inc,wea,tax=m.exact_metrics(relevant,[])
        # Wage is an estimate in the existing model. Do not conflate earnings or owner result with wages.
        if wage is None and not any(r.get("personinntekt_est") is not None for r in taxrows) and len(direct)<=1:
            vset=[m.money(r.get("wage")) for r in allowners]
            wage=unique(vset)
        occs=sorted({str(x["yrke"])+(" · "+str(x["firma"]) if x.get("firma") else "") for x in g["occ"] if x.get("yrke")})
        marks=sorted({x for r in allowners for x in r.get("marks",[])})
        desc="; ".join(dict.fromkeys(marks+occs)) or None
        real,rnote=m.real_wealth(direct,allowners,wea)
        c.update(occupation=desc,wage=wage,income=inc,wealth=wea,tax=tax,share_value=m.money(o["val"]) if o else None,real_wealth=real,real_wealth_note=rnote,
                 coverage=m.coverage(o),metric_source=metric_source)
        # Ambiguous ownership remains unknown, rather than add distinct candidates together.
        out.append(c)
    return out

def sort_rows(rows,col,direction):
    base=sorted(rows,key=lambda r:(str(r["name"]).casefold(),r["birth"] if r["birth"] is not None else -1,r["id"]))
    text=col in ("name","occupation")
    known=[r for r in base if r.get(col) is not None and r.get(col)!=""]
    missing=[r for r in base if r.get(col) is None or r.get(col)==""]
    known.sort(key=lambda r:str(r[col]).casefold() if text else r[col],reverse=direction=="desc")
    return known+missing

def table(c,m,words,sort,dir_,page):
    keys=search_keys(c,m,words)
    if not keys:return dict(hits=[],total=0,page=0,page_size=PAGE_SIZE,more=False,sort=sort,direction=dir_)
    aliases=nhh_matching.load(c,m)
    visible,lookup=nhh_matching.canonical_keys(keys,aliases)
    result=sort_rows(summarize(m,visible,*matched_rows(c,m,lookup),aliases=aliases),sort,dir_)
    total=len(result)
    page=min(page,max(0,(total-1)//PAGE_SIZE))
    return dict(hits=result[page*PAGE_SIZE:(page+1)*PAGE_SIZE],total=total,page=page,page_size=PAGE_SIZE,
                more=(page+1)*PAGE_SIZE<total,sort=sort,direction=dir_)
