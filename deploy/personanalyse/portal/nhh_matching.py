"""Virtual NHH name/amount matching, no writes or persistent identity links."""
from collections import defaultdict
from decimal import Decimal, InvalidOperation
import re

def tokens(name):
    return re.findall(r"[^\W_]+",str(name).casefold(),flags=re.UNICODE)

def compatible(a,b):
    """Allow omitted or shortened given/middle names; require full surname and full given token."""
    a,b=tokens(a),tokens(b)
    if len(a)<2 or len(b)<2:return False
    if a[-1]!=b[-1]:return False
    short,long=(a,b) if len(a)<=len(b) else (b,a)
    if len(short[0])<2:return False
    if short[0] not in long[:-1]:return False
    i=0
    for t in long[:-1]:
        if i<len(short)-1 and (short[i]==t or (i>0 and len(short[i])==1 and t.startswith(short[i]))):i+=1
    return i==len(short)-1

def pair(r):
    try:
        a,b=Decimal(str(r["income"])),Decimal(str(r["wealth"]))
        if not (a.is_finite() and b.is_finite()) or (a==0 and b==0):return None
        return a,b
    except (InvalidOperation,KeyError,TypeError,ValueError):return None

def resolve(m,known,unknown):
    by=defaultdict(set)
    for r in known:
        k=(m.norm(r["n"]),m.birth(r["ident"]))
        p=pair(r)
        if k[0] and k[1] is not None and p is not None:by[p].add(k)
    unknown_groups=defaultdict(list)
    for r in unknown:
        n=m.norm(r["n"])
        if n:unknown_groups[n].append(r)
    result={}
    for n,rows in unknown_groups.items():
        if any(r.get("blocked") for r in rows):continue
        pp={pair(r) for r in rows}
        if len(pp)!=1 or None in pp:continue
        p=next(iter(pp))
        candidates={k for k in by.get(p,()) if compatible(n,k[0])}
        if len(candidates)==1:result[(n,None)]=next(iter(candidates))
    return result

def load(c,m):
    if not m.has_table(c,"eierskap.merke_2025"):return {}
    source=m.people_source(c)
    p=c.execute(f"""SELECT DISTINCT p.n,p.ident,p.income,p.wealth,p.from_owner
        FROM {source} JOIN eierskap.merke_2025 mk USING(id)
        WHERE strpos(lower(mk.merke),'nhh')>0""").fetchall()
    known=[r for r in p if m.birth(r["ident"]) is not None]
    unknown=[{**r,"blocked":r["from_owner"]} for r in p if m.birth(r["ident"]) is None]
    # Restrict to NHH-sourced occupational records with unknown birth year.
    rows=c.execute("""SELECT navn_sok n,inntekt income,formue wealth,avvik
        FROM skatt.yrkesoek_2025
        WHERE (fodselsaar IS NULL OR fodselsaar NOT BETWEEN 1800 AND 2025)
          AND (strpos(lower(coalesce(firma,'')),'nhh')>0
            OR strpos(lower(coalesce(firma,'')),'norges handelshøyskole')>0)""").fetchall()
    unknown.extend({**r,"blocked":bool(r["avvik"])} for r in rows)
    # If another unknown-year source for this key disagrees or lacks the two amounts,
    # don't move the whole group automatically.
    names=list({r["n"] for r in unknown if r.get("n")})
    if names:
        extra=c.execute("""SELECT navn_sok n,inntekt income,formue wealth,avvik
            FROM skatt.yrkesoek_2025 WHERE navn_sok=ANY(%s)
              AND (fodselsaar IS NULL OR fodselsaar NOT BETWEEN 1800 AND 2025)""",(names,)).fetchall()
        unknown.extend({**r,"blocked":bool(r["avvik"])} for r in extra)
    return resolve(m,known,unknown)

def canonical_keys(keys,aliases):
    visible={aliases.get(k,k) for k in keys}
    lookup=visible|{k for k,v in aliases.items() if v in visible}
    return visible,lookup
