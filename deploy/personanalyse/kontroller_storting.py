"""Skrivebeskyttet koblingskontroll: Stortinget 2025–2029 mot Prisanalyse 2025.
Ingen endring på skattesiden eller i databasen. Ingen bostedsopplysninger eksporteres.
"""
import argparse, csv, collections, os, pathlib, subprocess, re, urllib.request
import xml.etree.ElementTree as ET

SOURCE="https://data.stortinget.no/eksport/representanter?stortingsperiodeid=2025-2029"
PERIOD="2025-2029"
EXPECTED=169
UNIT="prisanalyse-pi-test.service"

def norm(s):
    return " ".join(str(s or "").casefold().split())

def parse(xml):
    root=ET.fromstring(xml)
    ns={"s":root.tag.split("}")[0].lstrip("{")}
    def get(node,key):return node.findtext("s:"+key.replace("/","/s:"),namespaces=ns)
    if get(root,"stortingsperiode_id")!=PERIOD:
        raise ValueError("Feil stortingsperiode")
    representatives=[]
    for row in root.findall("s:representanter_liste/s:representant",ns):
        if get(row,"vara_representant")!="false":continue
        first,last=(get(row,k) for k in ("fornavn","etternavn"))
        year=(get(row,"foedselsdato") or "")[:4]
        ident=get(row,"id")
        if not first or not last or not re.fullmatch(r"(18|19|20)\d{2}",year) or not ident:
            raise ValueError("Ufullstendig representant")
        representatives.append(dict(storting_id=ident,navn=first+" "+last,fodselsaar=int(year),
            parti=get(row,"parti/navn"),valgkrets=get(row,"fylke/navn"),periode=PERIOD,
            aliases=sorted({norm(first+" "+last),norm(last+" "+first)})))
    if len(representatives)!=EXPECTED or len({r["storting_id"] for r in representatives})!=EXPECTED:
        raise ValueError("Listen har ikke 169 unike innvalgte representanter; kontroller kilden.")
    return representatives

def match(reps,rows):
    by=collections.defaultdict(dict)
    for row in rows:
        by[(norm(row["n"]),str(row["ident"]))][row["id"]]=row
    results=[]
    for rep in reps:
        candidates={}
        for name in rep["aliases"]:candidates.update(by[(name,str(rep["fodselsaar"]))])
        result={k:v for k,v in rep.items() if k!="aliases"}
        result.update(kandidater=len(candidates),status="ingen navne-/årstreff",eierposter=None,
                      poster_med_verdi=None,aksjeverdi_2025=None,dekning=None)
        if len(candidates)>1:result["status"]="flere kandidater – må avklares"
        elif len(candidates)==1:
            row=next(iter(candidates.values()))
            posts,num,value=row["posts"],row["n_val"],row["val"]
            result.update(status="ett navne-/årstreff – identitet ikke bekreftet",eierposter=posts,
                          poster_med_verdi=num,aksjeverdi_2025=value,
                          dekning="full" if posts and posts==num and value is not None else "delsum" if value is not None else "mangler grunnlag")
        results.append(result)
    # Two official persons must not be linked to the same name/year candidate automatically.
    names=collections.Counter((a,r["fodselsaar"]) for r in reps for a in r["aliases"])
    for rep,result in zip(reps,results):
        if any(names[(a,rep["fodselsaar"])]>1 for a in rep["aliases"]):
            result.update(status="likt navn og fødselsår i utvalget – må avklares",
                          eierposter=None,poster_med_verdi=None,aksjeverdi_2025=None,dekning=None)
    return results

def query(reps):
    import psycopg
    from psycopg.rows import dict_row
    pid=subprocess.check_output(["systemctl","--user","show",UNIT,"-p","MainPID","--value"],text=True).strip()
    if not pid.isdigit() or int(pid)<=0:raise RuntimeError("Prisanalyse-tjenesten kjører ikke")
    env=dict(x.split("=",1) for x in pathlib.Path("/proc",pid,"environ").read_bytes().decode().split("\0") if "=" in x)
    url=next(env[k] for k in ("SKATT_DATABASE_URL","REGNSKAP_DATABASE_URL","DATABASE_URL_REGNSKAP") if env.get(k))
    aliases=sorted({a for r in reps for a in r["aliases"]})
    years=sorted({str(r["fodselsaar"]) for r in reps})
    with psycopg.connect(url,connect_timeout=5,row_factory=dict_row) as c:
        c.read_only=True
        c.execute("SET LOCAL statement_timeout='20s'")
        version=c.execute("SELECT updated FROM eierskap.status_2025").fetchone()["updated"]
        rows=c.execute("""SELECT id,n,ident,posts,n_val,val FROM eierskap.person_arsdata_2025
                          WHERE n=ANY(%s) AND ident::text=ANY(%s)""",(aliases,years)).fetchall()
    return str(version),rows

def save(path,rows):
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"w",encoding="utf-8-sig",newline="") as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]),delimiter=";");w.writeheader();w.writerows(rows)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-file",type=pathlib.Path)
    parser.add_argument("--out",type=pathlib.Path,help="Valgfri privat CSV, feil hvis filen finnes")
    parser.add_argument("--list-only",action="store_true",help="Hent bare Stortingets liste, ikke les databasen")
    args=parser.parse_args()
    if args.source_file:xml=args.source_file.read_bytes()
    else:
        with urllib.request.urlopen(urllib.request.Request(SOURCE,headers={"User-Agent":"Prisanalyse representantkontroll/1.0"}),timeout=25) as r:xml=r.read(2_000_000)
    reps=parse(xml)
    print("Stortinget",PERIOD,"–",len(reps),"innvalgte representanter, uten vara")
    print("Partier:",dict(collections.Counter(r["parti"] for r in reps)))
    if args.list_only:
        results=[{k:v for k,v in r.items() if k!="aliases"} for r in reps]
    else:
        version,raw=query(reps)
        results=match(reps,raw)
        print("Eiergrunnlag:",version)
        print("Koblingskontroll:",dict(collections.Counter(r["status"] for r in results)))
        print("Verdidekning, entydige kandidater:",dict(collections.Counter(r["dekning"] for r in results if r["dekning"])))
        print("Merk: Manglende eller flertydig treff er ikke bevis på at en representant ikke eier aksjer.")
    if args.out:save(args.out,results);print("Privat CSV:",args.out)
    print("Ingen database- eller app-endringer.")
if __name__=="__main__":main()
