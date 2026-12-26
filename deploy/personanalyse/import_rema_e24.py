"""Importer E24s 119 REMA-kjøpmenn (inntektsåret 2025) i eksisterende skatt.yrkesoek_2025.

--check er en ren lesekontroll. --apply krever entydig skjema og skriveadgang.
Kildetall fra VG/BA eller andre yrkesposter overskrives aldri.
"""
import argparse
from collections import Counter, defaultdict
import csv
from dataclasses import dataclass
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import urllib.request

YEAR = 2025
ARTICLE = "https://e24.no/naeringsliv/i/Lo1XbJ/tjente-7-mill-jobber-opptil-70-timer-i-uken"
DATA = "https://datawrapper.dwcdn.net/otl4q/1/dataset.csv"
SOURCE = "E24 26.12.2026, Rema 1000-toppen 2025, " + ARTICLE
DIGEST = "cf704db170a09dd44663f9602cce7b8edfac72d6508bda89f431481cc69acf56"
DEFAULT_YRKE = "Kjøpmann REMA 1000"
TABLE = "skatt.yrkesoek_2025"
SERVICE = "prisanalyse-pi-test.service"


def norm(s):
    return " ".join(str(s or "").casefold().split())


@dataclass(frozen=True)
class Post:
    navn: str
    fodselsaar: int
    firma: str
    rolle: str
    inntekt: int
    formue: int
    skatt: int

    @property
    def key(self):
        return norm(self.navn), self.fodselsaar

    @property
    def tall(self):
        return self.inntekt, self.formue, self.skatt


def les(data):
    if hashlib.sha256(data).hexdigest() != DIGEST:
        raise ValueError("E24-tabellen har endret seg. Stopp og verifiser ny kilde.")
    reader = csv.reader(io.StringIO(data.decode("utf-8-sig")), delimiter="\t")
    if next(reader) != ["", "income", "wealth", "taxes"]:
        raise ValueError("Uventet kolonneformat.")
    posts = []
    for row in reader:
        if not any(c.strip() for c in row):
            continue
        if len(row) != 4:
            raise ValueError("Uventet antall kolonner.")
        parts = row[0].split("^")
        if len(parts) != 3 or parts[2]:
            raise ValueError("Uventet navn/butikk-format.")
        m = re.fullmatch(r"(.+) \((\d{4})\)", parts[0])
        if not m or not parts[1].startswith("REMA 1000 "):
            raise ValueError("Mangler navn, fødselsår eller butikk.")
        birth = int(m[2])
        if not 1900 <= birth <= 2007:
            raise ValueError("Uventet fødselsår.")
        store = parts[1].strip()
        ownership = re.search(r"\s+\((\d+(?:[.,]\d+)?% eierandel)\)$", store)
        role = "Kjøpmann"
        if ownership:
            role += " (" + ownership[1] + ")"
            store = store[:ownership.start()]
        income, wealth, tax = map(int, row[1:])
        if income <= 2_000_000 or wealth < 0 or tax < 0:
            raise ValueError("Uventet skattetall.")
        posts.append(Post(m[1], birth, store, role, income, wealth, tax))
    if len(posts) != 119 or len({p.key for p in posts}) != 119:
        raise ValueError("Forventet 119 unike personer.")
    return posts


def service_url():
    pid = subprocess.check_output(["systemctl", "--user", "show", SERVICE, "-p", "MainPID", "--value"], text=True).strip()
    if not pid.isdigit() or pid == "0":
        raise RuntimeError("Prisanalyse-webtjenesten kjører ikke.")
    env = dict(x.split("=", 1) for x in Path("/proc", pid, "environ").read_bytes()
               .decode().split("\0") if "=" in x)
    return next(env[k] for k in ("SKATT_DATABASE_URL", "REGNSKAP_DATABASE_URL", "DATABASE_URL_REGNSKAP") if env.get(k))


def relation(c, aliases):
    """Velg én eksisterende relasjon, uten å opprette ny."""
    for alias in aliases:
        if c.execute("SELECT to_regclass(%s)", (alias,)).fetchone()[0]:
            return alias
    raise RuntimeError("Mangler kilde: " + "/".join(aliases))


def by_key(c, rel, keys, occupational=False):
    from psycopg import sql
    lookup = sql.SQL("SELECT navn_sok,fodselsaar,inntekt,formue,skatt{} FROM {} WHERE (navn_sok,fodselsaar) IN ({}){}").format(
        sql.SQL(",id,yrke,firma,rolle,kilder,koblet,avvik") if occupational else sql.SQL(""),
        sql.Identifier(*rel.split(".")),
        sql.SQL(",").join(sql.SQL("(%s,%s)") for _ in keys),
        sql.SQL("") if occupational else sql.SQL(" AND aar=%s"))
    params = [x for k in keys for x in k] + ([] if occupational else [YEAR])
    out = defaultdict(list)
    for row in c.execute(lookup, params):
        out[(row[0], int(row[1]))].append(row)
    return out


def plan(p, vg, ba, yrke, category):
    tax = {tuple(x[2:5]) for x in vg + ba}
    occupations = [x for x in yrke if norm(x[6]) == norm(category) or "rema" in norm(x[6])]
    claimed = {tuple(x[2:5]) for x in yrke if not x[11] and all(v is not None for v in x[2:5])}
    if len(occupations) > 1:
        return "duplikat_yrke", None
    if tax and (len(tax) != 1 or p.tall not in tax):
        return "avvik_skatteliste", None
    if claimed and (len(claimed) != 1 or p.tall not in claimed):
        return "avvik_yrkesliste", None
    if occupations:
        old = occupations[0]
        if tuple(old[2:5]) != p.tall or old[11]:
            return "avvik_yrkesliste", None
        # Eksisterende poster beholdes; kun tomme verdier kan fylles.
        return "allerede", old
    return ("ny_yrkesmerking" if tax or claimed else "ny_med_e24_tall"), None


def details(c, posts):
    vg_rel = relation(c, ("skatt.skatt_vg", "skatt.vg", "public.skatt_vg"))
    ba_rel = relation(c, ("skatt.skatt_ba", "skatt.ba", "public.skatt_ba"))
    relation(c, (TABLE,))
    columns = {r[0]:r[1:] for r in c.execute("""
      SELECT column_name,data_type,is_nullable,column_default,is_identity,is_generated
      FROM information_schema.columns WHERE table_schema='skatt' AND table_name='yrkesoek_2025'
    """)}
    required = {"id","navn","navn_sok","fodselsaar","inntekt","formue","skatt","yrke","firma","rolle","kilder","koblet","avvik"}
    if not required <= columns.keys():
        raise RuntimeError("Uventet skjema. Mangler: " + ", ".join(sorted(required-columns.keys())))
    groups = c.execute("SELECT yrke,count(*) FROM skatt.yrkesoek_2025 GROUP BY yrke ORDER BY yrke").fetchall()
    print("Eksisterende yrker (antall rader):")
    for name, count in groups:
        print(" ", name, count)
    rema_categories = [name for name, _ in groups if "rema" in norm(name)]
    if len(rema_categories) > 1:
        raise RuntimeError("Flere REMA-kategorier. Avklar før innlegging.")
    category = rema_categories[0] if rema_categories else DEFAULT_YRKE
    keys = [p.key for p in posts]
    vg = by_key(c, vg_rel, keys)
    ba = by_key(c, ba_rel, keys)
    yrke = by_key(c, TABLE, keys, occupational=True)
    result = [(p, *plan(p, vg[p.key], ba[p.key], yrke[p.key], category)) for p in posts]
    print("REMA-kategori:", category)
    # Kildelenkene kan være i tekst, JSON eller en liste. Tell bare, ikke skriv persondata.
    for label, link in (
        ("Advokater", "BrlM67"), ("Eiendomsmeglere", "Xo89lx"),
        ("Konsulentpartnere", "mMBQeg"), ("Analytikere", "8P6qw2"),
        ("Leger 2023", "Gye3Pl"), ("Leger 2024", "wr6W1L")):
        count = c.execute("SELECT count(*) FROM skatt.yrkesoek_2025 WHERE kilder::text LIKE %s", ("%" + link + "%",)).fetchone()[0]
        print("Kildemerking", label, count)
    print("Fordeling:", json.dumps(Counter(state for _, state, _ in result), ensure_ascii=False))
    print("Ny rad kan skrives:", c.execute("SELECT has_table_privilege(current_user,'skatt.yrkesoek_2025','INSERT')").fetchone()[0])
    print("Kolonnetyper:", json.dumps({k:list(v) for k,v in columns.items()}, ensure_ascii=False, default=str))
    return result, category, columns


def source_value(col):
    if col[0] in ("text", "character varying", "character"):
        return SOURCE
    if col[0] == "ARRAY":
        return [SOURCE]
    if col[0] in ("json","jsonb"):
        from psycopg.types.json import Json, Jsonb
        return (Jsonb if col[0]=="jsonb" else Json)([SOURCE])
    raise RuntimeError("Kildekolonnen har uventet datatype.")


def apply(c, result, category, columns):
    from psycopg import sql
    if columns["koblet"][0] != "boolean" or columns["avvik"][0] != "boolean":
        raise RuntimeError("Uventede koblings- eller avvikstyper. Ingen endringer.")
    # Ikke gjett id-type eller andre obligatoriske felter.
    names = ["navn","navn_sok","fodselsaar","inntekt","formue","skatt","yrke","firma","rolle","kilder","koblet","avvik"]
    if not (columns["id"][2] is not None or columns["id"][3] == "YES" or columns["id"][4] != "NEVER"):
        raise RuntimeError("Id har ikke bekreftet automatisk generering. Ingen endringer.")
    for k, col in columns.items():
        if k=="id" or k in names:
            continue
        if col[1]=="NO" and col[2] is None and col[3]!="YES" and col[4]=="NEVER":
            raise RuntimeError("Ukjent obligatorisk kolonne: "+k)
    q = sql.SQL("INSERT INTO skatt.yrkesoek_2025 ({}) VALUES ({}) RETURNING id").format(
        sql.SQL(",").join(map(sql.Identifier,names)),sql.SQL(",").join(sql.Placeholder() for _ in names))
    ids = []
    for p,state,_ in result:
        if state not in {"ny_yrkesmerking","ny_med_e24_tall"}:
            continue
        row=[p.navn,norm(p.navn),p.fodselsaar,*p.tall,category,p.firma,p.rolle,
             source_value(columns["kilder"]),state=="ny_yrkesmerking",False]
        ids.append(c.execute(q,row).fetchone()[0])
    # Kun id-er fra denne transaksjonen, ikke navn eller skattetall. Lagre før commit.
    fd, name = tempfile.mkstemp(prefix="rema-2025-angre-",suffix=".json",dir=Path.home())
    with os.fdopen(fd,"w",encoding="utf8") as f:
        json.dump({"table":TABLE,"ids":ids,"source":SOURCE},f,default=str)
        f.flush()
        os.fsync(f.fileno())
    print("Nye yrkesrader:",len(ids))
    print("Angrefil (kun id-er for nye rader):",name)
    return ids


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    modes=parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--check",action="store_true")
    modes.add_argument("--apply",action="store_true")
    parser.add_argument("--source-file",type=Path)
    args=parser.parse_args()
    data = args.source_file.read_bytes() if args.source_file else urllib.request.urlopen(DATA,timeout=20).read()
    posts = les(data)
    import psycopg
    with psycopg.connect(service_url(),connect_timeout=6) as c:
        c.read_only=args.check
        c.execute("SET LOCAL statement_timeout='30s'")
        if args.apply:
            c.execute("SET LOCAL lock_timeout='3s'")
            c.execute("LOCK TABLE skatt.yrkesoek_2025 IN SHARE ROW EXCLUSIVE MODE")
        result, category, columns = details(c, posts)
        if args.apply:
            apply(c,result,category,columns)
        else:
            print("Kun kontroll: ingen endringer.")


if __name__ == "__main__":
    main()
