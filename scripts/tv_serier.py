#!/usr/bin/env python3
"""prisanalyse.no/tv: finner nye serier og filmer på strømmetjenestene i Norge.

Bruk:
  python -m scripts.tv_serier tjenester   Sjekk dekning per tjeneste hos TMDB
  python -m scripts.tv_serier             Oppdater databasen og lag siden
  python -m scripts.tv_serier side        Lag bare siden på nytt

Bruker bare standardbiblioteket. TMDB-nøkkelen leses fra TMDB_API_KEY eller
nokkel.txt i datamappen. Datamappen er TV_DATA_DIR, ellers data/tv_privat/,
og ligger aldri i git, siden repoet er offentlig.

Datakilder: TMDB, JustWatch (via TMDB) og IMDbs ikke-kommersielle datasett.
IMDb-dataene er kun til personlig bruk, så /tv må ligge bak tilgangskoden.
"""
import gzip
import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

# ---------------------------------------------------------------- innstillinger
ROOT = Path(__file__).resolve().parents[1]
MAPPE = Path(os.environ.get("TV_DATA_DIR") or ROOT / "data" / "tv_privat")
DB = MAPPE / "serier.db"
SIDE = MAPPE / "serier.html"
NOKKELFIL = MAPPE / "nokkel.txt"

# Navn på siden -> navn tjenesten kan ha hos TMDB/JustWatch
TJENESTER = {
    "Netflix": ["Netflix"],
    "NRK": ["NRK TV", "NRK"],
    "TV 2": ["TV 2 Play", "TV 2", "TV2 Play"],
    "Disney+": ["Disney Plus", "Disney+"],
    "HBO Max": ["HBO Max", "Max"],
    "Viaplay": ["Viaplay"],
}
DAGER_PAA_SIDEN = 365      # hvor langt tilbake siden viser
NY_SERIE_DAGER = 120       # premiere maks så gammel når den dukker opp = "Ny serie"
BORTE_ETTER = 3            # må mangle så mange kjøringer på rad før den regnes som fjernet
DETALJER_MAKS_ALDER = 30   # dager før detaljer hentes på nytt
TRAADER = 8

TMDB = os.environ.get("TMDB_URL", "https://api.themoviedb.org/3")
IMDB = os.environ.get("IMDB_URL", "https://datasets.imdbws.com/title.ratings.tsv.gz")

SJANGRE = {
    10759: "Action og eventyr", 16: "Animasjon", 35: "Komedie", 80: "Krim",
    99: "Dokumentar", 18: "Drama", 10751: "Familie", 10762: "Barn",
    9648: "Mysterium", 10763: "Nyheter", 10764: "Reality",
    10765: "Sci-fi og fantasy", 10766: "Såpe", 10767: "Talkshow",
    10768: "Krig og politikk", 37: "Western",
    28: "Action", 12: "Eventyr", 14: "Fantasy", 36: "Historie", 27: "Skrekk",
    10402: "Musikk", 10749: "Romantikk", 878: "Science fiction", 10770: "TV-film",
    53: "Thriller", 10752: "Krig",
}


# ------------------------------------------------------------------------- TMDB
def nokkel():
    n = os.environ.get("TMDB_API_KEY", "").strip()
    if not n and NOKKELFIL.exists():
        n = NOKKELFIL.read_text(encoding="utf-8-sig").strip()
    if not n:
        sys.exit(f"Mangler TMDB-nøkkel. Legg den i {NOKKELFIL}")
    return n


def tmdb(sti, **param):
    """GET mot TMDB. Støtter både kort API-nøkkel (v3) og langt token (v4)."""
    n = nokkel()
    hode = {"Accept": "application/json"}
    if len(n) > 60:
        hode["Authorization"] = "Bearer " + n
    else:
        param["api_key"] = n
    url = f"{TMDB}{sti}?{urllib.parse.urlencode(param)}"
    for forsok in range(5):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=hode), timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 401:
                sys.exit("TMDB godtok ikke nøkkelen (401). Sjekk nokkel.txt.")
            if e.code == 404:
                return None
            vent = int(e.headers.get("Retry-After") or 0) if e.code == 429 else 0
            feil = f"HTTP {e.code}"
        except (OSError, ValueError) as e:
            vent, feil = 0, type(e).__name__
        time.sleep(max(vent, 2 ** forsok))
    raise RuntimeError(f"TMDB svarte ikke på {sti} ({feil})")   # url utelates, den har nøkkelen


def finn_tjenester(medium="tv"):
    """Slår opp TMDB-id for hver tjeneste i Norge."""
    svar = tmdb(f"/watch/providers/{medium}", watch_region="NO", language="nb-NO")["results"]
    navn = {p["provider_name"].strip().lower(): p["provider_id"] for p in svar}
    funnet = {}
    for t, alias in TJENESTER.items():
        funnet[t] = next((navn[a.lower()] for a in alias if a.lower() in navn), None)
    return funnet, sorted(p["provider_name"] for p in svar)


def discover(pid, side=1, medium="tv", **ekstra):
    # Serier uten premieredato skal med i katalogen, men ikke når vi filtrerer på dato
    if medium == "tv" and not any("air_date" in k for k in ekstra):
        ekstra["include_null_first_air_dates"] = "true"
    return tmdb(f"/discover/{medium}", watch_region="NO", with_watch_providers=pid,
                with_watch_monetization_types="flatrate|free|ads",
                language="nb-NO", page=side, **ekstra)


def hent_ider(pid, medium="tv", aktuelle_filmer=None, **ekstra):
    """Alle ID-er for en tjeneste. Merk filmer som kan vises allerede ved første kjøring."""
    fra = (date.today() - timedelta(days=DAGER_PAA_SIDEN)).isoformat()

    def registrer(side):
        for tittel in side["results"]:
            ider.add(tittel["id"])
            if aktuelle_filmer is not None and (tittel.get("release_date") or "") >= fra:
                aktuelle_filmer.add(tittel["id"])

    ider, totalt = set(), 0
    # Lister kan forskyve seg mellom sidene, så en ny runde med annen sortering tetter hull.
    sorteringer = (("primary_release_date.desc", "primary_release_date.asc", "popularity.desc")
                   if medium == "movie" else ("first_air_date.desc", "popularity.desc", "name.asc"))
    for sortering in sorteringer:
        s1 = discover(pid, 1, medium, sort_by=sortering, **ekstra)
        totalt = s1["total_results"]
        registrer(s1)
        sider = min(s1["total_pages"], 500)
        with ThreadPoolExecutor(TRAADER) as pool:
            for s in pool.map(lambda n: discover(pid, n, medium, sort_by=sortering, **ekstra),
                              range(2, sider + 1)):
                registrer(s)
        if len(ider) >= totalt:
            break
    return ider, len(ider) >= totalt * 0.98


# --------------------------------------------------------------------- database
def aapne(medium="tv"):
    # TMDB kan bruke samme ID på en film og en serie. Gjenbruk skjemaet i to filer
    # slik at også grunnlinjen for hver tjeneste kan etableres uavhengig.
    sti = DB.with_name("filmer.db") if medium == "movie" else DB
    sti.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(sti)
    db.row_factory = sqlite3.Row
    db.executescript("""
    CREATE TABLE IF NOT EXISTS serier(
      id INTEGER PRIMARY KEY, navn TEXT, original TEXT, spraak TEXT, land TEXT,
      omtale TEXT, plakat TEXT, premiere TEXT, sesong INTEGER, sesong_dato TEXT,
      sjangre TEXT, imdb_id TEXT, tmdb_rating REAL, tmdb_stemmer INTEGER,
      imdb_rating REAL, imdb_stemmer INTEGER, trailer TEXT, hentet TEXT);
    CREATE TABLE IF NOT EXISTS tilbud(
      id INTEGER, tjeneste TEXT, lagt_til TEXT, sist_sett TEXT,
      mangler INTEGER DEFAULT 0, borte TEXT, PRIMARY KEY(id, tjeneste));
    CREATE TABLE IF NOT EXISTS grunnlinje(tjeneste TEXT PRIMARY KEY, dato TEXT);
    """)
    return db


def lagre_katalog(db, tjeneste, ider, komplett, idag):
    """Sammenligner dagens katalog med forrige. lagt_til er NULL for alt som lå der fra start."""
    forste = db.execute("SELECT 1 FROM grunnlinje WHERE tjeneste=?", (tjeneste,)).fetchone() is None
    if forste and not komplett:
        print(f"  {tjeneste}: ufullstendig liste, prøver igjen neste kjøring")
        return 0
    kjent = {r["id"]: r for r in db.execute("SELECT * FROM tilbud WHERE tjeneste=?", (tjeneste,))}
    nye = 0
    for i in ider:
        if i not in kjent:
            db.execute("INSERT INTO tilbud(id,tjeneste,lagt_til,sist_sett) VALUES(?,?,?,?)",
                       (i, tjeneste, None if forste else idag, idag))
            nye += not forste
        elif kjent[i]["borte"]:
            db.execute("UPDATE tilbud SET lagt_til=?,sist_sett=?,mangler=0,borte=NULL "
                       "WHERE id=? AND tjeneste=?", (idag, idag, i, tjeneste))
            nye += 1
        else:
            db.execute("UPDATE tilbud SET sist_sett=?,mangler=0 WHERE id=? AND tjeneste=?",
                       (idag, i, tjeneste))
    if komplett and ider:
        for i, r in kjent.items():
            # Teller høyst én gang per dag, så flere kjøringer samme dag ikke fjerner noe
            if i not in ider and not r["borte"]:
                db.execute("UPDATE tilbud SET mangler=mangler+1, sist_sett=?, "
                           "borte=CASE WHEN mangler+1>=? THEN ? END "
                           "WHERE id=? AND tjeneste=? AND sist_sett<?",
                           (idag, BORTE_ETTER, idag, i, tjeneste, idag))
    if forste:
        db.execute("INSERT INTO grunnlinje VALUES(?,?)", (tjeneste, idag))
    db.commit()
    return nye


def hent_detaljer(i, medium="tv"):
    film = medium == "movie"
    d = tmdb(f"/{medium}/{i}", language="nb-NO", append_to_response="external_ids,translations,videos",
             include_video_language="nb,no,en")
    if not d:
        return None
    idag = date.today().isoformat()
    overs = {t["iso_639_1"]: t["data"] for t in d.get("translations", {}).get("translations", [])}
    en = overs.get("en", {})
    omtale = d.get("overview") or overs.get("no", {}).get("overview") or en.get("overview") or ""
    felt = "title" if film else "name"
    original = d.get("original_" + felt)
    navn = d.get(felt) or original or ""
    if navn == original and d.get("original_language") not in ("no", "nb", "nn", "en", "sv", "da"):
        navn = en.get(felt) or navn     # unngå titler på f.eks. koreansk
    sesonger = [s for s in d.get("seasons", [])
                if s.get("season_number") and s.get("air_date") and s["air_date"] <= idag]
    siste = max(sesonger, key=lambda s: s["season_number"], default=None)
    trailer = next((v["key"] for v in d.get("videos", {}).get("results", [])
                    if v.get("site") == "YouTube" and v.get("type") == "Trailer"), None)
    sj = [SJANGRE.get(g["id"], g["name"]) for g in d.get("genres", [])]
    return (i, navn, original, d.get("original_language"),
            ",".join(d.get("origin_country", [])), omtale, d.get("poster_path"),
            d.get("release_date" if film else "first_air_date") or None, siste and siste["season_number"],
            siste and siste["air_date"], json.dumps(sj, ensure_ascii=False),
            d.get("imdb_id") or d.get("external_ids", {}).get("imdb_id") or None,
            d.get("vote_average"), d.get("vote_count"), trailer, idag)


def oppdater_detaljer(db, aktive_na, medium="tv"):
    grense = (date.today() - timedelta(days=DETALJER_MAKS_ALDER)).isoformat()
    idag = date.today().isoformat()
    manglende = [r[0] for r in db.execute(
        "SELECT DISTINCT t.id FROM tilbud t LEFT JOIN serier s ON s.id=t.id "
        "WHERE t.borte IS NULL AND s.id IS NULL")]
    if medium == "movie":
        # Husk hele katalogen, men unngå tusenvis av oppslag for eldre filmer
        # som lå der ved oppstart og derfor ikke vises i noen av periodene.
        fra = (date.today() - timedelta(days=DAGER_PAA_SIDEN)).isoformat()
        aktuelle = aktive_na | {r[0] for r in db.execute(
            "SELECT id FROM tilbud WHERE borte IS NULL AND lagt_til>=?", (fra,))}
        manglende = [i for i in manglende if i in aktuelle]
        aktive_na = set()  # filmer har ingen nye episoder å sjekke hver dag
    gamle = [r[0] for r in db.execute(
        "SELECT id FROM serier WHERE hentet<? ORDER BY hentet LIMIT 1000", (grense,))]
    ferske = {r[0] for r in db.execute("SELECT id FROM serier WHERE hentet>=?", (idag,))}
    kjente = {r[0] for r in db.execute("SELECT id FROM serier")}
    ko = list(dict.fromkeys(manglende + [i for i in aktive_na if i in kjente and i not in ferske] + gamle))
    if ko:
        print(f"Henter detaljer for {len(ko)} titler ...")

    def trygg(i):
        try:
            return hent_detaljer(i, medium)
        except RuntimeError as e:
            print("  hopper over:", e)

    with ThreadPoolExecutor(TRAADER) as pool:
        for n, rad in enumerate(pool.map(trygg, ko), 1):
            if rad:
                db.execute("""INSERT INTO serier(id,navn,original,spraak,land,omtale,plakat,premiere,
                  sesong,sesong_dato,sjangre,imdb_id,tmdb_rating,tmdb_stemmer,trailer,hentet)
                  VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                  ON CONFLICT(id) DO UPDATE SET navn=excluded.navn, original=excluded.original,
                  spraak=excluded.spraak, land=excluded.land, omtale=excluded.omtale,
                  plakat=excluded.plakat, premiere=excluded.premiere, sesong=excluded.sesong,
                  sesong_dato=excluded.sesong_dato, sjangre=excluded.sjangre, imdb_id=excluded.imdb_id,
                  tmdb_rating=excluded.tmdb_rating, tmdb_stemmer=excluded.tmdb_stemmer,
                  trailer=excluded.trailer, hentet=excluded.hentet""", rad)
            if n % 250 == 0:
                db.commit()
                print(f"  {n}/{len(ko)}")
    db.commit()


def oppdater_imdb(*databaser):
    # Les den store IMDb-filen kun én gang, også ved overlapp mellom katalogene.
    trenger = {r[0] for db in databaser for r in
               db.execute("SELECT imdb_id FROM serier WHERE imdb_id IS NOT NULL")}
    vurderinger = {}
    try:
        with urllib.request.urlopen(IMDB, timeout=120) as r, gzip.open(r, "rt", encoding="utf-8") as f:
            next(f)
            for linje in f:
                tt, rating, stemmer = linje.rstrip("\n").split("\t")
                if tt in trenger:
                    vurderinger[tt] = (float(rating), int(stemmer))
    except (OSError, EOFError, ValueError) as e:
        print("IMDb-filen kunne ikke leses, beholder gamle ratinger:", type(e).__name__)
        return
    for db in databaser:
        rader = [(*vurderinger[tt], i) for i, tt in db.execute("SELECT id, imdb_id FROM serier")
                 if tt in vurderinger]
        db.executemany("UPDATE serier SET imdb_rating=?, imdb_stemmer=? WHERE id=?", rader)
        db.commit()
    print(f"IMDb-rating på {len(vurderinger)} av {len(trenger)} unike IMDb-id-er")


# ------------------------------------------------------------------------- side
def hendelse(premiere, sesong, sesong_dato, lagt_til):
    """Avgjør hvorfor serien er aktuell. Returnerer (type, dato, sikker_dato)."""
    kandidater = []
    if lagt_til:
        fersk = premiere and premiere >= (date.fromisoformat(lagt_til)
                                          - timedelta(days=NY_SERIE_DAGER)).isoformat()
        kandidater.append((lagt_til, "ny" if fersk else "lagt_til", True))
    elif premiere:
        kandidater.append((premiere, "ny", False))
    if sesong and sesong > 1 and sesong_dato:
        kandidater.append((sesong_dato, "sesong", False))
    if not kandidater:
        return None
    dato, typ, sikker = max(kandidater, key=lambda k: (k[0], k[2]))
    return typ, dato, sikker


def bygg_data(db, medium="tv"):
    idag = date.today().isoformat()
    fra = (date.today() - timedelta(days=DAGER_PAA_SIDEN)).isoformat()
    tilbud = {}
    for r in db.execute("SELECT * FROM tilbud WHERE borte IS NULL"):
        tilbud.setdefault(r["id"], []).append(r)
    ut = []
    for s in db.execute("SELECT * FROM serier"):
        if s["id"] not in tilbud:
            continue
        beste = None
        for t in tilbud[s["id"]]:
            h = hendelse(s["premiere"], s["sesong"], s["sesong_dato"], t["lagt_til"])
            if h and (beste is None or h[1] > beste[1]):
                beste = h
        if not beste or not fra <= beste[1] <= idag:
            continue
        ut.append({
            "medium": medium, "id": s["id"], "n": s["navn"], "o": s["original"], "sp": s["spraak"],
            "om": s["omtale"], "p": s["plakat"], "pr": s["premiere"], "se": s["sesong"],
            "g": json.loads(s["sjangre"] or "[]"), "tt": s["imdb_id"],
            "r": s["imdb_rating"], "v": s["imdb_stemmer"] or 0,
            "tr": s["tmdb_rating"] if s["tmdb_stemmer"] else None, "tv": s["tmdb_stemmer"] or 0,
            "yt": s["trailer"], "t": [t for t in TJENESTER if t in {x["tjeneste"] for x in tilbud[s["id"]]}],
            "h": beste[0], "d": beste[1], "sd": beste[2]})
    return ut


def lag_side(data, sti=None, merknad=""):
    sti = Path(sti or SIDE)
    pakke = {"titler": data, "tjenester": list(TJENESTER), "laget": date.today().isoformat(),
             "merknad": merknad}
    js = json.dumps(pakke, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c")
    tmp = Path(str(sti) + ".tmp")
    tmp.write_text(MAL.replace("/*DATA*/null", js), encoding="utf-8")
    tmp.replace(sti)
    print(f"Laget {sti} med {len(data)} titler")


MAL = r"""<!DOCTYPE html>
<html lang="nb"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex"><title>Nye serier og filmer</title>
<style>
:root{--bg:#f2f4f7;--flate:#fff;--tekst:#17202e;--dus:#5b6678;--strek:#d9dee6;--valgt:#1d3f8f;--paavalgt:#fff;
--gul:#f2c230;--ny:#0b6b4b;--sesong:#1d3f8f;--lagt:#8a4b0f}
@media(prefers-color-scheme:dark){:root{--bg:#10151f;--flate:#1a2130;--tekst:#e9edf4;--dus:#9ba7ba;--strek:#2d3648;
--valgt:#a9c1ff;--paavalgt:#10151f;--ny:#6fd3ac;--sesong:#a9c1ff;--lagt:#f0b577}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--tekst);font:16px/1.5 "Segoe UI",system-ui,sans-serif}
main,header{max-width:980px;margin:auto;padding:0 16px}header{padding-top:24px}
h1{font-size:28px;line-height:1.2;margin:0}.dus{color:var(--dus);font-size:14px}
.merknad{background:var(--gul);color:#17202e;padding:8px 12px;border-radius:6px;margin:12px 0}
.filter{display:flex;flex-wrap:wrap;gap:8px;margin:12px 0;align-items:center}
button,select,input[type=search]{font:inherit;font-size:15px;color:var(--tekst);background:var(--flate);border:1px solid var(--strek);border-radius:6px;padding:7px 12px;min-height:40px}
#medium{gap:0}#medium button{border-radius:0;font-weight:600;min-width:86px}
#medium button:first-child{border-radius:6px 0 0 6px}#medium button:last-child{border-radius:0 6px 6px 0}
button{cursor:pointer}button[aria-pressed=true]{background:var(--valgt);color:var(--paavalgt);border-color:var(--valgt)}
:focus-visible{outline:3px solid var(--gul);outline-offset:2px}input[type=search]{flex:1 1 220px;min-width:0}
label{font-size:15px;display:inline-flex;align-items:center;gap:6px}
h2{font-size:17px;margin:28px 0 8px;padding-bottom:6px;border-bottom:2px solid var(--tekst)}
article{display:grid;grid-template-columns:92px minmax(0,1fr) 92px;gap:16px;background:var(--flate);border:1px solid var(--strek);border-radius:8px;padding:12px;margin:8px 0}
.plakat{width:92px;height:138px;border-radius:4px;object-fit:cover;background:var(--strek);display:grid;place-items:center;font-size:30px;color:var(--dus)}
h3{margin:0;font-size:19px;line-height:1.3;overflow-wrap:anywhere}.meta{font-size:14px;color:var(--dus)}
.type{font-weight:600}.ny{color:var(--ny)}.sesong{color:var(--sesong)}.lagt_til{color:var(--lagt)}
.om{margin:6px 0;font-size:15px;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden}
.om.apen{display:block}.lenker{display:flex;flex-wrap:wrap;gap:4px 14px;font-size:14px;align-items:center}
.lenker a{color:var(--valgt);padding:4px 0}.lenker button{font-size:14px;min-height:32px;padding:3px 10px}
.rating{text-align:right}.rating b{font-size:28px;line-height:1.1;display:block;font-variant-numeric:tabular-nums}
.rating .lite{color:var(--dus)}.imdb{background:var(--gul);color:#17202e;font-size:12px;font-weight:700;padding:1px 6px;border-radius:3px}
.tom{padding:40px 0;text-align:center}footer{max-width:980px;margin:32px auto;padding:0 16px 32px}
@media(max-width:560px){article{grid-template-columns:64px minmax(0,1fr) 66px;gap:10px}.plakat{width:64px;height:96px}.rating b{font-size:22px}}
</style></head><body>
<header><a class="dus" href="/">prisanalyse.no</a><h1>Nye serier og filmer</h1><div class="dus" id="status" aria-live="polite"></div><div id="merknad"></div>
<div class="filter" id="medium" role="group" aria-label="Innhold">
<button data-medium="tv">Serier</button><button data-medium="movie">Filmer</button><button data-medium="alle">Alle</button>
</div>
<div class="filter" id="tjenester" role="group" aria-label="Tjenester"></div>
<div class="filter"><input type="search" id="sok" placeholder="Søk på tittel eller omtale" aria-label="Søk">
<select id="typ" aria-label="Type"><option value="">Alle typer</option><option value="ny">Nye serier</option><option value="sesong">Nye sesonger</option><option value="lagt_til">Eldre, nylig lagt til</option></select>
<select id="sjanger" aria-label="Kategori"><option value="">Alle kategorier</option></select>
<select id="periode" aria-label="Periode"><option value="7">Siste uke</option><option value="30">Siste måned</option><option value="90">Siste 3 måneder</option><option value="365">Siste år</option></select></div>
<div class="filter"><select id="minr" aria-label="Minste IMDb-rating"><option value="0">Alle ratinger</option><option value="6">IMDb 6+</option><option value="7">IMDb 7+</option><option value="7.5">IMDb 7,5+</option><option value="8">IMDb 8+</option></select>
<select id="minv" aria-label="Minste antall stemmer"><option value="0">Uansett antall stemmer</option><option value="100">Minst 100 stemmer</option><option value="1000">Minst 1 000 stemmer</option><option value="10000">Minst 10 000 stemmer</option></select>
<select id="merke" aria-label="Mine merker"><option value="">Skjul sett og uaktuelle</option><option value="vil">Bare «vil se»</option><option value="sett">Bare sett</option><option value="alle">Vis alt</option></select>
<select id="sorter" aria-label="Sortering"><option value="dato">Nyeste først</option><option value="rating">Høyest rating</option></select>
<label><input type="checkbox" id="norsk"> Bare norske</label><button id="nullstill">Nullstill</button></div></header>
<main id="liste"></main>
<footer class="dus">Tilgjengelighet fra JustWatch via TMDB. This product uses the TMDB API but is not endorsed or certified by TMDB. Information courtesy of IMDb (https://www.imdb.com). Used with permission. Kun til personlig bruk.</footer>
<script>
const D=/*DATA*/null,$=i=>document.getElementById(i);
const les=(k,s)=>{try{return JSON.parse(localStorage.getItem(k))||s}catch(e){return s}},skriv=(k,v)=>{try{localStorage.setItem(k,JSON.stringify(v))}catch(e){}};
const STD={medium:"tv",t:[],sok:"",typ:"",sjanger:"",periode:"30",minr:"0",minv:"0",merke:"",sorter:"dato",norsk:false};
let F={...STD,...les("serier_filter",{})},M=les("serier_merker",{}),grense=60;F.sok="";
const FELT=["sok","typ","sjanger","periode","minr","minv","merke","sorter"];
const e=s=>String(s??"").replace(/[&<>"']/g,c=>"&#"+c.charCodeAt(0)+";"),tall=n=>n.toLocaleString("nb-NO"),r1=n=>n.toFixed(1).replace(".",",");
const dato=s=>new Date(s+"T12:00").toLocaleDateString("nb-NO",{weekday:"long",day:"numeric",month:"long",year:"numeric"}),stor=s=>s[0].toUpperCase()+s.slice(1);
// De numeriske nøklene for eksisterende seriemerker må beholdes.
const nokkel=s=>s.medium==="movie"?"film-"+s.id:String(s.id);
const valgt=s=>F.medium==="alle"||s.medium===F.medium;
function innhold(){
 document.querySelectorAll("#medium button").forEach(b=>b.setAttribute("aria-pressed",b.dataset.medium===F.medium));
 const film=F.medium==="movie";
 if(film&&F.typ==="sesong")F.typ="";
 $("typ").options[1].textContent=film?"Nye filmer":F.medium==="tv"?"Nye serier":"Nye serier og filmer";
 $("typ").options[2].hidden=film;
 $("typ").options[2].disabled=film;
 $("sjanger").options.length=1;
 [...new Set(D.titler.filter(valgt).flatMap(s=>s.g))].sort((a,b)=>a.localeCompare(b,"nb")).forEach(g=>$("sjanger").add(new Option(g,g)));
}
if(D.merknad)$("merknad").innerHTML=`<div class="merknad">${e(D.merknad)}</div>`;
function kontroller(){innhold();FELT.forEach(f=>{$(f).value=F[f];if($(f).tagName=="SELECT"&&$(f).selectedIndex<0){F[f]=STD[f];$(f).value=F[f]}});$("norsk").checked=F.norsk;
 $("tjenester").innerHTML=D.tjenester.map(t=>`<button data-t="${e(t)}" aria-pressed="${F.t.includes(t)}">${e(t)}</button>`).join("")}
function utvalg(){const fra=new Date(D.laget+"T12:00");fra.setDate(fra.getDate()-F.periode);const f=fra.toISOString().slice(0,10),q=F.sok.trim().toLowerCase();
 return D.titler.filter(s=>{const m=M[nokkel(s)];return valgt(s)&&s.d>=f&&(!F.t.length||s.t.some(t=>F.t.includes(t)))&&(!F.typ||s.h==F.typ)&&(!F.sjanger||s.g.includes(F.sjanger))
 &&(!+F.minr||(s.r||0)>=+F.minr)&&s.v>=+F.minv&&(!F.norsk||["no","nb","nn"].includes(s.sp))
 &&(F.merke=="alle"||(F.merke?m==F.merke:m!="sett"&&m!="nei"))&&(!q||(s.n+" "+s.o+" "+s.om).toLowerCase().includes(q))})
 .sort((a,b)=>F.sorter=="rating"?(b.r||0)-(a.r||0)||b.v-a.v:b.d.localeCompare(a.d)||b.v-a.v)}
function kort(s){
 const film=s.medium==="movie",id=nokkel(s),slag=film?"film":"serie";
 const typ={ny:film?"Ny film":"Ny serie",sesong:"Sesong "+s.se,lagt_til:(film?"Film":"Serie")+" nylig lagt til"}[s.h],q=encodeURIComponent(s.n);
 const naar=s.sd?"lagt ut":s.h=="sesong"?"sesongpremiere":"premiere",kd=new Date(s.d+"T12:00").toLocaleDateString("nb-NO",{day:"numeric",month:"short",year:"numeric"});
 const rat=s.r?`<b class="${s.v<1000?"lite":""}">${r1(s.r)}</b><span class="imdb">IMDb</span><div class="meta">${tall(s.v)} stemmer</div>`:`<div class="meta">Ingen IMDb-rating</div>`;
 const kn=(k,t)=>`<button data-m="${k}" data-id="${e(id)}" aria-pressed="${M[id]==k}">${t}</button>`;
 return `<article>${s.p?`<img class="plakat" loading="lazy" alt="" src="https://image.tmdb.org/t/p/w185${e(s.p)}">`:`<div class="plakat" aria-hidden="true">${e(s.n[0]||"?")}</div>`}
 <div><h3>${e(s.n)}</h3><div class="meta"><span class="type ${s.h}">${typ}</span>, ${naar} ${kd} · ${e(s.t.join(", "))}</div><div class="meta">${e(s.g.join(", "))}${s.pr&&s.h!="ny"?" · fra "+s.pr.slice(0,4):""}</div>
 <p class="om" title="Klikk for hele teksten">${e(s.om||"Ingen omtale ennå.")}</p>
 <div class="lenker"><a target="_blank" rel="noopener" href="https://www.themoviedb.org/${film?"movie":"tv"}/${e(s.id)}/watch?locale=NO">Se her</a>
 <a target="_blank" rel="noopener" href="${s.yt?"https://www.youtube.com/watch?v="+encodeURIComponent(s.yt):"https://www.youtube.com/results?search_query="+q+(film?"%20movie":"%20series")+"%20trailer"}">Trailer</a>
 ${s.tt?`<a target="_blank" rel="noopener" href="https://www.imdb.com/title/${e(s.tt)}/">IMDb</a>`:""}<a target="_blank" rel="noopener" href="https://www.google.com/search?q=${q}%20${slag}%20anmeldelse%20terningkast">Anmeldelser</a>
 ${kn("vil","Vil se")}${kn("sett","Sett")}${kn("nei","Uaktuell")}</div></div>
 <div class="rating">${rat}${s.tr?`<div class="meta">TMDB ${r1(s.tr)}</div>`:""}</div></article>`}
function tegn(){const u=utvalg();$("status").textContent=`${tall(u.length)} treff. Oppdatert ${dato(D.laget)}.`;let forrige="",h="";
 for(const s of u.slice(0,grense)){if(F.sorter=="dato"&&s.d!=forrige)h+=`<h2>${stor(dato(forrige=s.d))}</h2>`;h+=kort(s)}
 if(!u.length)h=`<p class="tom">Ingen titler passer med filtrene. Prøv en lengre periode eller lavere krav til rating.</p>`;
 if(u.length>grense)h+=`<p class="tom"><button id="mer">Vis flere</button></p>`;$("liste").innerHTML=h}
function endre(){grense=60;skriv("serier_filter",F);tegn()}
FELT.forEach(f=>$(f).addEventListener("input",()=>{F[f]=$(f).value;endre()}));
$("norsk").onchange=()=>{F.norsk=$("norsk").checked;endre()};$("nullstill").onclick=()=>{F={...STD,t:[]};kontroller();endre()};
$("medium").onclick=ev=>{
 const b=ev.target.closest("button[data-medium]");
 if(!b)return;
 F.medium=b.dataset.medium;kontroller();endre();
};
$("tjenester").onclick=ev=>{const b=ev.target.closest("button");if(!b)return;const t=b.dataset.t,på=!F.t.includes(t);F.t=på?[...F.t,t]:F.t.filter(x=>x!=t);b.setAttribute("aria-pressed",på);endre()};
$("liste").onclick=ev=>{const b=ev.target.closest("[data-m]");if(b){const i=b.dataset.id;if(M[i]==b.dataset.m)delete M[i];else M[i]=b.dataset.m;skriv("serier_merker",M);return tegn()}
 if(ev.target.id=="mer"){grense+=60;return tegn()}if(ev.target.classList.contains("om"))ev.target.classList.toggle("apen")};
kontroller();tegn();
</script></body></html>
"""


# --------------------------------------------------------------------- kommandoer
def vis_tjenester():
    for medium, navn, felt in [("tv", "serier", "first_air_date"), ("movie", "filmer", "primary_release_date")]:
        funnet, alle = finn_tjenester(medium)
        print(navn.capitalize())
        for t, pid in funnet.items():
            if pid:
                siste_aar = (date.today() - timedelta(days=365)).isoformat()
                tot = discover(pid, medium=medium)["total_results"]
                nye = discover(pid, medium=medium, **{felt + ".gte": siste_aar})["total_results"]
                print(f"  {t:<10} {tot:>6} {navn}, {nye:>5} med premiere siste år")
            else:
                print(f"  {t:<10} IKKE FUNNET hos TMDB")
        if None in funnet.values():
            print("\nNavn TMDB bruker i Norge:\n  " + ", ".join(alle))


def oppdater_katalog(db, medium):
    idag = date.today().isoformat()
    funnet, _ = finn_tjenester(medium)
    aktive = set()
    for t, pid in funnet.items():
        if not pid:
            print(f"  {t}: ikke funnet, kjør 'python -m scripts.tv_serier tjenester'")
            continue
        try:
            ider, komplett = hent_ider(pid, medium, aktive if medium == "movie" else None)
            nye = lagre_katalog(db, t, ider, komplett, idag)
            print(f"  {t}: {len(ider)} titler, {nye} nye siden sist")
            if medium == "tv":
                # Sjekk serier med episoder siste to uker for nye sesonger.
                fra = (date.today() - timedelta(days=14)).isoformat()
                aktive |= hent_ider(pid, **{"air_date.gte": fra, "air_date.lte": idag})[0]
        except RuntimeError as e:
            print(f"  {t}: feilet ({e}), gamle data beholdes")
    oppdater_detaljer(db, aktive, medium)


def oppdater(hent=True):
    serier, filmer = aapne(), aapne("movie")
    try:
        if hent:
            for medium, db in [("tv", serier), ("movie", filmer)]:
                print("Henter", "filmer" if medium == "movie" else "serier")
                try:
                    oppdater_katalog(db, medium)
                except RuntimeError as e:
                    print(f"Kunne ikke oppdatere {medium}, beholder lagrede data: {e}")
            oppdater_imdb(serier, filmer)
        lag_side(bygg_data(serier) + bygg_data(filmer, "movie"))
    finally:
        serier.close()
        filmer.close()


if __name__ == "__main__":
    valg = sys.argv[1] if len(sys.argv) > 1 else "oppdater"
    if valg == "tjenester":
        vis_tjenester()
    elif valg == "side":
        oppdater(hent=False)
    elif valg == "oppdater":
        oppdater()
    else:
        sys.exit(__doc__)
