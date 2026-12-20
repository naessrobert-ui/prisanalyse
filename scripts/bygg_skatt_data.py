# -*- coding: utf-8 -*-
"""Bygger datagrunnlaget for prisanalyse.no/skatt.

Kilder (fra PycharmProjects/Skatt):
  * skatt_dekomp.sqlite  - tabellene vg_dekomp (VG, topp 100 per kommune etter
    inntekt, formue og skatt, 2012-2025) og ba_dekomp (BA, topp 15 per
    postnummer etter inntekt, 2024-2025), med estimert personinntekt og
    finansinntekt.
  * kommuneendringer_2012_2025.sql - SSB-overganger, brukes til å føre eldre
    kommunenummer over til dagens 357 kommuner.
  * postal-codes.json.gz - postnummerområder fra Kartverket via
    github.com/carestad/norwegian-geodata (valgfri, gir kartflatene).

Utdata deles i to:
  * Offentlig (committes i repoet, ingen navn):
      data/skatt/kommune_aggregater.json
      data/skatt/postnr_aggregater.json
      static/geo/Postnummer-S.geojson
  * Privat (navn og tall per person, skal IKKE i git - repoet er offentlig):
      <privat-dir>/skatt_personer.sqlite (+ .gz)
    Lastes inn i tabellene skatt_vg/skatt_ba/skatt_personer i PostgreSQL med
    --last-opp-pg (eller --kun-last-opp). Appen på Render spør mot den samme
    databasen som regnskapsdataene (SKATT_DATABASE_URL, ellers
    REGNSKAP_DATABASE_URL).

Kjøring lokalt:
  python -m scripts.bygg_skatt_data \
      --db C:/Users/Rober/PycharmProjects/Skatt/skatt_dekomp.sqlite \
      --endringer C:/Users/Rober/PycharmProjects/Skatt/kommuneendringer_2012_2025.sql \
      --postnummer postal-codes.json.gz --last-opp-pg

Kun opplasting av allerede bygd privat fil:
  python -m scripts.bygg_skatt_data --kun-last-opp --privat-dir <mappe> \
      --pg-url postgresql://bruker:passord@<pi>:5432/<db>
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import re
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OFFENTLIG_DIR = ROOT / "data" / "skatt"
PRIVAT_DIR = ROOT / "data" / "skatt_privat"
KOMMUNE_GEOJSON = ROOT / "static" / "geo" / "Kommuner-M.geojson"
KOMMUNE_GEOJSON_S = ROOT / "static" / "geo" / "Kommuner-S.geojson"
POSTNR_GEOJSON = ROOT / "static" / "geo" / "Postnummer-S.geojson"
INNBYGGERE = ROOT / "data" / "kommune_innbyggere.json"
PRIVAT_DB = "skatt_personer.sqlite"
PRIVAT_GZ = PRIVAT_DB + ".gz"

LISTER = ("inntekt", "formue", "skatt")

# Lønn over en fast grense (estimert personinntekt). Tallene er bare komplette
# der inntektslista (rangert etter alminnelig inntekt) går lavt nok: alle med
# personinntekt over LONN_GRENSE må ha alminnelig inntekt over listegrensen.
# Margin på 100 000 kr dekker minstefradraget (92 000 kr i 2025) og litt til.
LONN_GRENSE = 1_400_000

# Utbytteskatt for å betale formuesskatten. Samme satser som analyser_utbytteuttak.py
# i Skatt-prosjektet: effektiv skatt på utbetalt utbytte = alm. sats x oppjusteringsfaktor.
UTBYTTE_SATS = {2012: .28, 2013: .28, 2014: .27, 2015: .27, 2016: .25, 2017: .24, 2018: .23,
                **{a: .22 for a in range(2019, 2027)}}
UTBYTTE_FAKTOR = {2012: 1, 2013: 1, 2014: 1, 2015: 1, 2016: 1.15, 2017: 1.24, 2018: 1.33,
                  2019: 1.44, 2020: 1.44, 2021: 1.44, 2022: 1.6, 2023: 1.72, 2024: 1.72,
                  2025: 1.72, 2026: 1.72}
# Utvalg: formuesskatt på minst 10 % av inntekten og positiv finansinntekt (har tatt utbytte).
FS_ANDEL_AV_INNTEKT = 0.10


def utbytteskatt_sats(aar: int) -> float:
    """Effektiv skatt på utbetalt utbytte for personer (37,84 % i 2025)."""
    return UTBYTTE_SATS[int(aar)] * UTBYTTE_FAKTOR[int(aar)]


def utbytteskatt_for_formuesskatt(aar, formuesskatt, finansinntekt, inntekt) -> tuple[int, int]:
    """(utbytte, utbytteskatt) for å betale formuesskatten med utbytte.

    Utbyttet som trengs er F / (1 - t), der t er effektiv utbytteskatt. Det
    begrenses til den estimerte finansinntekten (man kan ikke ha brukt mer
    utbytte enn man tok ut). Gjelder bare dem med formuesskatt på minst
    FS_ANDEL_AV_INNTEKT av inntekten og positiv finansinntekt; ellers (0, 0).
    """
    f = float(formuesskatt or 0)
    fin = float(finansinntekt or 0)
    inn = float(inntekt or 0)
    if f <= 0 or fin <= 0 or (inn > 0 and f < FS_ANDEL_AV_INNTEKT * inn):
        return 0, 0
    t = utbytteskatt_sats(aar)
    utbytte = min(f / (1 - t), fin)
    return int(round(utbytte)), int(round(utbytte * t))


def _utbytteskatt_kolonne(df: pd.DataFrame) -> pd.Series:
    return pd.Series(
        [utbytteskatt_for_formuesskatt(a, f, fi, i)[1] for a, f, fi, i in
         zip(df["aar"], df["formuesskatt"], df["finansinntekt_est"], df["inntekt"])],
        index=df.index, dtype="int64",
    )
LISTE_MAKS_FOR_KOMPLETT = 1_300_000
KAPITAL_PROFILER = {"kapitaleier", "formuesdominert"}

VG_KOLONNER = (
    "aar,navn,fodselsaar,inntekt,formue,skatt,kommunenummer,kommunenavn,"
    "plass_inntekt,plass_formue,plass_skatt,formuesskatt,personinntekt_est,"
    "finansinntekt_est,effektiv_skatt_inntekt,profil,lonn_palitelig"
)
BA_KOLONNER = (
    "aar,postnummer,plass,navn,fodselsaar,inntekt,formue,skatt,formuesskatt,"
    "personinntekt_est,finansinntekt_est,effektiv_skatt_inntekt,profil,lonn_palitelig"
)


# ---------------------------------------------------------------------------
# Kommunenummer: eldre koder -> dagens inndeling
# ---------------------------------------------------------------------------

def les_endringer(sql_path: Path) -> list[tuple[str, str, str, str, str]]:
    tekst = sql_path.read_text(encoding="utf-8")
    rader = re.findall(
        r"VALUES \('([^']*)', '([^']*)', '((?:[^']|'')*)', '([^']*)', '((?:[^']|'')*)'\)",
        tekst,
    )
    return sorted(rader)


def _grunnavn(navn: str) -> str:
    return (navn or "").split(" - ")[0].strip().casefold()


def lag_kodeoversetter(endringer, gyldige: dict[str, str]):
    """Returnerer f(aar, kode, navn) -> kode i dagens inndeling.

    Faller tilbake på entydig navnetreff blant dagens kommuner når en kode ikke
    lar seg føre over (VG brukte f.eks. 0414 for Vang i 2022).
    """
    navn_til_kode: dict[str, list[str]] = {}
    for k, n in gyldige.items():
        navn_til_kode.setdefault(_grunnavn(n), []).append(k)
    per_kode: dict[str, list[tuple[str, str, str]]] = {}
    for dato, fra, _fra_navn, til, til_navn in endringer:
        if fra != til:
            per_kode.setdefault(fra, []).append((dato, til, til_navn))

    cache: dict[tuple[int, str, str], str] = {}

    def oversett(aar: int, kode: str, navn: str) -> str:
        nokkel = (aar, kode, navn)
        if nokkel in cache:
            return cache[nokkel]
        markor = f"{aar}-01-01"
        aktuell = kode
        for _ in range(10):
            kandidater = [e for e in per_kode.get(aktuell, []) if e[0] > markor]
            if not kandidater:
                break
            forste_dato = min(e[0] for e in kandidater)
            samme_dato = [e for e in kandidater if e[0] == forste_dato]
            valgt = next((e for e in samme_dato if _grunnavn(e[2]) == _grunnavn(navn)), samme_dato[0])
            aktuell, markor = valgt[1], forste_dato
        if aktuell not in gyldige:
            treff = navn_til_kode.get(_grunnavn(navn), [])
            if len(treff) == 1:
                aktuell = treff[0]
        cache[nokkel] = aktuell
        return aktuell

    return oversett


# ---------------------------------------------------------------------------
# Hjelpere
# ---------------------------------------------------------------------------

def _tall(x):
    if x is None or (isinstance(x, float) and not np.isfinite(x)):
        return None
    if isinstance(x, (np.integer,)):
        return int(x)
    if isinstance(x, (np.floating, float)):
        return round(float(x), 2) if abs(x) < 1000 else int(round(float(x)))
    return x


def _andel_finans(df: pd.DataFrame) -> float | None:
    fin = df["finansinntekt_est"].clip(lower=0).sum()
    arb = df["personinntekt_est"].clip(lower=0).sum()
    if fin + arb <= 0:
        return None
    return round(100.0 * fin / (fin + arb), 1)


def _lonn_over_grense(df: pd.DataFrame, komplett: bool) -> dict:
    """Antall og snitt estimert lønn for personer med personinntekt over
    LONN_GRENSE. Bare der lista er komplett; ellers None (grått i kartet)."""
    if not komplett:
        return {"n_lonn14": None, "snitt_lonn14": None, "usikker_lonn14": None}
    over = df[df["personinntekt_est"].fillna(0) >= LONN_GRENSE]
    if over.empty:
        return {"n_lonn14": 0, "snitt_lonn14": None, "usikker_lonn14": None}
    return {
        "n_lonn14": int(len(over)),
        "snitt_lonn14": int(over["personinntekt_est"].mean()),
        # Andel der lønnsestimatet har flere mulige løsninger (typisk kapitaleiere).
        "usikker_lonn14": round(100.0 * (over["lonn_palitelig"] == 0).mean(), 1),
    }


def _andel_kapital(df: pd.DataFrame) -> float | None:
    if df.empty:
        return None
    return round(100.0 * df["profil"].isin(KAPITAL_PROFILER).mean(), 1)


# ---------------------------------------------------------------------------
# VG: kommuner
# ---------------------------------------------------------------------------

def bygg_vg(con: sqlite3.Connection, endringer, kommuner: dict[str, str]):
    df = pd.read_sql_query(f"SELECT {VG_KOLONNER} FROM vg_dekomp", con)
    df["kommunenummer"] = df["kommunenummer"].astype(str).str.zfill(4)
    oversett = lag_kodeoversetter(endringer, kommuner)
    unike = df[["aar", "kommunenummer", "kommunenavn"]].drop_duplicates()
    unike["kommune"] = [
        oversett(int(a), k, n) for a, k, n in unike.itertuples(index=False)
    ]
    df = df.merge(unike, on=["aar", "kommunenummer", "kommunenavn"], how="left")
    ukjente = sorted(set(df["kommune"]) - set(kommuner))
    if ukjente:
        print("Advarsel: kommunenummer uten kartflate:", ukjente[:20])

    # Ny rangering innen dagens kommune. Ved sammenslåinger er topp 100 i den
    # nye kommunen nøyaktig topp 100 av unionen av de gamle topplistene.
    for liste in LISTER:
        p = f"plass_{liste}"
        paa = df[p].notna()
        rang = (
            df.loc[paa]
            .sort_values(["aar", "kommune", liste, p], ascending=[True, True, False, True])
            .groupby(["aar", "kommune"])
            .cumcount()
            + 1
        )
        df[p] = pd.Series(rang, index=rang.index).reindex(df.index)
        df.loc[df[p] > 100, p] = np.nan
    df = df[df[[f"plass_{x}" for x in LISTER]].notna().any(axis=1)].copy()

    personer = pd.DataFrame({
        "aar": df["aar"].astype("int16"),
        "kommune": df["kommune"].astype(str),
        "navn": df["navn"].astype(str),
        "fodselsaar": pd.to_numeric(df["fodselsaar"], errors="coerce").astype("Int16"),
        "inntekt": df["inntekt"].astype("int64"),
        "formue": df["formue"].astype("int64"),
        "skatt": df["skatt"].astype("int64"),
        "formuesskatt": pd.to_numeric(df["formuesskatt"], errors="coerce").round().astype("Int64"),
        "personinntekt_est": pd.to_numeric(df["personinntekt_est"], errors="coerce").round().astype("Int64"),
        "finansinntekt_est": pd.to_numeric(df["finansinntekt_est"], errors="coerce").round().astype("Int64"),
        "effektiv_skatt": pd.to_numeric(df["effektiv_skatt_inntekt"], errors="coerce").astype("float32"),
        "profil": df["profil"].astype(str),
        "lonn_palitelig": pd.to_numeric(df["lonn_palitelig"], errors="coerce").fillna(1).astype("int8"),
        "p_inntekt": df["plass_inntekt"].astype("Int16"),
        "p_formue": df["plass_formue"].astype("Int16"),
        "p_skatt": df["plass_skatt"].astype("Int16"),
    }).sort_values(["aar", "kommune", "p_inntekt"]).reset_index(drop=True)

    # Aggregater per kommune og år (ingen navn).
    data: dict[str, dict[str, list]] = {}
    for (aar, kode), g in personer.groupby(["aar", "kommune"], sort=True):
        rad = {}
        for liste in LISTER:
            l = g[g[f"p_{liste}"].notna()]
            verdier = l[liste]
            rad[f"n_{liste}"] = int(len(l))
            rad[f"sum_{liste}"] = int(verdier.sum())
            rad[f"median_{liste}"] = int(verdier.median()) if len(l) else None
            grense = l.loc[l[f"p_{liste}"] == 100, liste]
            rad[f"grense_{liste}"] = int(grense.iloc[0]) if len(grense) else None
        li = g[g["p_inntekt"].notna()]
        lf = g[g["p_formue"].notna()]
        rad["andel_finans"] = _andel_finans(li)
        rad["andel_kapital"] = _andel_kapital(li)
        rad["formuesskatt_formue"] = int(lf["formuesskatt"].fillna(0).sum())
        ufs = _utbytteskatt_kolonne(lf)
        rad["utbytteskatt_fs_formue"] = int(ufs.sum())
        rad["n_utbytte_fs"] = int((ufs > 0).sum())
        alder = int(aar) - lf["fodselsaar"].dropna().astype(int)
        rad["median_alder_formue"] = int(alder.median()) if len(alder) else None
        rad["effektiv_skatt"] = _tall(li["effektiv_skatt"].median()) if len(li) else None
        komplett = rad["n_inntekt"] == 100 and rad["grense_inntekt"] is not None \
            and rad["grense_inntekt"] <= LISTE_MAKS_FOR_KOMPLETT
        rad.update(_lonn_over_grense(g, komplett))
        data.setdefault(str(int(aar)), {})[kode] = rad

    return personer, data


# ---------------------------------------------------------------------------
# BA: postnummer
# ---------------------------------------------------------------------------

def bygg_ba(con: sqlite3.Connection):
    df = pd.read_sql_query(f"SELECT {BA_KOLONNER} FROM ba_dekomp", con)
    personer = pd.DataFrame({
        "aar": df["aar"].astype("int16"),
        "postnummer": df["postnummer"].astype(str).str.zfill(4),
        "plass": df["plass"].astype("int16"),
        "navn": df["navn"].astype(str),
        "fodselsaar": pd.to_numeric(df["fodselsaar"], errors="coerce").astype("Int16"),
        "inntekt": df["inntekt"].astype("int64"),
        "formue": df["formue"].astype("int64"),
        "skatt": df["skatt"].astype("int64"),
        "formuesskatt": pd.to_numeric(df["formuesskatt"], errors="coerce").round().astype("Int64"),
        "personinntekt_est": pd.to_numeric(df["personinntekt_est"], errors="coerce").round().astype("Int64"),
        "finansinntekt_est": pd.to_numeric(df["finansinntekt_est"], errors="coerce").round().astype("Int64"),
        "effektiv_skatt": pd.to_numeric(df["effektiv_skatt_inntekt"], errors="coerce").astype("float32"),
        "profil": df["profil"].astype(str),
        "lonn_palitelig": pd.to_numeric(df["lonn_palitelig"], errors="coerce").fillna(1).astype("int8"),
    }).sort_values(["aar", "postnummer", "plass"]).reset_index(drop=True)

    data: dict[str, dict[str, dict]] = {}
    for (aar, pnr), g in personer.groupby(["aar", "postnummer"], sort=True):
        grense = g.loc[g["plass"] == 15, "inntekt"]
        alder = int(aar) - g["fodselsaar"].dropna().astype(int)
        komplett = len(g) == 15 and len(grense) and int(grense.iloc[0]) <= LISTE_MAKS_FOR_KOMPLETT
        data.setdefault(str(int(aar)), {})[pnr] = {
            "n": int(len(g)),
            "sum_inntekt": int(g["inntekt"].sum()),
            "median_inntekt": int(g["inntekt"].median()),
            "grense_inntekt": int(grense.iloc[0]) if len(grense) else None,
            "sum_formue": int(g["formue"].sum()),
            "median_formue": int(g["formue"].median()),
            "sum_skatt": int(g["skatt"].sum()),
            "formuesskatt": int(g["formuesskatt"].fillna(0).sum()),
            "utbytteskatt_fs": int(_utbytteskatt_kolonne(g).sum()),
            "n_utbytte_fs": int((_utbytteskatt_kolonne(g) > 0).sum()),
            "andel_finans": _andel_finans(g),
            "andel_kapital": _andel_kapital(g),
            "median_alder": int(alder.median()) if len(alder) else None,
            "effektiv_skatt": _tall(g["effektiv_skatt"].median()),
            **_lonn_over_grense(g, bool(komplett)),
        }
    return personer, data


# ---------------------------------------------------------------------------
# Geodata for postnummer
# ---------------------------------------------------------------------------

def bygg_postnummer_geo(kilde: Path | None, med_data: set[str]):
    """Returnerer (meta per postnummer, forenklet GeoJSON eller None)."""
    if kilde is None or not kilde.exists():
        return {}, None
    from shapely.geometry import mapping, shape

    raa = json.load(gzip.open(kilde, "rt", encoding="utf-8"))
    meta: dict[str, dict] = {}
    features = []
    for pnr, e in raa.items():
        senter = (e.get("senterpunkt") or {}).get("coordinates")
        meta[pnr] = {
            "poststed": (e.get("poststed") or "").title(),
            "kommune": e.get("kommunenummer"),
            "lat": round(senter[1], 4) if senter else None,
            "lon": round(senter[0], 4) if senter else None,
        }
        g = e.get("geojson")
        if not g or pnr not in med_data:
            continue
        geom = shape(g.get("geometry", g))
        if not geom.is_valid:
            geom = geom.buffer(0)
        geom = geom.simplify(0.0015, preserve_topology=True)
        if geom.is_empty:
            continue
        gj = mapping(geom)
        gj = json.loads(json.dumps(gj), parse_float=lambda s: round(float(s), 4))
        features.append({
            "type": "Feature",
            "properties": {"postnummer": pnr, "poststed": meta[pnr]["poststed"]},
            "geometry": gj,
        })
    return meta, {"type": "FeatureCollection", "features": features}


# ---------------------------------------------------------------------------
# Privat SQLite med personer
# ---------------------------------------------------------------------------

def navn_sok(navn: str) -> str:
    return " ".join((navn or "").casefold().split())


def skriv_privat_db(privat_dir: Path, vg: pd.DataFrame, ba: pd.DataFrame) -> Path:
    privat_dir.mkdir(parents=True, exist_ok=True)
    sti = privat_dir / PRIVAT_DB
    if sti.exists():
        sti.unlink()
    vg = vg.copy()
    ba = ba.copy()
    vg["navn_sok"] = vg["navn"].map(navn_sok)
    ba["navn_sok"] = ba["navn"].map(navn_sok)
    con = sqlite3.connect(sti)
    vg.to_sql("vg", con, index=False)
    ba.to_sql("ba", con, index=False)

    # Én rad per person (navn + fødselsår) for raskt navnesøk.
    alle = pd.concat([
        vg[["navn", "navn_sok", "fodselsaar", "aar", "kommune"]].assign(kilde="vg"),
        ba[["navn", "navn_sok", "fodselsaar", "aar", "postnummer"]].assign(kilde="ba"),
    ], ignore_index=True)
    alle = alle.sort_values(["navn_sok", "fodselsaar", "aar"])
    indeks = alle.groupby(["navn_sok", "fodselsaar"], dropna=False).agg(
        navn=("navn", "last"),
        forste_aar=("aar", "min"),
        siste_aar=("aar", "max"),
        antall=("aar", "size"),
        kommune=("kommune", lambda s: s.dropna().iloc[-1] if s.notna().any() else None),
        postnummer=("postnummer", lambda s: s.dropna().iloc[-1] if s.notna().any() else None),
    ).reset_index()
    indeks.to_sql("personer", con, index=False)
    con.executescript("""
        CREATE INDEX vg_aar_kommune ON vg(aar, kommune);
        CREATE INDEX vg_person ON vg(navn_sok, fodselsaar);
        CREATE INDEX ba_aar_postnr ON ba(aar, postnummer);
        CREATE INDEX ba_person ON ba(navn_sok, fodselsaar);
        CREATE INDEX personer_navn ON personer(navn_sok);
        ANALYZE;
    """)
    con.commit()
    con.execute("VACUUM")
    con.close()
    with open(sti, "rb") as inn, gzip.open(privat_dir / PRIVAT_GZ, "wb", compresslevel=6) as ut:
        ut.write(inn.read())
    print(f"Skrev {sti} ({sti.stat().st_size / 1e6:.1f} MB) og .gz "
          f"({(privat_dir / PRIVAT_GZ).stat().st_size / 1e6:.1f} MB): "
          f"{len(vg)} VG-rader, {len(ba)} BA-rader, {len(indeks)} personer")
    return sti


# ---------------------------------------------------------------------------
# Forenklet kommunekart
# ---------------------------------------------------------------------------

def bygg_kommune_geo_forenklet() -> dict:
    from shapely.geometry import mapping, shape

    geo = json.loads(KOMMUNE_GEOJSON.read_text(encoding="utf-8"))
    features = []
    for f in geo["features"]:
        geom = shape(f["geometry"])
        if not geom.is_valid:
            geom = geom.buffer(0)
        geom = geom.simplify(0.003, preserve_topology=True)
        gj = json.loads(json.dumps(mapping(geom)), parse_float=lambda s: round(float(s), 4))
        features.append({
            "type": "Feature",
            "properties": {
                "kommunenummer": f["properties"]["kommunenummer"],
                "kommunenavn": f["properties"]["kommunenavn"],
            },
            "geometry": gj,
        })
    return {"type": "FeatureCollection", "features": features}


# ---------------------------------------------------------------------------
# PostgreSQL på Raspberry Pi
# ---------------------------------------------------------------------------

PG_SKJEMA_ONSKET = "skatt"
PG_PREFIKS = "skatt_"   # tabellene heter skatt_vg, skatt_ba og skatt_personer
PG_TABELLER = {
    "vg": [
        ("aar", "smallint"), ("kommune", "text"), ("navn", "text"), ("fodselsaar", "smallint"),
        ("inntekt", "bigint"), ("formue", "bigint"), ("skatt", "bigint"), ("formuesskatt", "bigint"),
        ("personinntekt_est", "bigint"), ("finansinntekt_est", "bigint"), ("effektiv_skatt", "real"),
        ("profil", "text"), ("p_inntekt", "smallint"), ("p_formue", "smallint"), ("p_skatt", "smallint"),
        ("navn_sok", "text"),
    ],
    "ba": [
        ("aar", "smallint"), ("postnummer", "text"), ("plass", "smallint"), ("navn", "text"),
        ("fodselsaar", "smallint"), ("inntekt", "bigint"), ("formue", "bigint"), ("skatt", "bigint"),
        ("formuesskatt", "bigint"), ("personinntekt_est", "bigint"), ("finansinntekt_est", "bigint"),
        ("effektiv_skatt", "real"), ("profil", "text"), ("navn_sok", "text"),
    ],
    "personer": [
        ("navn_sok", "text"), ("fodselsaar", "smallint"), ("navn", "text"), ("forste_aar", "smallint"),
        ("siste_aar", "smallint"), ("antall", "integer"), ("kommune", "text"), ("postnummer", "text"),
    ],
}
PG_INDEKSER = (
    ("vg_aar_kommune", "vg", "(aar, kommune)"),
    ("vg_person", "vg", "(navn_sok, fodselsaar)"),
    ("ba_aar_postnr", "ba", "(aar, postnummer)"),
    ("ba_person", "ba", "(navn_sok, fodselsaar)"),
    ("personer_navn", "personer", "(navn_sok text_pattern_ops)"),
)


def _velg_skjema(pg) -> str:
    """Bruker skjemaet skatt hvis brukeren kan lage det, ellers første skjema
    der brukeren har CREATE (typisk public)."""
    import psycopg

    try:
        with pg.transaction():
            pg.execute(f"CREATE SCHEMA IF NOT EXISTS {PG_SKJEMA_ONSKET}")
    except psycopg.errors.InsufficientPrivilege:
        pass
    rad = pg.execute(
        "SELECT nspname FROM pg_namespace "
        "WHERE has_schema_privilege(current_user, nspname, 'CREATE') "
        "AND nspname NOT LIKE 'pg\\_%%' AND nspname <> 'information_schema' "
        "ORDER BY (nspname = %s) DESC, (nspname = 'public') DESC, nspname LIMIT 1",
        (PG_SKJEMA_ONSKET,),
    ).fetchone()
    if not rad:
        bruker = pg.execute("SELECT current_user, current_database()").fetchone()
        raise SystemExit(
            f"Databasebrukeren {bruker[0]} kan ikke opprette tabeller noe sted i {bruker[1]}. "
            f"Be en admin kjøre: GRANT CREATE ON DATABASE {bruker[1]} TO {bruker[0]};"
        )
    return rad[0]


def _pg_url(argument: str | None) -> str:
    try:
        from dotenv import load_dotenv
        load_dotenv(ROOT / ".env")
    except ModuleNotFoundError:
        pass
    url = (
        argument
        or os.environ.get("SKATT_DATABASE_URL")
        or os.environ.get("REGNSKAP_DATABASE_URL")
        or os.environ.get("DATABASE_URL_REGNSKAP")
        or ""
    ).strip()
    if not url:
        raise SystemExit("Oppgi --pg-url eller sett SKATT_DATABASE_URL / REGNSKAP_DATABASE_URL.")
    return url


def _sqlite_for_opplasting(privat_dir: Path) -> Path:
    sti = privat_dir / PRIVAT_DB
    if sti.exists():
        return sti
    gz = privat_dir / PRIVAT_GZ
    if not gz.exists():
        raise SystemExit(f"Fant verken {sti} eller {gz}.")
    with gzip.open(gz, "rb") as inn, open(sti, "wb") as ut:
        while blokk := inn.read(4 * 1024 * 1024):
            ut.write(blokk)
    return sti


def last_opp_pg(privat_dir: Path, url: str, les_rolle: str | None = None) -> str:
    """Kopierer persondata fra den private SQLite-fila til tabellene skatt_vg,
    skatt_ba og skatt_personer i PostgreSQL. Returnerer skjemaet som ble brukt.

    Lastes inn i *_ny-tabeller og byttes inn i én transaksjon, så siden er oppe
    under hele oppdateringen.
    """
    import psycopg

    kilde = sqlite3.connect(f"file:{_sqlite_for_opplasting(privat_dir)}?mode=ro", uri=True)
    with psycopg.connect(url, connect_timeout=10) as pg:
        skjema = _velg_skjema(pg)
        print(f"Bruker skjemaet {skjema}")

        def t(navn: str) -> str:
            return f'"{skjema}".{PG_PREFIKS}{navn}'

        with pg.cursor() as cur:
            for tabell, kolonner in PG_TABELLER.items():
                ny = t(tabell + "_ny")
                cur.execute(f"DROP TABLE IF EXISTS {ny}")
                cur.execute(f"CREATE TABLE {ny} ({', '.join(f'{k} {typ}' for k, typ in kolonner)})")
                navn = ", ".join(k for k, _ in kolonner)
                antall = 0
                with cur.copy(f"COPY {ny} ({navn}) FROM STDIN") as cp:
                    for rad in kilde.execute(f"SELECT {navn} FROM {tabell}"):
                        cp.write_row(rad)
                        antall += 1
                print(f"Kopierte {antall} rader til {ny}")
        pg.commit()
        with pg.cursor() as cur:
            for tabell in PG_TABELLER:
                cur.execute(f"DROP TABLE IF EXISTS {t(tabell)}")
                cur.execute(f"ALTER TABLE {t(tabell + '_ny')} RENAME TO {PG_PREFIKS}{tabell}")
            for indeks, tabell, kolonner in PG_INDEKSER:
                cur.execute(f"CREATE INDEX {PG_PREFIKS}{indeks} ON {t(tabell)} {kolonner}")
            if les_rolle:
                cur.execute(f'GRANT USAGE ON SCHEMA "{skjema}" TO {les_rolle}')
                for tabell in PG_TABELLER:
                    cur.execute(f"GRANT SELECT ON {t(tabell)} TO {les_rolle}")
        pg.commit()
        with pg.cursor() as cur:
            for tabell in PG_TABELLER:
                cur.execute(f"ANALYZE {t(tabell)}")
        pg.commit()
    kilde.close()
    print(f"Ferdig: persondata ligger i {skjema}.skatt_vg, skatt_ba og skatt_personer.")
    return skjema


# ---------------------------------------------------------------------------

def _kolonnevis(data: dict[str, dict[str, dict]]) -> tuple[list[str], dict]:
    """{aar: {kode: {felt: v}}} -> (felt, {aar: {kode: [v, ...]}}) for mindre filer."""
    felt: list[str] = []
    for per_aar in data.values():
        for rad in per_aar.values():
            for f in rad:
                if f not in felt:
                    felt.append(f)
    return felt, {
        aar: {kode: [rad.get(f) for f in felt] for kode, rad in per_aar.items()}
        for aar, per_aar in data.items()
    }


def _skriv_json(sti: Path, obj) -> None:
    sti.parent.mkdir(parents=True, exist_ok=True)
    sti.write_text(json.dumps(obj, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"Skrev {sti} ({sti.stat().st_size / 1024:.0f} kB)")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", type=Path, help="skatt_dekomp.sqlite")
    ap.add_argument("--endringer", type=Path, help="kommuneendringer_2012_2025.sql")
    ap.add_argument("--postnummer", type=Path, help="postal-codes.json.gz (norwegian-geodata)")
    ap.add_argument("--privat-dir", type=Path, default=PRIVAT_DIR)
    ap.add_argument("--last-opp-pg", action="store_true",
                    help="last persondata inn i PostgreSQL (Raspberry Pi) etter bygging")
    ap.add_argument("--kun-last-opp", action="store_true",
                    help="bare last eksisterende privat fil inn i PostgreSQL")
    ap.add_argument("--pg-url", help="postgresql://... (ellers SKATT_DATABASE_URL / REGNSKAP_DATABASE_URL)")
    ap.add_argument("--pg-les-rolle", help="rolle som skal få SELECT, hvis appen bruker en annen bruker")
    a = ap.parse_args()

    if a.kun_last_opp:
        last_opp_pg(a.privat_dir, _pg_url(a.pg_url), a.pg_les_rolle)
        return
    if not a.db or not a.endringer:
        ap.error("--db og --endringer må oppgis")

    geo = json.loads(KOMMUNE_GEOJSON.read_text(encoding="utf-8"))
    kommuner = {f["properties"]["kommunenummer"]: f["properties"]["kommunenavn"] for f in geo["features"]}
    innbyggere = json.loads(INNBYGGERE.read_text(encoding="utf-8")) if INNBYGGERE.exists() else {}

    con = sqlite3.connect(f"file:{a.db}?mode=ro&immutable=1", uri=True)
    vg_personer, vg_data = bygg_vg(con, les_endringer(a.endringer), kommuner)
    ba_personer, ba_data = bygg_ba(con)
    con.close()

    med_data = set(ba_personer["postnummer"])
    pmeta, pgeo = bygg_postnummer_geo(a.postnummer, med_data)

    _skriv_json(OFFENTLIG_DIR / "kommune_aggregater.json", {
        "kilde": "VG skattelister, topp 100 per kommune etter inntekt, formue og skatt",
        "aar": sorted(int(x) for x in vg_data),
        "kommuner": {
            k: {"navn": n, "fylke": k[:2], "innbyggere": innbyggere.get(k) or None}
            for k, n in sorted(kommuner.items())
        },
        "felt": _kolonnevis(vg_data)[0],
        "data": _kolonnevis(vg_data)[1],
    })
    _skriv_json(OFFENTLIG_DIR / "postnr_aggregater.json", {
        "kilde": "BA skattelister, topp 15 per postnummer etter inntekt",
        "aar": sorted(int(x) for x in ba_data),
        "postnr": {p: pmeta.get(p, {}) for p in sorted(med_data)},
        "felt": _kolonnevis(ba_data)[0],
        "data": _kolonnevis(ba_data)[1],
    })
    if pgeo is not None:
        _skriv_json(POSTNR_GEOJSON, pgeo)
    _skriv_json(KOMMUNE_GEOJSON_S, bygg_kommune_geo_forenklet())

    skriv_privat_db(a.privat_dir, vg_personer, ba_personer)

    if a.last_opp_pg:
        last_opp_pg(a.privat_dir, _pg_url(a.pg_url), a.pg_les_rolle)


if __name__ == "__main__":
    main()
