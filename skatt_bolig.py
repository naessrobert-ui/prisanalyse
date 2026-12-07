# -*- coding: utf-8 -*-
"""Boligpriser per postnummer og kommune til prisanalyse.no/skatt.

Bygger offentlige aggregater (medianer og antall, ingen enkeltboliger) fra den
samme normaliserte masterfila som /bolig bruker. Resultatet har samme form som
skattefilene ({felt, data: {aar: {kode: [verdier]}}}), slik at kartet kan
vise boligtallene som egne mål ved siden av inntekt og formue.

Utvalg:
  * Én rad per annonse (finnkode).
  * Året er året annonsen ble lagt ut (publisert_dato, ellers dato_første).
  * Bare brukte boliger. Nybygg-prosjekter har mange like enheter og andre
    priser, og ville dominert enkelte postnumre.
  * Prisen er prisantydning/totalpris fra annonsen, ikke salgspris.
  * Medianer vises bare når det er minst MIN_N boliger; antallet vises alltid.
"""

from __future__ import annotations

import re

import numpy as np
import pandas as pd

MIN_N = 5
FELT = (
    "bolig_n", "bolig_m2", "bolig_pris",
    "bolig_n_leil", "bolig_m2_leil",
    "bolig_n_ene", "bolig_pris_ene",
)
_POSTNR = re.compile(r"\b(\d{4})\b")


def postnummer_fra_adresse(adresse: pd.Series) -> pd.Series:
    """«Storgata 1, 5003 Bergen» -> «5003». Leter i siste kommadel først."""
    s = adresse.fillna("").astype(str)
    siste = s.str.split(",").str[-1].str.extract(_POSTNR, expand=False)
    hele = s.str.findall(_POSTNR).str[-1]
    return siste.fillna(hele)


def _boligklasse(boligtype: pd.Series) -> pd.Series:
    t = boligtype.fillna("").astype(str).str.casefold()
    return pd.Series(
        np.select(
            [t.str.contains("leilighet"), t.str.contains("enebolig")],
            ["leil", "ene"],
            default="annet",
        ),
        index=boligtype.index,
    )


def forbered(df: pd.DataFrame, pnr_til_kommune: dict[str, str], kommuner: set[str]) -> pd.DataFrame:
    """Gjør masterfila klar: år, postnummer, kommune og boligklasse."""
    if df is None or df.empty:
        return pd.DataFrame(columns=["aar", "postnr", "kommune", "klasse", "m2_pris", "totalpris"])
    d = df.copy()
    if "finnkode" in d.columns:
        d = d.drop_duplicates(subset="finnkode", keep="last")
    if "ny_brukt" in d.columns:
        nb = d["ny_brukt"].fillna("").astype(str).str.strip().str.casefold()
        if (nb == "brukt").any():
            d = d[nb == "brukt"]
    start = d.get("publisert_dato")
    if start is None:
        start = pd.Series(pd.NaT, index=d.index)
    start = pd.to_datetime(start, errors="coerce")
    if "dato_første" in d.columns:
        start = start.fillna(pd.to_datetime(d["dato_første"], errors="coerce"))
    d["aar"] = start.dt.year

    d["totalpris"] = pd.to_numeric(d.get("totalpris"), errors="coerce")
    d["m2_pris"] = pd.to_numeric(d.get("m2_pris"), errors="coerce")
    d.loc[(d["totalpris"] < 300_000) | (d["totalpris"] > 300_000_000), "totalpris"] = np.nan
    d.loc[(d["m2_pris"] < 5_000) | (d["m2_pris"] > 300_000), "m2_pris"] = np.nan

    d["postnr"] = postnummer_fra_adresse(d.get("address", pd.Series("", index=d.index)))
    # Kommune: helst via postnummeret (dagens inndeling), ellers kommune_nr fra annonsen.
    fra_pnr = d["postnr"].map(pnr_til_kommune)
    knr = d.get("kommune_nr", pd.Series(pd.NA, index=d.index))
    knr = pd.to_numeric(knr, errors="coerce").astype("Int64").astype(str).str.zfill(4)
    knr = knr.where(knr.isin(kommuner))
    d["kommune"] = fra_pnr.fillna(knr)
    d["klasse"] = _boligklasse(d.get("boligtype", pd.Series("", index=d.index)))
    d = d.dropna(subset=["aar"])
    d["aar"] = d["aar"].astype(int)
    return d[["aar", "postnr", "kommune", "klasse", "m2_pris", "totalpris"]]


def _aggreger(d: pd.DataFrame, kol: str) -> dict:
    """Vektorisert: én groupby per mål i stedet for en Python-løkke per område."""
    sub = d.dropna(subset=[kol])
    if sub.empty:
        return {}
    nokler = ["aar", kol]
    leil = sub["klasse"] == "leil"
    ene = sub["klasse"] == "ene"

    def median(serie: pd.Series, maske=None) -> pd.Series:
        x = serie if maske is None else serie.where(maske)
        g = x.groupby([sub["aar"], sub[kol]])
        med, ant = g.median(), g.count()
        return med.where(ant >= MIN_N)

    def antall(maske=None) -> pd.Series:
        x = pd.Series(1, index=sub.index) if maske is None else maske.astype(int)
        return x.groupby([sub["aar"], sub[kol]]).sum()

    tab = pd.DataFrame({
        "bolig_n": antall(),
        "bolig_m2": median(sub["m2_pris"]),
        "bolig_pris": median(sub["totalpris"]),
        "bolig_n_leil": antall(leil),
        "bolig_m2_leil": median(sub["m2_pris"], leil),
        "bolig_n_ene": antall(ene),
        "bolig_pris_ene": median(sub["totalpris"], ene),
    })[list(FELT)]
    tab.index.names = nokler
    ut: dict = {}
    for (aar, kode), rad in zip(tab.index, tab.itertuples(index=False)):
        ut.setdefault(str(int(aar)), {})[str(kode)] = [
            None if pd.isna(v) else int(round(float(v))) for v in rad
        ]
    return ut


def bygg(df: pd.DataFrame, pnr_til_kommune: dict[str, str], kommuner: set[str]) -> dict:
    """Returnerer {"felt", "min_n", "postnr": {aar: {pnr: rad}}, "kommune": {...}}."""
    d = forbered(df, pnr_til_kommune, kommuner)
    return {
        "felt": list(FELT),
        "min_n": MIN_N,
        "postnr": _aggreger(d, "postnr"),
        "kommune": _aggreger(d, "kommune"),
        "antall_annonser": int(len(d)),
        "uten_postnr": int(d["postnr"].isna().sum()),
    }
