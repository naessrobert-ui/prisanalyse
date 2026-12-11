# -*- coding: utf-8 -*-
"""Gullpris og USD/NOK for smeltekalkulatoren på blirdetfint.no/gull.

Hentes på serveren, slik at nettleseren slipper å spørre andre nettsteder
direkte (de kan blokkere det), og alle besøkende får samme tall. Svarene
mellomlagres, så kildene får ett kall per TTL uansett trafikk.

Kilder, i prioritert rekkefølge:
  gull:   gold-api.com, goldprice.org
  valuta: Open Exchange Rates (timekurs, krever OXR_APP_ID),
          Norges Bank (offisiell dagskurs), Frankfurter (ECB)

Open Exchange Rates sin gratisplan gir 1 000 kall i måneden. Med én
henting i timen per prosess blir det rundt 744 i en måned med 31 dager.
"""

from __future__ import annotations

import os
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Optional

import requests

GULL_TTL = 300        # gullprisen endrer seg gjennom dagen
VALUTA_TTL = 3600     # timekurs fra Open Exchange Rates; Norges Bank er dagskurs

_TIMEOUT = 6
_HEADERS = {"User-Agent": "blirdetfint.no smeltekalkulator", "Accept": "application/json"}

NORGES_BANK_URL = (
    "https://data.norges-bank.no/api/data/EXR/B.USD.NOK.SP"
    "?format=sdmx-json&lastNObservations=1&locale=no"
)
OXR_URL = "https://openexchangerates.org/api/latest.json?app_id={app_id}&symbols=NOK"
FRANKFURTER_URL = "https://api.frankfurter.dev/v1/latest?from=USD&to=NOK"
GOLD_API_URL = "https://api.gold-api.com/price/XAU"
GOLDPRICE_URL = "https://data-asg.goldprice.org/dbXRates/USD"

_lock = threading.Lock()
_cache: dict[str, tuple[float, dict]] = {}


def hent_json(url: str) -> Any:
    """Eget lite ledd, så testene kan bytte det ut."""
    r = requests.get(url, headers=_HEADERS, timeout=_TIMEOUT)
    r.raise_for_status()
    return r.json()


def _tall(v: Any, lav: float, hoy: float) -> Optional[float]:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if lav <= f <= hoy else None


# -- gull -----------------------------------------------------------------
def _gold_api() -> Optional[dict]:
    j = hent_json(GOLD_API_URL)
    pris = _tall(j.get("price"), 300, 50_000)
    if pris is None:
        return None
    return {"usd_per_oz": pris, "kilde": "gold-api.com", "tid": j.get("updatedAt")}


def _goldprice() -> Optional[dict]:
    j = hent_json(GOLDPRICE_URL)
    item = (j.get("items") or [{}])[0]
    pris = _tall(item.get("xauPrice"), 300, 50_000)
    if pris is None:
        return None
    return {"usd_per_oz": pris, "kilde": "goldprice.org", "tid": j.get("date")}


# -- valuta ---------------------------------------------------------------
def _oxr() -> Optional[dict]:
    app_id = (os.environ.get("OXR_APP_ID") or "").strip()
    if not app_id:
        return None
    j = hent_json(OXR_URL.format(app_id=app_id))
    kurs = _tall((j.get("rates") or {}).get("NOK"), 3, 30)
    if kurs is None:
        return None
    tid = None
    try:
        tid = datetime.fromtimestamp(int(j["timestamp"]), tz=timezone.utc).isoformat()
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        pass
    return {"usdnok": kurs, "kilde": "Open Exchange Rates", "dato": tid[:10] if tid else None, "tid": tid}


def _norges_bank() -> Optional[dict]:
    """SDMX-JSON: dataSets[0].series -> observations, dato i structure."""
    j = hent_json(NORGES_BANK_URL)
    data = j.get("data", j)
    serie = next(iter(data["dataSets"][0]["series"].values()))
    obs = serie["observations"]
    nokkel = max(obs, key=int)
    kurs = _tall(obs[nokkel][0], 3, 30)
    if kurs is None:
        return None
    dato = None
    try:
        dato = data["structure"]["dimensions"]["observation"][0]["values"][int(nokkel)]["id"]
    except (KeyError, IndexError, TypeError, ValueError):
        pass
    return {"usdnok": kurs, "kilde": "Norges Bank", "dato": dato}


def _frankfurter() -> Optional[dict]:
    j = hent_json(FRANKFURTER_URL)
    kurs = _tall((j.get("rates") or {}).get("NOK"), 3, 30)
    if kurs is None:
        return None
    return {"usdnok": kurs, "kilde": "ECB via Frankfurter", "dato": j.get("date")}


# -- felles ---------------------------------------------------------------
def _forste(kilder: list[Callable[[], Optional[dict]]]) -> Optional[dict]:
    for kilde in kilder:
        try:
            svar = kilde()
        except Exception:
            continue
        if svar:
            return svar
    return None


def _mellomlagret(navn: str, ttl: int, kilder: list[Callable[[], Optional[dict]]]) -> Optional[dict]:
    na = time.time()
    with _lock:
        treff = _cache.get(navn)
        if treff and na - treff[0] < ttl:
            return treff[1]
    svar = _forste(kilder)
    with _lock:
        if svar:
            _cache[navn] = (na, svar)
            return svar
        # Alle kilder nede: bruk siste kjente verdi heller enn ingenting.
        gammel = _cache.get(navn)
    if gammel:
        return {**gammel[1], "foreldet": True}
    return None


def hent_kurser() -> dict:
    return {
        "gull": _mellomlagret("gull", GULL_TTL, [_gold_api, _goldprice]),
        "valuta": _mellomlagret("valuta", VALUTA_TTL, [_oxr, _norges_bank, _frankfurter]),
    }


def tom_cache() -> None:
    with _lock:
        _cache.clear()
