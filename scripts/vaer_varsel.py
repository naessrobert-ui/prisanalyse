"""Værside for de faste stedene: /ver/varsel/<sted>.

Siden svarer på tre spørsmål før alt annet: regner det de neste to timene
(radar), resten av dagen og i natt (eller i morgen). Under kommer time for
time, åtte dager fremover og hvor godt Yr og Google stemmer overens.

Kilder:
* MET Locationforecast (Yr): timesvarsel, symboler og dagsvarsel.
* MET Nowcast: radarbasert nedbør i 5-minutterssteg de neste to timene.
* MET Radar: animasjon for landsdelen, proxet via serveren.
* Google Weather: gjenbruker cachen i `weather_comparison` (48 timer). Værsøket
  og dager uten fullt timesvarsel fra Yr henter i tillegg 240 timer ved behov
  (`/ver/api/timeserie/<sted>`).
* Frost: målt nedbør hittil i dag på stasjonen scoreboardet bruker.

Alle tekster lages her, så siden kan testes uten nettleser. Byggefunksjonene
er rene funksjoner; bare `_fetch_*` går mot nettet.
"""
from __future__ import annotations

import bisect
import contextvars
import math
import os
import re
import threading
import time
from collections import Counter
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional
from zoneinfo import ZoneInfo

import requests
from flask import Blueprint, Response, abort, jsonify, make_response, redirect, render_template, request

from scripts.weather_comparison import PLACES
from scripts.weather_comparison import _provider as _comparison_provider

OSLO = ZoneInfo("Europe/Oslo")
#: Tidssonen klokkeslett og døgn regnes i. Norsk tid, men stedets egen tid når
#: et utenlandsk varsel bygges (settes av `_i_stedets_tid`).
_TZ: contextvars.ContextVar[ZoneInfo] = contextvars.ContextVar("vaer_tz", default=OSLO)
MET = "https://api.met.no/weatherapi"
HEADERS = {"User-Agent": "prisanalyse.no/1.0 kontakt@prisanalyse.no"}
RADAR_AREA = {"bergen": "western_norway", "kvamskogen": "western_norway"}
#: Steder som får Googles dagsvarsel (ett ekstra Google-kall i timen per sted).
GOOGLE_DAYS_PLACES = {"bergen"}

#: Steder med WeatherNext 3. Cron-jobben lagrer varselet hver time, så siden
#: leser bare det lagrede og gjør ingen egne Earth Engine-kall.
WEATHERNEXT_PLACES = {"bergen", "kvamskogen"}
#: Eldre lagret WeatherNext-varsel enn dette vises ikke.
WEATHERNEXT_MAX_AGE = timedelta(hours=12)

#: Timer med minst så mye nedbør regnes som "regn" i tekstene.
WET_MM = 0.1
#: Google oppgir ofte hundredeler. Fra denne grensen omtales det som "litt yr".
GOOGLE_DRIZZLE_MM = 0.03

vaer_varsel = Blueprint("vaer_varsel", __name__)

# ---------------------------------------------------------------------------
# Steder: de faste (Bergen, Kvamskogen) og vilkårlige punkt ("p60.628_6.417")
# ---------------------------------------------------------------------------

_PUNKT_RE = re.compile(r"^p(-?\d{1,2}(?:\.\d{1,4})?)_(-?\d{1,3}(?:\.\d{1,4})?)$")
#: Navn brukeren har søkt opp for et punkt. Bare til visning og AI-teksten.
_PUNKT_NAVN: dict[str, str] = {}


def punkt_id(lat: float, lon: float) -> str:
    """Stabil id for et punkt, avrundet til ca. 100 m så like søk deler cache."""
    return f"p{lat:.3f}_{lon:.3f}"


def registrer_navn(place: str, navn: Optional[str]) -> None:
    navn = (navn or "").strip()[:80]
    if navn and place not in PLACES:
        if len(_PUNKT_NAVN) > 5000:
            _PUNKT_NAVN.clear()
        _PUNKT_NAVN[place] = navn


def sted_info(place: str) -> Optional[dict[str, Any]]:
    """Navn, koordinater og hvilke kilder som finnes for et sted, eller None."""
    if place in PLACES:
        p = PLACES[place]
        return {"id": place, "name": p["name"], "lat": p["lat"], "lon": p["lon"],
                "fast": True, "norge": True, "tz": "Europe/Oslo"}
    m = _PUNKT_RE.match(place or "")
    if not m:
        return None
    lat, lon = float(m.group(1)), float(m.group(2))
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return None
    from scripts.open_meteo_varsel import i_norge

    return {"id": place, "name": _PUNKT_NAVN.get(place) or "Valgt sted", "lat": lat, "lon": lon,
            "fast": False, "norge": i_norge(lat, lon), "tz": tidssone(lat, lon)}

#: Snarveier nederst på varselsiden (forsiden på blirdetfint.no), i Yr-stil.
VAERSIDER = [
    ("🏃", "Aktivt varsel", "/ver/aktivt-varsel"),
    ("✈️", "Ferieplanlegger", "/ver/ferieplanlegger"),
    ("🌦️", "Yr mot Google", "/ver/sammenlign"),
    ("🌧️", "Nedbør", "/ver/nedbor"),
    ("☀️", "Solskinn", "/ver/solskinn"),
    ("💨", "Vind", "/ver/vind"),
    ("🌡️", "Min. temperatur", "/ver/min-temp"),
    ("❄️", "Snømengde", "/ver/sno"),
    ("📊", "Snøprognoser", "/ver/varsel-kvamskogen"),
    ("🗺️", "Løypekart Kvamskogen", "/ver/skiloyper-kvamskogen"),
    ("🧭", "Værnormaler", "/ver/normaler"),
    ("📈", "Sammenlign to år", "/ver/temp-sammenlign"),
]


# ---------------------------------------------------------------------------
# Hjelpere
# ---------------------------------------------------------------------------

def _num(value: Any) -> Optional[float]:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if result == result else None  # NaN -> None


def _parse_time(value: str) -> Optional[datetime]:
    try:
        result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return result.astimezone(timezone.utc) if result.tzinfo else None


def _local(value: datetime) -> datetime:
    return value.astimezone(_TZ.get())


class _i_stedets_tid:
    """Kontekst der `_local` og døgngrensene bruker stedets tidssone."""

    def __init__(self, tz: Optional[str]):
        self.sone = ZoneInfo(tz or "Europe/Oslo")

    def __enter__(self):
        self._token = _TZ.set(self.sone)

    def __exit__(self, *exc):
        _TZ.reset(self._token)


def _hh(value: datetime) -> str:
    return f"{_local(value).hour:02d}"


def mm_text(value: float) -> str:
    """0,4 / 1,3 / 9 (hele mm over 5, som Yr)."""
    if value >= 5:
        return f"{int(value + 0.5):d}"  # vanlig avrunding, ikke bankers
    return f"{value:.1f}".replace(".", ",")


def _ranges(hours: list[datetime]) -> list[tuple[datetime, datetime]]:
    """Sammenhengende timer -> [(start, slutt)] der slutt er timen etter siste."""
    spans: list[tuple[datetime, datetime]] = []
    for hour in sorted(hours):
        if spans and spans[-1][1] == hour:
            spans[-1] = (spans[-1][0], hour + timedelta(hours=1))
        else:
            spans.append((hour, hour + timedelta(hours=1)))
    return spans


def _range_text(spans: list[tuple[datetime, datetime]], day_end: datetime) -> str:
    parts = []
    for start, end in spans:
        if end >= day_end:
            parts.append(f"fra kl. {_hh(start)}")
        elif end - start == timedelta(hours=1):
            parts.append(f"kl. {_hh(start)}")
        else:
            parts.append(f"kl. {_hh(start)}–{_hh(end)}")
    if len(parts) > 1:
        return ", ".join(parts[:-1]) + " og " + parts[-1]
    return parts[0] if parts else ""


SYMBOL_TEXT = [
    ("thunder", "Torden"), ("heavysleet", "Kraftig sludd"), ("lightsleet", "Lett sludd"),
    ("sleet", "Sludd"), ("heavysnow", "Kraftig snø"), ("lightsnow", "Lett snø"), ("snow", "Snø"),
    ("heavyrainshowers", "Kraftige regnbyger"), ("lightrainshowers", "Lette regnbyger"),
    ("rainshowers", "Regnbyger"), ("heavyrain", "Kraftig regn"), ("lightrain", "Lett regn"),
    ("rain", "Regn"), ("fog", "Tåke"), ("partlycloudy", "Delvis skyet"), ("fair", "Lettskyet"),
    ("clearsky", "Klarvær"), ("cloudy", "Skyet"),
]


def feels_like(temp: Optional[float], wind: Optional[float]) -> Optional[float]:
    """Effektiv temperatur med vindavkjøling (JAG/TI), slik Yr viser «Føles som».

    Yr bruker formelen også over 10 grader. Over 20 grader og i svak vind
    (under 1,34 m/s = 4,8 km/t) gir formelen ingen mening, og vi viser lufttemperaturen.
    """
    if temp is None:
        return None
    if wind is None or wind < 1.34 or temp > 20:
        return temp
    v = (wind * 3.6) ** 0.16
    return min(temp, 13.12 + 0.6215 * temp - 11.37 * v + 0.3965 * temp * v)


def symbol_text(symbol: Optional[str]) -> str:
    for key, text in SYMBOL_TEXT:
        if symbol and symbol.startswith(key):
            return text
    return ""


# ---------------------------------------------------------------------------
# Yr
# ---------------------------------------------------------------------------

def parse_yr(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Locationforecast -> én rad per tidspunkt med de feltene siden bruker."""
    rows = []
    for item in (payload.get("properties") or {}).get("timeseries") or []:
        t = _parse_time(item.get("time"))
        if t is None:
            continue
        data = item.get("data") or {}
        inst = (data.get("instant") or {}).get("details") or {}
        row: dict[str, Any] = {
            "time": t,
            "temp": _num(inst.get("air_temperature")),
            "wind": _num(inst.get("wind_speed")),
            "gust": _num(inst.get("wind_speed_of_gust")),
            "wind_dir": _num(inst.get("wind_from_direction")),
            "cloud": _num(inst.get("cloud_area_fraction")),
            "n1": None, "n6": None,
        }
        for key, hours in (("next_1_hours", "n1"), ("next_6_hours", "n6")):
            block = data.get(key) or {}
            details = block.get("details") or {}
            symbol = (block.get("summary") or {}).get("symbol_code")
            if symbol is None and "precipitation_amount" not in details:
                continue
            row[hours] = {
                "symbol": symbol,
                "rain": _num(details.get("precipitation_amount")) or 0.0,
                "rain_min": _num(details.get("precipitation_amount_min")),
                "rain_max": _num(details.get("precipitation_amount_max")),
                "pop": _num(details.get("probability_of_precipitation")),
                "tmax": _num(details.get("air_temperature_max")),
                "tmin": _num(details.get("air_temperature_min")),
            }
        rows.append(row)
    rows.sort(key=lambda r: r["time"])
    return rows


def yr_hours(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Bare timene med eget timesvarsel (normalt de første ~60 timene)."""
    return [r for r in rows if r["n1"] is not None]


def slices(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Del tidslinjen i ikke-overlappende biter: timer først, så seks-timersblokker."""
    result = []
    cursor: Optional[datetime] = None
    for row in rows:
        block, length = (row["n1"], 1) if row["n1"] else (row["n6"], 6)
        if block is None or (cursor is not None and row["time"] < cursor):
            continue
        end = row["time"] + timedelta(hours=length)
        result.append({"start": row["time"], "end": end, "symbol": block["symbol"],
                       "rain": block["rain"], "rain_min": block.get("rain_min"),
                       "rain_max": block.get("rain_max"), "pop": block.get("pop"),
                       "tmax": block.get("tmax"), "tmin": block.get("tmin"),
                       "temp": row.get("temp"), "wind": row.get("wind"), "gust": row.get("gust")})
        cursor = end
    return result


# ---------------------------------------------------------------------------
# Byggeklosser for siden
# ---------------------------------------------------------------------------

def _google_index(google_hours: list[dict[str, Any]]) -> dict[datetime, dict[str, Any]]:
    index = {}
    for hour in google_hours or []:
        t = _parse_time(hour.get("start"))
        if t is not None:
            index[t] = hour
    return index


def build_hours(rows: list[dict[str, Any]], google_hours: list[dict[str, Any]],
                start: datetime, count: int = 25) -> list[dict[str, Any]]:
    google = _google_index(google_hours)
    result = []
    for row in yr_hours(rows):
        if row["time"] < start or len(result) >= count:
            continue
        n1 = row["n1"]
        g = google.get(row["time"]) or {}
        g_temp, g_rain = _num(g.get("temp")), _num(g.get("rain"))
        disagree = False
        if g_rain is not None and abs(n1["rain"] - g_rain) >= 1.0:
            disagree = True
        if g_temp is not None and row["temp"] is not None and abs(row["temp"] - g_temp) >= 2.5:
            disagree = True
        local = _local(row["time"])
        result.append({
            "time": local.isoformat(), "hour": local.hour,
            "symbol": n1["symbol"], "temp": row["temp"], "rain": n1["rain"],
            "rain_min": n1["rain_min"], "rain_max": n1["rain_max"], "pop": n1["pop"],
            "wind": row["wind"], "gust": row["gust"], "wind_dir": row["wind_dir"],
            "g_temp": g_temp, "g_rain": g_rain, "disagree": disagree,
        })
    return result


PERIODS = (("natt", 0), ("morgen", 6), ("ettermiddag", 12), ("kveld", 18))
WEEKDAYS = ["Mandag", "Tirsdag", "Onsdag", "Torsdag", "Fredag", "Lørdag", "Søndag"]


def _period_symbol(parts: list[dict[str, Any]]) -> Optional[str]:
    if not parts:
        return None
    total = sum(p["rain"] for p in parts)
    if total >= 0.3:
        return max(parts, key=lambda p: p["rain"])["symbol"]
    weight: Counter = Counter()
    for p in parts:
        if p["symbol"]:
            weight[p["symbol"]] += (p["end"] - p["start"]).total_seconds()
    return weight.most_common(1)[0][0] if weight else None


def build_days(rows: list[dict[str, Any]], google_hours: list[dict[str, Any]],
               observed: dict[datetime, float], now: datetime, count: int = 11) -> list[dict[str, Any]]:
    """Døgn i lokal tid så langt Yr har varsel (opptil elleve). I dag tar med målt nedbør
    for timene som er gått. Etter åtte døgn tas bare hele døgn med (minst 18 timer), så
    WeatherNext overtar for et halvt siste Yr-døgn i stedet for å vise halve summer."""
    parts = slices(rows)
    google = _google_index(google_hours)
    today = _local(now).date()
    days = []
    for offset in range(count):
        date = today + timedelta(days=offset)
        day_start = datetime(date.year, date.month, date.day, tzinfo=_TZ.get())
        day_end = day_start + timedelta(days=1)
        in_day = [p for p in parts if day_start <= _local(p["start"] + (p["end"] - p["start"]) / 2) < day_end]
        if offset > 0 and not in_day:
            break
        if offset >= 8 and sum((p["end"] - p["start"]).total_seconds() for p in in_day) < 18 * 3600:
            break
        periods = []
        for name, hour in PERIODS:
            p_start = day_start + timedelta(hours=hour)
            p_end = p_start + timedelta(hours=6)
            chunk = [p for p in in_day if p_start <= _local(p["start"] + (p["end"] - p["start"]) / 2) < p_end]
            obs = sum(v for t, v in observed.items() if p_start <= _local(t) < p_end) if offset == 0 else 0.0
            periods.append({
                "name": name, "symbol": _period_symbol(chunk),
                "rain": round(sum(p["rain"] for p in chunk) + obs, 1),
                "observed": bool(obs) and not chunk,
                **_periode_temp_vind(chunk, [r for r in rows if p_start <= _local(r["time"]) < p_end]),
            })
        day_rows = [r for r in rows if day_start <= _local(r["time"]) < day_end]
        winds = [r["wind"] for r in day_rows if r["wind"] is not None]
        gusts = [r["gust"] for r in day_rows if r["gust"] is not None]
        temps = [r["temp"] for r in day_rows if r["temp"] is not None]
        temps += [v for p in in_day for v in (p["tmax"], p["tmin"]) if v is not None]
        observed_today = round(sum(observed.values()), 1) if offset == 0 else None
        yr_rain = sum(p["rain"] for p in in_day) + (observed_today or 0.0)
        # Yr sitt intervall (10- og 90-persentil) per blokk; mangler det, brukes forventet.
        yr_min = sum(p["rain"] if p.get("rain_min") is None else p["rain_min"] for p in in_day) + (observed_today or 0.0)
        yr_max = sum(p["rain"] if p.get("rain_max") is None else p["rain_max"] for p in in_day) + (observed_today or 0.0)

        # Google teller bare når hele resten av døgnet er dekket.
        first_needed = max(day_start, _local(now).replace(minute=0, second=0, microsecond=0))
        needed = []
        t = first_needed
        while t < day_end:
            needed.append(t.astimezone(timezone.utc))
            t += timedelta(hours=1)
        g_rain = None
        if needed and all(n in google and _num(google[n].get("rain")) is not None for n in needed):
            g_rain = round(sum(_num(google[n]["rain"]) for n in needed) + (observed_today or 0.0), 1)

        days.append({
            "date": date.isoformat(),
            "label": "I dag" if offset == 0 else ("I morgen" if offset == 1 else WEEKDAYS[date.weekday()]),
            "weekday": WEEKDAYS[date.weekday()],
            "periods": periods,
            "tmin": round(min(temps)) if temps else None,
            "tmax": round(max(temps)) if temps else None,
            "rain": round(yr_rain, 1),
            "rain_min": round(yr_min, 1),
            "rain_max": round(yr_max, 1),
            "pop_max": max((p["pop"] for p in in_day if p.get("pop") is not None), default=None),
            "g_rain": g_rain,
            "observed": observed_today,
            "wind_max": round(max(winds)) if winds else None,
            "gust_max": round(max(gusts)) if gusts else None,
            "wind_dir": dominerende_vindretning(day_rows),
        })
    return days


def _periode_temp_vind(chunk: list[dict[str, Any]], rader: list[dict[str, Any]]) -> dict[str, Any]:
    """Temperatur og vind for en seks-timersperiode, slik nedbøren allerede vises.

    temp er snittet av øyeblikksverdiene i perioden (det man typisk merker),
    tmin/tmax tar også med Yr sine min/maks for seks-timersblokkene. vind er
    sterkeste middelvind, kast sterkeste vindkast."""
    temps = [r["temp"] for r in rader if r.get("temp") is not None]
    ytre = temps + [v for p in chunk for v in (p.get("tmax"), p.get("tmin")) if v is not None]
    vind = [r["wind"] for r in rader if r.get("wind") is not None]
    kast = [r["gust"] for r in rader if r.get("gust") is not None]
    if not temps and ytre:
        temps = [(max(ytre) + min(ytre)) / 2]
    return {
        "temp": round(sum(temps) / len(temps)) if temps else None,
        "tmin": round(min(ytre)) if ytre else None,
        "tmax": round(max(ytre)) if ytre else None,
        "wind": round(max(vind)) if vind else None,
        "gust": round(max(kast)) if kast else None,
        "wind_dir": dominerende_vindretning(rader) if vind else None,
    }


def dominerende_vindretning(rows: list[dict[str, Any]]) -> Optional[int]:
    """Hvor vinden mest kommer fra (grader), vektet etter styrke. None når den er skiftende.

    Vektorsnitt: sterk vind fra sør teller mer enn svak bris fra nord. Peker
    vektorene i alle retninger (resultanten under 35 % av summen), er det ingen
    retning å vise.
    """
    x = y = total = 0.0
    for r in rows:
        v, d = r.get("wind"), r.get("wind_dir")
        if v is None or d is None or v <= 0:
            continue
        x += v * math.sin(math.radians(d))
        y += v * math.cos(math.radians(d))
        total += v
    if total <= 0 or math.hypot(x, y) < 0.35 * total:
        return None
    return round(math.degrees(math.atan2(x, y))) % 360


def _wn_symbol(rain: float, sky: Optional[float], night: bool) -> str:
    """Yr-symbolkode fra WeatherNext-nedbør (mm per seksjon) og skydekke (%)."""
    if rain >= 6:
        return "heavyrain"
    if rain >= 1.5:
        return "rain"
    if rain >= 0.3:
        return "lightrain"
    sky = 70.0 if sky is None else sky
    suffix = "_night" if night else "_day"
    if sky < 20:
        return "clearsky" + suffix
    if sky < 45:
        return "fair" + suffix
    if sky < 75:
        return "partlycloudy" + suffix
    return "cloudy"


def weathernext_by_day(varsel: Optional[dict[str, Any]], now: datetime) -> dict[str, dict[str, Any]]:
    """WeatherNext per lokal dato: temperatur med 80 %-spenn, nedbør og fire seksjoner.

    Timesummer i WeatherNext gjelder timen som starter på klokkeslettet (se
    `scripts.weathernext`), så timene kan summeres rett per seksjon.
    """
    if not varsel:
        return {}
    by_date: dict[str, list[tuple[datetime, dict[str, Any]]]] = {}
    for h in varsel.get("timer") or []:
        t = _parse_time(h.get("t", ""))
        if t is None or t < now - timedelta(hours=1):
            continue
        by_date.setdefault(_local(t).date().isoformat(), []).append((_local(t), h))

    def mean(h: dict[str, Any], key: str, stat: str = "mean") -> Optional[float]:
        return _num((h.get(key) or {}).get(stat))

    result: dict[str, dict[str, Any]] = {}
    for date, hrs in by_date.items():
        temps = [v for _, h in hrs if (v := mean(h, "temp")) is not None]
        if not temps:
            continue
        lows = [v for _, h in hrs if (v := mean(h, "temp", "p10")) is not None]
        highs = [v for _, h in hrs if (v := mean(h, "temp", "p90")) is not None]
        winds = [v for _, h in hrs if (v := mean(h, "vind")) is not None]
        periods = []
        for name, start in PERIODS:
            chunk = [h for t, h in hrs if start <= t.hour < start + 6]
            if not chunk:
                periods.append({"name": name, "symbol": None, "rain": 0.0, "observed": False})
                continue
            rain = sum(mean(h, "regn") or 0.0 for h in chunk)
            skies = [v for h in chunk if (v := mean(h, "sky")) is not None]
            ptemps = [v for h in chunk if (v := mean(h, "temp")) is not None]
            periods.append({
                "name": name,
                "symbol": _wn_symbol(rain, sum(skies) / len(skies) if skies else None, name in ("natt", "kveld")),
                "rain": round(rain, 1), "observed": False,
                "tmin": round(min(ptemps)) if ptemps else None,
                "tmax": round(max(ptemps)) if ptemps else None,
                "temp": round(sum(ptemps) / len(ptemps)) if ptemps else None,
                "wind": round(max(pv)) if (pv := [v for h in chunk if (v := mean(h, "vind")) is not None]) else None,
            })
        result[date] = {
            "hours": len(hrs),
            "tmin": round(min(temps)), "tmax": round(max(temps)),
            "lo": round(min(lows)) if lows else None, "hi": round(max(highs)) if highs else None,
            "rain": round(sum(mean(h, "regn") or 0.0 for _, h in hrs), 1),
            "rain_hi": round(sum(mean(h, "regn", "p90") or 0.0 for _, h in hrs), 1),
            "rain_lo": (round(sum(mean(h, "regn", "p10") or 0.0 for _, h in hrs), 1)
                        if any(mean(h, "regn", "p10") is not None for _, h in hrs) else None),
            "wind_max": round(max(winds)) if winds else None,
            "periods": periods,
        }
    return result


def weathernext_extra_days(wn_days: dict[str, dict[str, Any]], last_yr_date: Optional[str],
                           min_hours: int = 18) -> list[dict[str, Any]]:
    """Dager etter at Yr slutter, i samme form som `build_days`, merket som WeatherNext."""
    extra = []
    for date in sorted(wn_days):
        if last_yr_date and date <= last_yr_date:
            continue
        d = wn_days[date]
        if d["hours"] < min_hours:
            continue
        weekday = WEEKDAYS[datetime.fromisoformat(date).weekday()]
        extra.append({
            "date": date, "label": weekday, "weekday": weekday, "source": "weathernext",
            "periods": d["periods"], "tmin": d["tmin"], "tmax": d["tmax"],
            "lo": d["lo"], "hi": d["hi"], "rain": d["rain"], "rain_hi": d["rain_hi"],
            "rain_min": d.get("rain_lo"), "rain_max": d["rain_hi"],
            "g_rain": None, "observed": None, "wind_max": d["wind_max"], "gust_max": None,
        })
    return extra


def _window(rows: list[dict[str, Any]], start: datetime, end: datetime) -> list[dict[str, Any]]:
    return [r for r in yr_hours(rows) if start <= r["time"] < end]


def rest_of_day(rows, google_hours, now: datetime) -> Optional[dict[str, Any]]:
    hour_now = now.replace(minute=0, second=0, microsecond=0)
    local = _local(hour_now)
    day_end = (local.replace(hour=0) + timedelta(days=1)).astimezone(timezone.utc)
    hours = _window(rows, hour_now, day_end)
    if not hours:
        return None
    wet = [h["time"] for h in hours if h["n1"]["rain"] >= WET_MM]
    total = sum(h["n1"]["rain"] for h in hours)
    temps = [h for h in hours if h["temp"] is not None]
    warmest = max(temps, key=lambda h: h["temp"]) if temps else None

    if not wet:
        symbols = Counter(h["n1"]["symbol"] for h in hours if h["n1"]["symbol"])
        head, icon, wet_flag = "Tørt resten av dagen", (symbols.most_common(1)[0][0] if symbols else "cloudy"), False
    elif wet[0] <= hour_now:
        dry = [h["time"] for h in hours if h["time"] > wet[0] and h["n1"]["rain"] < WET_MM]
        head = f"Regn nå, tørt fra kl. {_hh(dry[0])}" if dry else "Regn resten av dagen"
        icon, wet_flag = max(hours, key=lambda h: h["n1"]["rain"])["n1"]["symbol"], True
    else:
        head, wet_flag = f"Tørt til kl. {_hh(wet[0])}", False
        icon = next(h["n1"]["symbol"] for h in hours if h["time"] < wet[0])

    parts = []
    if warmest and warmest["time"] > hour_now:
        parts.append(f"Opptil {round(warmest['temp'])}° rundt kl. {_hh(warmest['time'])}.")
    if wet:
        parts.append(f"Yr: {mm_text(total)} mm {_range_text(_ranges(wet), day_end)}.")

    google = _google_index(google_hours)
    g_hours = [google[h["time"]] for h in hours if h["time"] in google and _num(google[h["time"]].get("rain")) is not None]
    google_text = None
    if len(g_hours) == len(hours):
        g_total = sum(_num(g["rain"]) for g in g_hours)
        g_wet = [h["time"] for h in hours if _num(google[h["time"]]["rain"]) >= GOOGLE_DRIZZLE_MM]
        if not g_wet:
            google_text = "Google: tørt."
        else:
            word = "litt yr" if max(_num(google[t]["rain"]) for t in g_wet) < 0.3 else "regn"
            google_text = f"Google: {word} {_range_text(_ranges(g_wet), day_end)}, til sammen {mm_text(g_total)} mm."
    return {"head": head, "icon": icon, "wet": wet_flag, "text": " ".join(parts), "google": google_text}


def night_or_tomorrow(rows, google_hours, now: datetime) -> Optional[dict[str, Any]]:
    local = _local(now)
    midnight = local.replace(hour=0, minute=0, second=0, microsecond=0)
    if local.hour < 20:
        title, start, end = "I natt", midnight + timedelta(hours=22), midnight + timedelta(days=1, hours=8)
    else:
        title, start, end = "I morgen", midnight + timedelta(days=1, hours=8), midnight + timedelta(days=1, hours=22)
    start_u, end_u = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    hours = _window(rows, start_u, end_u)
    if not hours:
        return None
    total = sum(h["n1"]["rain"] for h in hours)
    wet = [h for h in hours if h["n1"]["rain"] >= WET_MM]
    parts = []
    if not wet:
        symbols = Counter(h["n1"]["symbol"] for h in hours if h["n1"]["symbol"])
        head, icon, wet_flag = "Opphold", (symbols.most_common(1)[0][0] if symbols else "cloudy"), False
        temps = [h["temp"] for h in hours if h["temp"] is not None]
        if temps:
            parts.append(f"{round(min(temps))}° til {round(max(temps))}°.")
    else:
        peak = max(hours, key=lambda h: h["n1"]["rain"])
        head = f"Regn, {mm_text(total)} mm" if total >= 1 else f"Litt regn, {mm_text(total)} mm"
        icon, wet_flag = peak["n1"]["symbol"], True
        heavy = [h["time"] for h in hours if h["n1"]["rain"] >= 0.5 * peak["n1"]["rain"]]
        for s, e in _ranges(heavy):
            if s <= peak["time"] < e:
                parts.append(f"Mest mellom kl. {_hh(s)} og {_hh(e)}." if e - s > timedelta(hours=1)
                             else f"Mest rundt kl. {_hh(s)}.")
        last_wet = wet[-1]["time"]
        dry = [h["time"] for h in hours if h["time"] > last_wet]
        if dry:
            parts.append(f"Tørt igjen fra kl. {_hh(dry[0])}.")
    winds = [h["wind"] for h in hours if h["wind"] is not None]
    if winds and max(winds) >= 8:
        parts.append(f"Vind opptil {round(max(winds))} m/s.")
    google = _google_index(google_hours)
    google_text = None
    if all(h["time"] in google and _num(google[h["time"]].get("rain")) is not None for h in hours):
        g_total = sum(_num(google[h["time"]]["rain"]) for h in hours)
        google_text = "Google: tørt." if g_total < 0.05 else f"Google: {mm_text(g_total)} mm."
    return {"title": title, "head": head, "icon": icon, "wet": wet_flag,
            "text": " ".join(parts), "google": google_text}


def best_window(rows, now: datetime) -> Optional[dict[str, Any]]:
    """Lengste sammenhengende oppholdsperiode mellom kl. 07 og 22, i dag eller i morgen."""
    local = _local(now)
    for offset, label in ((0, "i dag"), (1, "i morgen")):
        day = local.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=offset)
        start = max(day + timedelta(hours=7), local.replace(minute=0, second=0, microsecond=0))
        end = day + timedelta(hours=22)
        if end - start < timedelta(hours=2):
            continue
        hours = _window(rows, start.astimezone(timezone.utc), end.astimezone(timezone.utc))
        good = [h for h in hours if h["n1"]["rain"] < WET_MM and (h["n1"]["pop"] or 0) < 30
                and (h["wind"] or 0) < 8]
        spans = _ranges([h["time"] for h in good])
        if not spans:
            return {"label": label, "text": None}
        s, e = max(spans, key=lambda span: span[1] - span[0])
        if e - s < timedelta(hours=2):
            return {"label": label, "text": None}
        temps = [h["temp"] for h in good if s <= h["time"] < e and h["temp"] is not None]
        lo, hi = round(min(temps)), round(max(temps))
        temp_text = f"{hi}°" if lo == hi else f"{lo}–{hi}°"
        return {"label": label, "text": f"kl. {_hh(s)}–{_hh(e)}, opphold og {temp_text}"}
    return None


def agreement(hours: list[dict[str, Any]]) -> Optional[dict[str, str]]:
    both = [h for h in hours if h["g_rain"] is not None]
    if len(both) < 12:
        return None
    yr = sum(h["rain"] for h in both)
    g = sum(h["g_rain"] for h in both)
    first_yr = next((i for i, h in enumerate(both) if h["rain"] >= WET_MM), None)
    first_g = next((i for i, h in enumerate(both) if h["g_rain"] >= WET_MM), None)
    if yr < 0.2 and g < 0.2:
        title, text = "Yr og Google er enige", "Begge venter tørt vær det neste døgnet."
    elif abs(yr - g) <= max(1.0, 0.3 * max(yr, g)):
        title = "Yr og Google er enige om regnet"
        text = f"Begge venter rundt {mm_text((yr + g) / 2)} mm det neste døgnet."
        if first_yr is not None and first_g is not None and abs(first_yr - first_g) >= 2:
            g_hour, y_hour = both[first_g]["hour"], both[first_yr]["hour"]
            word = "tidligere" if first_g < first_yr else "senere"
            text += f" Google tror det starter litt {word}, kl. {g_hour:02d} mot kl. {y_hour:02d} hos Yr."
    else:
        title = "Yr og Google er uenige om regnet"
        text = f"Yr venter {mm_text(yr)} mm og Google {mm_text(g)} mm det neste døgnet."
    diffs = [h["g_temp"] - h["temp"] for h in both if h["g_temp"] is not None and h["temp"] is not None]
    if diffs:
        mean = sum(diffs) / len(diffs)
        if abs(mean) >= 1.5:
            text += f" Google er i snitt {abs(mean):.0f}° {'kaldere' if mean < 0 else 'varmere'}."
    return {"title": title, "text": text}


def parse_nowcast(payload: dict[str, Any], now: datetime) -> dict[str, Any]:
    props = payload.get("properties") or {}
    coverage = (props.get("meta") or {}).get("radar_coverage")
    steps, temp, wind, wind_dir = [], None, None, None
    for item in props.get("timeseries") or []:
        t = _parse_time(item.get("time"))
        details = ((item.get("data") or {}).get("instant") or {}).get("details") or {}
        if t is None:
            continue
        if temp is None:
            temp, wind = _num(details.get("air_temperature")), _num(details.get("wind_speed"))
            wind_dir = _num(details.get("wind_from_direction"))
        minutes = (t - now).total_seconds() / 60
        if -5 < minutes <= 120:
            rate = _num(details.get("precipitation_rate"))
            steps.append({"time": _local(t).strftime("%H:%M"), "minutes": round(minutes), "rate": rate or 0.0})
    return {"available": coverage == "ok" and bool(steps), "coverage": coverage, "steps": steps,
            "temp": temp, "wind": wind, "wind_dir": wind_dir}


def observed_rain(rows: list[dict[str, Any]], now: datetime) -> dict[datetime, float]:
    """Frost-rader -> {timens start (UTC): mm} for timene i dag lokal tid."""
    midnight = _local(now).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
    result = {}
    for row in rows:
        if row.get("element") != "sum(precipitation_amount PT1H)":
            continue
        end = _parse_time(row.get("reference_time"))
        value = _num(row.get("value"))
        if end is None or value is None:
            continue
        start = end - timedelta(hours=1)
        if midnight <= start and end <= now:
            result[start] = value
    return result


def trust_text(score_rows: list[dict[str, Any]], place: str, days: int) -> Optional[dict[str, str]]:
    names = {"temp": "temperatur", "rain": "nedbør", "wind": "vind", "gust": "vindkast"}
    yr, google = [], []
    for row in score_rows:
        if row.get("place") != place or row.get("bucket") != "alle" or row.get("element") not in names:
            continue
        if row.get("winner") == "yr":
            yr.append(names[row["element"]])
        elif row.get("winner") == "google":
            google.append(names[row["element"]])

    def join(items: list[str]) -> str:
        return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " og " + items[-1]

    if not yr and not google:
        return {"title": "Ingen klar vinner ennå",
                "text": f"Siste {days} dager er forskjellene mellom Yr og Google for små til å kåre en vinner."}
    where = ("på " if place == "kvamskogen" else "i ") + PLACES[place]["name"].split()[0]
    if yr and not google:
        title = f"Yr har truffet best {where}"
    elif google and not yr:
        title = f"Google har truffet best {where}"
    else:
        title = "Yr og Google er gode på hver sine ting"
    parts = []
    if yr:
        parts.append(f"Yr bommet minst på {join(yr)}")
    if google:
        parts.append(f"Google bommet minst på {join(google)}")
    return {"title": title, "text": f"Siste {days} dager: " + ", og ".join(parts) + ". Resten er uavgjort."}


def observations_by_hour(rows: list[dict[str, Any]]) -> dict[datetime, dict[str, float]]:
    """Frost-rader -> {timens start (UTC): {temp, wind, rain, gust}}.

    Samme konvensjon som scoreboardet: temperatur og vind er øyeblikksverdier
    ved referansetiden og hører til timen som starter da. Nedbør og vindkast
    gjelder timen som slutter ved referansetiden.
    """
    keys = {"air_temperature": ("temp", 0), "wind_speed": ("wind", 0),
            "sum(precipitation_amount PT1H)": ("rain", 1), "max(wind_speed_of_gust PT1H)": ("gust", 1)}
    result: dict[datetime, dict[str, float]] = {}
    for row in rows:
        spec = keys.get(row.get("element"))
        ref = _parse_time(row.get("reference_time"))
        value = _num(row.get("value"))
        if spec is None or ref is None or value is None:
            continue
        name, shift = spec
        result.setdefault(ref - timedelta(hours=shift), {})[name] = value
    return result


def rain_preview_reference(rows: list[dict[str, Any]], day_start: datetime) -> dict[datetime, dict[str, Any]]:
    """A fixed, separately captured reference per provider; never use a rounded
    collection hour as proof that the forecast predated the observed interval.

    Choose the latest actual capture at/before local midnight, or the earliest
    later capture if none exists. The latter is only eligible for later hours.
    Duplicate archives of one capture are accepted only if values agree.
    """
    result: dict[datetime, dict[str, Any]] = {}
    for provider in ("yr", "google"):
        candidates = []
        for row in rows:
            if row.get("provider") != provider:
                continue
            capture = _parse_time(row.get("fetched_at"))
            start = _parse_time(row.get("valid_start"))
            if capture is not None and start is not None:
                candidates.append((capture, start, _num(row.get("rain"))))
        captures = sorted({c for c, start, _ in candidates if start >= day_start})
        if not captures:
            continue
        before = [c for c in captures if c <= day_start]
        chosen = before[-1] if before else captures[0]
        values: dict[datetime, Optional[float]] = {}
        for capture, start, rain in candidates:
            if capture != chosen or start < day_start or capture > start:
                continue
            if start in values and values[start] != rain:
                values[start] = None
            else:
                values[start] = rain
        for start, rain in values.items():
            result.setdefault(start, {})[provider] = {"rain": rain, "captured_at": chosen.isoformat()}
    return result


def reference_forecast(frame_rows: list[dict[str, Any]], place: str,
                       day_start: datetime) -> tuple[Optional[datetime], dict[datetime, dict[str, Any]]]:
    """Varselet slik det så ut ved midnatt: siste lagrede kjøring før døgnet startet.

    Mangler den (cron nede), brukes den tidligste kjøringen i døgnet.
    Returnerer (kjøretime, {valid_start: {"yr": {...}, "google": {...}}}).
    """
    rows = [r for r in frame_rows if r.get("place") == place]
    runs = sorted({t for t in (_parse_time(r.get("run_hour")) for r in rows) if t is not None})
    if not runs:
        return None, {}
    before = [r for r in runs if r <= day_start]
    run = before[-1] if before else runs[0]
    result: dict[datetime, dict[str, Any]] = {}
    for r in rows:
        if _parse_time(r.get("run_hour")) != run:
            continue
        start = _parse_time(r.get("valid_start"))
        if start is None:
            continue
        result.setdefault(start, {})[r.get("provider")] = {"temp": _num(r.get("temp")), "rain": _num(r.get("rain"))}
    for start, data in rain_preview_reference(rows, day_start).items():
        result.setdefault(start, {})["rain_preview"] = data
    return run, result


def build_today(rows: list[dict[str, Any]], google_hours: list[dict[str, Any]],
                observed: dict[datetime, dict[str, float]], reference: dict[datetime, dict[str, Any]],
                now: datetime) -> list[dict[str, Any]]:
    """Inneværende døgn time for time: målt og varslet ved midnatt for timene som
    er gått, og gjeldende varsel for resten. Etter kl. 18 tas natten med til kl. 08."""
    local = _local(now)
    day_start = local.replace(hour=0, minute=0, second=0, microsecond=0)
    end = day_start + timedelta(days=1, hours=8 if local.hour >= 18 else 0)
    yr = {r["time"]: r for r in yr_hours(rows)}
    google = _google_index(google_hours)
    result = []
    t = day_start.astimezone(timezone.utc)
    while t < end.astimezone(timezone.utc):
        lt = _local(t)
        past = t + timedelta(hours=1) <= now
        ref = reference.get(t) or {}
        obs = observed.get(t) or {}
        item: dict[str, Any] = {"time": lt.isoformat(), "hour": lt.hour, "past": past}
        if past:
            item.update({
                "obs_temp": obs.get("temp"), "obs_rain": obs.get("rain"), "obs_wind": obs.get("wind"),
                "obs_gust": obs.get("gust"),
                "ref_temp": (ref.get("yr") or {}).get("temp"), "ref_rain": (ref.get("yr") or {}).get("rain"),
                "g_temp": (ref.get("google") or {}).get("temp"), "g_rain": (ref.get("google") or {}).get("rain"),
                "rain_preview": ref.get("rain_preview") or {},
            })
        else:
            row = yr.get(t)
            g = google.get(t) or {}
            if row is not None:
                n1 = row["n1"]
                item.update({"symbol": n1["symbol"], "temp": row["temp"], "rain": n1["rain"],
                             "rain_min": n1["rain_min"], "rain_max": n1["rain_max"], "pop": n1["pop"], "wind": row["wind"],
                             "gust": row["gust"], "wind_dir": row["wind_dir"]})
            item.update({"g_temp": _num(g.get("temp")), "g_rain": _num(g.get("rain"))})
            if row is not None and item["g_rain"] is not None:
                item["disagree"] = (abs(item["rain"] - item["g_rain"]) >= 1.0 or (
                    item["g_temp"] is not None and item["temp"] is not None and abs(item["temp"] - item["g_temp"]) >= 2.5))
        result.append(item)
        t += timedelta(hours=1)
    return result


def today_score(today: list[dict[str, Any]], run: Optional[datetime]) -> Optional[dict[str, str]]:
    """Kort fasit for timene som er gått: målt mot varslet ved midnatt."""
    past = [h for h in today if h["past"]]
    rain_hours = [h for h in past if h.get("obs_rain") is not None]
    if not rain_hours and not any(h.get("obs_temp") is not None for h in past):
        return None
    when = "ved midnatt"
    if run is not None:
        run_local = _local(run)
        day = datetime.fromisoformat(today[0]["time"]).date()
        if run_local.hour != 0 or run_local.date() != day:
            when = ("i går " if run_local.date() < day else "") + f"kl. {run_local.hour:02d}"
    parts = []
    if rain_hours:
        measured = sum(h["obs_rain"] for h in rain_hours)
        yr = [h["ref_rain"] for h in rain_hours if h.get("ref_rain") is not None]
        g = [h["g_rain"] for h in rain_hours if h.get("g_rain") is not None]
        text = f"Målt hittil i dag: {mm_text(measured)} mm."
        if len(yr) == len(rain_hours):
            text += f" Varslet {when}: Yr {mm_text(sum(yr))} mm"
            text += f", Google {mm_text(sum(g))} mm." if len(g) == len(rain_hours) else "."
        parts.append(text)

    def mae(key: str) -> Optional[float]:
        pairs = [(h["obs_temp"], h[key]) for h in past if h.get("obs_temp") is not None and h.get(key) is not None]
        return sum(abs(a - b) for a, b in pairs) / len(pairs) if len(pairs) >= 3 else None

    yr_t, g_t = mae("ref_temp"), mae("g_temp")
    if yr_t is not None:
        def deg(v: float) -> str:
            return f"{v:.1f}".replace(".", ",")
        text = f"Temperaturen bommet i snitt med {deg(yr_t)}° hos Yr"
        text += f" og {deg(g_t)}° hos Google." if g_t is not None else "."
        parts.append(text)
    return {"text": " ".join(parts)} if parts else None


# ---------------------------------------------------------------------------
# Samlet timeserie (Yr + Google) for værsøket og timesvarsel langt frem
# ---------------------------------------------------------------------------

def sun_elevation(lat: float, lon: float, when: datetime) -> float:
    """Solhøyde i grader (NOAA sin forenklede formel, nøyaktig til ca. en kvart grad)."""
    import math

    t = when.astimezone(timezone.utc)
    doy = t.timetuple().tm_yday
    hour = t.hour + t.minute / 60 + t.second / 3600
    g = 2 * math.pi / 365 * (doy - 1 + (hour - 12) / 24)
    eqtime = 229.18 * (0.000075 + 0.001868 * math.cos(g) - 0.032077 * math.sin(g)
                       - 0.014615 * math.cos(2 * g) - 0.040849 * math.sin(2 * g))
    decl = (0.006918 - 0.399912 * math.cos(g) + 0.070257 * math.sin(g) - 0.006758 * math.cos(2 * g)
            + 0.000907 * math.sin(2 * g) - 0.002697 * math.cos(3 * g) + 0.00148 * math.sin(3 * g))
    tst = hour * 60 + eqtime + 4 * lon
    ha = math.radians(tst / 4 - 180)
    phi = math.radians(lat)
    cos_zen = math.sin(phi) * math.sin(decl) + math.cos(phi) * math.cos(decl) * math.cos(ha)
    return 90 - math.degrees(math.acos(max(-1.0, min(1.0, cos_zen))))


#: Borgerlig tussmørke: sola 6 grader under horisonten. Etter dette trengs lykt.
TUSSMORKE_GRADER = -6.0
#: Solopp/-ned slik almanakken regner dem (sentrum av sola, med lysbrytning).
SOL_GRADER = -0.833


def _krysninger(lat: float, lon: float, dag_start: datetime, grense: float) -> tuple[Optional[datetime], Optional[datetime]]:
    """Første gang sola går over og siste gang den går under `grense` i døgnet."""
    steg = timedelta(minutes=4)
    t, opp, ned = dag_start, None, None
    forrige = sun_elevation(lat, lon, t) > grense
    slutt = dag_start + timedelta(days=1)
    while t < slutt:
        neste = t + steg
        over = sun_elevation(lat, lon, neste) > grense
        if over != forrige:
            lo, hi = t, neste  # halvering ned til under et halvt minutt
            while hi - lo > timedelta(seconds=30):
                mid = lo + (hi - lo) / 2
                if (sun_elevation(lat, lon, mid) > grense) == over:
                    hi = mid
                else:
                    lo = mid
            if over and opp is None:
                opp = hi
            elif not over:
                ned = hi
        forrige, t = over, neste
    return opp, ned


_TZ_FINNER: list[Any] = []


def tidssone(lat: float, lon: float) -> str:
    """IANA-tidssonen for et punkt (f.eks. "Europe/London"). Norsk tid hvis ukjent."""
    from scripts.open_meteo_varsel import i_norge

    if i_norge(lat, lon):
        return "Europe/Oslo"
    try:
        if not _TZ_FINNER:
            from timezonefinder import TimezoneFinder

            _TZ_FINNER.append(TimezoneFinder())
        return _TZ_FINNER[0].timezone_at(lat=lat, lng=lon) or "Europe/Oslo"
    except Exception:  # noqa: BLE001 - mangler pakken, faller vi tilbake på norsk tid
        return "Europe/Oslo"


def dagslys(lat: float, lon: float, dato, tz: str = "Europe/Oslo") -> dict[str, Any]:
    """Når det er lyst nok til å klare seg uten lykt, og sol opp/ned, for en dato.

    Dato og klokkeslett er i stedets egen tid (`tz`), så London viser London-tid.
    `unntak` er satt når grensen ikke krysses i det hele tatt (midnattssol/mørketid).
    """
    sone = ZoneInfo(tz)
    start = datetime(dato.year, dato.month, dato.day, tzinfo=sone).astimezone(timezone.utc)
    lyst_fra, lyst_til = _krysninger(lat, lon, start, TUSSMORKE_GRADER)
    sol_opp, sol_ned = _krysninger(lat, lon, start, SOL_GRADER)
    lys = None
    if lyst_fra is None and lyst_til is None:
        midt = start + timedelta(hours=12)
        lys = "lyst hele døgnet" if sun_elevation(lat, lon, midt) > TUSSMORKE_GRADER else "mørkt hele døgnet"
    iso = lambda t: t.astimezone(sone).replace(microsecond=0).isoformat(timespec="minutes") if t else None
    return {"dato": dato.isoformat(), "lyst_fra": iso(lyst_fra), "lyst_til": iso(lyst_til),
            "sol_opp": iso(sol_opp), "sol_ned": iso(sol_ned), "unntak": lys, "tz": tz}


#: Sola må stå så høyt før den regnes som solskinn (lav sol gir lite direkte lys).
SOLSKINN_GRADER = 2.0


def soltimer(samples: list[tuple[datetime, Optional[float]]], lat: float, lon: float,
             tz: str = "Europe/Oslo") -> dict[str, float]:
    """Anslåtte soltimer per lokal dato ut fra skydekke (%) i tiden sola er oppe.

    Verken Yr eller WeatherNext varsler solskinn, så dette er et anslag: hvert
    kvarter med sol over `SOLSKINN_GRADER` teller (1 − skydekke). Skydekket tas
    fra siste varseltidspunkt før kvarteret, høyst seks timer gammelt (dekker Yr
    sine seks-timersblokker). Dager der ikke hele soltiden er dekket av varselet
    (som i dag når varselet starter etter soloppgang), utelates.
    """
    pts = sorted((t, c) for t, c in samples if t is not None and c is not None)
    if not pts:
        return {}
    times = [t for t, _ in pts]
    maks_alder = timedelta(hours=6)

    def sky(t: datetime) -> Optional[float]:
        j = bisect.bisect_right(times, t) - 1
        return pts[j][1] if j >= 0 and t - times[j] <= maks_alder else None

    sone = ZoneInfo(tz)
    ut: dict[str, float] = {}
    dato = times[0].astimezone(sone).date()
    while True:
        start = datetime(dato.year, dato.month, dato.day, tzinfo=sone).astimezone(timezone.utc)
        if start > times[-1]:
            break
        neste = dato + timedelta(days=1)
        slutt = datetime(neste.year, neste.month, neste.day, tzinfo=sone).astimezone(timezone.utc)
        sum_sol, komplett = 0.0, True
        t = start + timedelta(minutes=7.5)
        while t < slutt:
            if sun_elevation(lat, lon, t) > SOLSKINN_GRADER:
                c = sky(t)
                if c is None:
                    komplett = False
                    break
                sum_sol += 0.25 * max(0.0, 1 - c / 100)
            t += timedelta(minutes=15)
        if komplett:
            ut[dato.isoformat()] = round(sum_sol, 1)
        dato = neste
    return ut


def _legg_til_soltimer(days: list[dict[str, Any]], rows: list[dict[str, Any]],
                       wn_varsel: Optional[dict[str, Any]], info: Optional[dict[str, Any]]) -> None:
    """Setter `sol_timer` på hver dag: fra Yr sitt skydekke, eller WeatherNext for dagene der."""
    if not info:
        return
    lat, lon, tz = info["lat"], info["lon"], info.get("tz") or "Europe/Oslo"
    try:
        yr = soltimer([(r["time"], r.get("cloud")) for r in rows], lat, lon, tz)
        wn = soltimer([(_parse_time(h.get("t", "")), _num((h.get("sky") or {}).get("mean")))
                       for h in (wn_varsel or {}).get("timer") or []], lat, lon, tz) \
            if any(d.get("source") == "weathernext" for d in days) else {}
    except Exception:  # noqa: BLE001 - soltimer er pynt; varselet skal vises uansett
        return
    for d in days:
        d["sol_timer"] = (wn if d.get("source") == "weathernext" else yr).get(d["date"])


def dagslys_neste(lat: float, lon: float, now: datetime, tz: str = "Europe/Oslo") -> list[dict[str, Any]]:
    """I dag og i morgen på stedet, cachet per sted og dato."""
    idag = now.astimezone(ZoneInfo(tz)).date()
    key = ("dagslys", round(lat, 2), round(lon, 2), idag, tz)
    return _CACHE.get(key, 6 * 3600, lambda: [dagslys(lat, lon, idag, tz), dagslys(lat, lon, idag + timedelta(days=1), tz)])


def _hour_symbol(rain: Optional[float], cloud: Optional[float], day: bool) -> str:
    """Yr-symbolkode for én time ut fra nedbør (mm) og skydekke (%)."""
    rain = rain or 0.0
    if rain >= 4:
        return "heavyrain"
    if rain >= 1:
        return "rain"
    if rain >= WET_MM:
        return "lightrain"
    cloud = 70.0 if cloud is None else cloud
    suffix = "_day" if day else "_night"
    if cloud < 20:
        return "clearsky" + suffix
    if cloud < 45:
        return "fair" + suffix
    if cloud < 75:
        return "partlycloudy" + suffix
    return "cloudy"


def _interpolate(points: list[tuple[datetime, Optional[float]]], t: datetime) -> Optional[float]:
    """Lineær interpolasjon mellom Yr sine øyeblikksverdier (hver sjette time langt frem)."""
    known = [(pt, v) for pt, v in points if v is not None]
    before = [(pt, v) for pt, v in known if pt <= t]
    after = [(pt, v) for pt, v in known if pt >= t]
    if not before or not after:
        # Siste blokk har ingen verdi etter seg: hold nærmeste kjente verdi.
        edge = before[-1:] or after[:1]
        return edge[0][1] if edge else None
    (t0, v0), (t1, v1) = before[-1], after[0]
    if t1 == t0:
        return v0
    return v0 + (v1 - v0) * (t - t0).total_seconds() / (t1 - t0).total_seconds()


def _previous(points: list[tuple[datetime, Optional[float]]], t: datetime) -> Optional[float]:
    """Siste kjente verdi før eller ved t (vindretning kan ikke interpoleres lineært over nord)."""
    known = [v for pt, v in points if v is not None and pt <= t]
    return known[-1] if known else None


def _r(value: Optional[float], digits: int = 2) -> Optional[float]:
    return None if value is None else round(value, digits)


def build_series(rows: list[dict[str, Any]], google_hours: list[dict[str, Any]], now: datetime,
                 lat: float, lon: float, max_hours: int = 240) -> list[dict[str, Any]]:
    """Én rad per time fra inneværende time og så langt Yr eller Google rekker.

    Kilden står i `src`:
    * "yr": Yr har eget timesvarsel (de første ~60 timene).
    * "yr6": Yr har bare seks-timersblokker. Blokkens nedbør fordeles på timene
      etter Googles timeprofil, så totalen er Yr sin. Mangler Google, eller
      venter Google tørt, fordeles den jevnt. Temperatur, vind og skydekke er
      Googles timeverdier, eller interpolert fra Yr når Google mangler.
    * "google": etter at Yr slutter, bare Google.

    Feltnavnene er de samme som i `build_hours`, så siden kan tegne radene med
    samme timesgraf.
    """
    hour_now = now.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    yr = {r["time"]: r for r in yr_hours(rows)}
    google = _google_index(google_hours)
    instants = {k: [(r["time"], r.get(k)) for r in rows] for k in ("temp", "wind", "gust", "cloud", "wind_dir")}

    # Seks-timersblokker: fordel nedbøren time for time.
    six: dict[datetime, tuple[dict[str, Any], float]] = {}
    for part in slices(rows):
        length = int((part["end"] - part["start"]).total_seconds() // 3600)
        if length <= 1:
            continue
        hours = [part["start"] + timedelta(hours=i) for i in range(length)]
        weights = [max(0.0, _num((google.get(h) or {}).get("rain")) or 0.0) for h in hours]
        total = sum(weights)
        for h, w in zip(hours, weights):
            share = w / total if total > 0 else 1 / length
            six[h] = (part, part["rain"] * share)

    last = max([max(yr, default=hour_now)] + [h for h in six] + [h for h in google], default=hour_now)
    result = []
    t = hour_now
    while t <= last and len(result) < max_hours:
        g = google.get(t) or {}
        g_rain, g_temp = _num(g.get("rain")), _num(g.get("temp"))
        g_wind, g_gust, g_cloud = _num(g.get("wind")), _num(g.get("gust")), _num(g.get("cloud"))
        day = sun_elevation(lat, lon, t + timedelta(minutes=30)) > 0
        local = _local(t)
        item: dict[str, Any] = {"time": local.isoformat(), "hour": local.hour, "day": day,
                                "g_rain": _r(g_rain), "g_temp": _r(g_temp, 1), "g_wind": _r(g_wind, 1),
                                "g_cloud": _r(g_cloud, 0), "rain_max": None, "pop": None, "disagree": False}
        row = yr.get(t)
        if row is not None:
            n1 = row["n1"]
            item.update(src="yr", symbol=n1["symbol"], rain=n1["rain"], rain_max=n1["rain_max"], pop=n1["pop"],
                        temp=_r(row["temp"], 1), wind=row["wind"], gust=row["gust"], wind_dir=row["wind_dir"],
                        cloud=row.get("cloud") if row.get("cloud") is not None else g_cloud)
            if g_rain is not None:
                item["disagree"] = abs(n1["rain"] - g_rain) >= 1.0 or (
                    g_temp is not None and row["temp"] is not None and abs(row["temp"] - g_temp) >= 2.5)
        elif t in six or g:
            src = "yr6" if t in six else "google"
            rain = six[t][1] if t in six else g_rain
            pick = {k: (gv if gv is not None else _interpolate(instants[k], t))
                    for k, gv in (("temp", g_temp), ("wind", g_wind), ("gust", g_gust), ("cloud", g_cloud))}
            item.update(src=src, rain=_r(rain), temp=_r(pick["temp"], 1), wind=_r(pick["wind"], 1),
                        gust=_r(pick["gust"], 1), cloud=_r(pick["cloud"], 0),
                        wind_dir=_previous(instants["wind_dir"], t) if src == "yr6" else None)
            item["symbol"] = _hour_symbol(item["rain"], item["cloud"], day)
        else:
            t += timedelta(hours=1)
            continue
        result.append(item)
        t += timedelta(hours=1)
    return result


def parse_google_days(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Google days:lookup -> dag (07-19) og natt (19-07) per dato."""
    def qpf(part: dict[str, Any]) -> Optional[float]:
        q = ((part or {}).get("precipitation") or {}).get("qpf") or {}
        value = _num(q.get("quantity"))
        if value is None:
            return None
        return value * 25.4 if q.get("unit") == "INCHES" else value

    result = []
    for day in payload.get("forecastDays") or []:
        d = day.get("displayDate") or {}
        try:
            date = datetime(int(d["year"]), int(d["month"]), int(d["day"])).date().isoformat()
        except (KeyError, TypeError, ValueError):
            continue
        dt, nt = day.get("daytimeForecast") or {}, day.get("nighttimeForecast") or {}
        result.append({
            "date": date,
            "day_rain": qpf(dt), "night_rain": qpf(nt),
            "day_pop": _num(((dt.get("precipitation") or {}).get("probability") or {}).get("percent")),
            "tmax": _num((day.get("maxTemperature") or {}).get("degrees")),
            "tmin": _num((day.get("minTemperature") or {}).get("degrees")),
            "day_text": ((dt.get("weatherCondition") or {}).get("description") or {}).get("text"),
        })
    return result


# ---------------------------------------------------------------------------
# Henting med cache
# ---------------------------------------------------------------------------

class _Cache:
    """Minnecache med "stale-while-revalidate" og felles henting per nøkkel.

    * Fersk verdi (yngre enn `ttl`): returneres med en gang.
    * Utløpt, men innenfor `stale` sekunder etter: returneres også med en gang,
      og en ny henting startes i bakgrunnen. Brukeren venter aldri på kilden.
    * Ingen brukbar verdi: hentes nå. Samtidige forespørsler venter på den samme
      hentingen og får samme svar eller feil, i stedet for å prøve på nytt etter tur.
    * Feil: forrige verdi beholdes, og kilden prøves tidligst igjen etter
      `FEIL_PAUSE` sekunder. Finnes ingen verdi, får alle feilen med en gang i
      pausen i stedet for å vente på et nytt tidsavbrudd.
    """

    #: Standard for hvor lenge en utløpt verdi kan vises mens ny hentes.
    STALE = 3600.0
    FEIL_PAUSE = 30.0
    MAKS_NOEKLER = 3000

    def __init__(self) -> None:
        self._data: dict[Any, tuple[float, float, Any]] = {}  # nøkkel -> (utløper, stale_til, verdi)
        self._lock = threading.Lock()
        self._inflight: dict[Any, Future] = {}
        self._feil: dict[Any, tuple[float, BaseException]] = {}  # nøkkel -> (prøv_igjen, feil)
        self._gen = 0  # økes av clear(); hentinger fra før det skrives ikke inn

    def _start(self, key: Any, ttl: float, stale: float, fn: Callable[[], Any]) -> Future:
        """Registrerer en henting. Må kalles med låsen holdt."""
        fut: Future = Future()
        self._inflight[key] = fut
        fut._vv_args = (key, ttl, stale, fn, self._gen)  # type: ignore[attr-defined]
        return fut

    def _run(self, fut: Future) -> None:
        key, ttl, stale, fn, gen = fut._vv_args  # type: ignore[attr-defined]
        try:
            value = fn()
        except BaseException as exc:  # noqa: BLE001 - videreformidles til alle som venter
            with self._lock:
                if gen == self._gen:
                    self._feil[key] = (time.monotonic() + self.FEIL_PAUSE, exc)
                    self._inflight.pop(key, None)
            fut.set_exception(exc)
            return
        now = time.monotonic()
        with self._lock:
            if gen != self._gen:  # cachen ble tømt mens vi hentet
                fut.set_result(value)
                return
            self._data[key] = (now + ttl, now + ttl + stale, value)
            self._feil.pop(key, None)
            self._inflight.pop(key, None)
            if len(self._data) > self.MAKS_NOEKLER:
                for k in [k for k, v in self._data.items() if v[1] < now]:
                    self._data.pop(k, None)
        fut.set_result(value)

    def _bakgrunn(self, fut: Future) -> None:
        threading.Thread(target=self._run, args=(fut,), daemon=True).start()

    def get(self, key: Any, ttl: float, fn: Callable[[], Any], stale: Optional[float] = None) -> Any:
        stale = self.STALE if stale is None else stale
        now = time.monotonic()
        eier: Optional[Future] = None
        with self._lock:
            hit = self._data.get(key)
            if hit and hit[0] > now:
                return hit[2]
            fut = self._inflight.get(key)
            feil = self._feil.get(key)
            pause = feil is not None and feil[0] > now
            if hit and hit[1] > now:
                if fut is None and not pause:
                    self._bakgrunn(self._start(key, ttl, stale, fn))
                return hit[2]
            if fut is None:
                if pause:
                    raise feil[1]
                fut = eier = self._start(key, ttl, stale, fn)
        if eier is not None:
            self._run(eier)
        return fut.result()

    def prefetch(self, key: Any, ttl: float, fn: Callable[[], Any], stale: Optional[float] = None) -> None:
        """Starter en henting i bakgrunnen hvis verdien ikke er fersk. Venter ikke."""
        stale = self.STALE if stale is None else stale
        now = time.monotonic()
        with self._lock:
            hit = self._data.get(key)
            feil = self._feil.get(key)
            if (hit and hit[0] > now) or key in self._inflight or (feil and feil[0] > now):
                return
            self._bakgrunn(self._start(key, ttl, stale, fn))

    def peek(self, key: Any) -> Any:
        """Verdien hvis den er fersk eller fortsatt kan vises, ellers None. Henter aldri."""
        with self._lock:
            hit = self._data.get(key)
            return hit[2] if hit and hit[1] > time.monotonic() else None

    def clear(self) -> None:
        """Glemmer alt, også hentinger som pågår (de fullføres, men skrives ikke inn)."""
        with self._lock:
            self._gen += 1
            self._data.clear()
            self._feil.clear()
            self._inflight.clear()


_CACHE = _Cache()
#: Et Yr-varsel som er noen timer gammelt er langt bedre enn en side som henger.
VARSEL_STALE = 6 * 3600.0
#: Googles vilkår krever at data slettes innen en time: ingen ekstra levetid.
GOOGLE_STALE = 0.0


def _get(url: str, **params: Any) -> requests.Response:
    response = requests.get(url, params=params, headers=HEADERS, timeout=(4, 12))
    response.raise_for_status()
    return response


def _fetch_yr(place: str) -> dict[str, Any]:
    """Locationforecast fra MET i Norge, Open-Meteo (i samme format) utenfor."""
    p = sted_info(place)
    if not p["norge"]:
        from scripts.open_meteo_varsel import hent_timeserie

        return _CACHE.get(("om", place), 900, lambda: {
            "properties": {"meta": {}, "timeseries": hent_timeserie(p["lat"], p["lon"])}}, stale=VARSEL_STALE)
    return _CACHE.get(("yr", place), 600, lambda: _get(
        f"{MET}/locationforecast/2.0/complete", lat=f"{p['lat']:.4f}", lon=f"{p['lon']:.4f}").json(),
        stale=VARSEL_STALE)


def _fetch_nowcast(place: str) -> dict[str, Any]:
    p = sted_info(place)
    if not p["norge"]:
        raise RuntimeError("Nowcast finnes bare i Norden.")
    return _CACHE.get(("nowcast", place), 240, lambda: _get(
        f"{MET}/nowcast/2.0/complete", lat=f"{p['lat']:.4f}", lon=f"{p['lon']:.4f}").json(),
        stale=900)


def _fetch_radar(area: str) -> bytes:
    return _CACHE.get(("radar", area), 300, lambda: _get(
        f"{MET}/radar/2.0/", type="5level_reflectivity", area=area, content="animation").content, stale=900)


def _fetch_google_days(place: str) -> list[dict[str, Any]]:
    """Googles dagsvarsel (10 dager). Samme cachetid som timesvarselet, som
    Googles vilkår krever at slettes innen en time."""
    if place not in GOOGLE_DAYS_PLACES:
        return []
    p = PLACES[place]
    return _google_days_at(p["lat"], p["lon"], ("google_days", place))


def _google_days_at(lat: float, lon: float, cache_key: Any,
                    on_call: Optional[Callable[[], None]] = None) -> list[dict[str, Any]]:
    import os

    key = os.environ.get("GOOGLE_WEATHER_API_KEY", "").strip()
    if not key:
        return []

    def load():
        if on_call is not None:
            on_call()
        return parse_google_days(_get(
            "https://weather.googleapis.com/v1/forecast/days:lookup",
            **{"location.latitude": lat, "location.longitude": lon, "days": 10, "pageSize": 10,
               "unitsSystem": "METRIC", "languageCode": "no", "key": key}).json())

    return _CACHE.get(cache_key, 3300, load, stale=GOOGLE_STALE)


def _fetch_weathernext(place: str, now: datetime) -> Optional[dict[str, Any]]:
    if place not in WEATHERNEXT_PLACES:
        return _weathernext_punkt(place)
    from scripts import weathernext

    varsel = _CACHE.get(("weathernext", place), 300, lambda: weathernext.les_siste(place))
    if not varsel:
        return None
    hentet = _parse_time(varsel.get("hentet", ""))
    if hentet is None or now - hentet > WEATHERNEXT_MAX_AGE:
        return None
    return varsel


def _weathernext_punkt(place: str) -> Optional[dict[str, Any]]:
    """WeatherNext for et vilkårlig punkt, men bare fra cachen.

    Et Earth Engine-oppslag tar 45 s eller mer og er av som standard
    (WEATHERNEXT_LIVE). Er det på, startes hentingen i bakgrunnen, og siden får
    de lange dagene ved neste lasting.
    """
    import os

    if os.environ.get("WEATHERNEXT_LIVE", "").strip().lower() not in {"1", "true", "ja"}:
        return None
    from scripts import weathernext

    p = sted_info(place)
    celle = (round(p["lat"], 1), round(p["lon"], 1))
    treff = weathernext._CACHE.get(celle)
    if treff and time.time() - treff[0] < weathernext._CACHE_TTL:
        return treff[1]
    threading.Thread(target=_safe, args=(lambda: weathernext.for_punkt(p["lat"], p["lon"]),), daemon=True).start()
    return None


def _fetch_reference(place: str, now: datetime) -> tuple[Optional[datetime], dict[datetime, dict[str, Any]]]:
    """Lagret varsel fra scoreboardet (S3) for inneværende døgn."""
    from scripts.weather_scoreboard import FORECAST_COLUMNS, _FORECASTS, _load

    if place not in PLACES:
        return None, {}
    day_start = _local(now).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)

    def load():
        frame = _load(_FORECASTS, day_start - timedelta(hours=2), now, FORECAST_COLUMNS)
        return reference_forecast(frame.to_dict("records"), place, day_start)

    return _CACHE.get(("reference", place, day_start), 1800, load)


def _fetch_google(place: str) -> list[dict[str, Any]]:
    if place not in PLACES:
        return []  # Google koster per kall; bare de faste stedene sammenlignes.
    payload = _comparison_provider(place, "google")
    return payload.get("hours") or []


def _google_long_hours() -> int:
    import os

    try:
        return max(48, min(240, int(os.environ.get("GOOGLE_LANG_TIMER", "240"))))
    except ValueError:
        return 240


def _fetch_google_long(place: str) -> list[dict[str, Any]]:
    """Googles timesvarsel så langt det rekker (240 timer = ti kall).

    Hentes bare når noen åpner værsøket eller en dag uten fullt timesvarsel
    fra Yr, og holdes under en time som Googles vilkår krever.
    """
    from scripts.weather_comparison import fetch_google_hours

    if place not in PLACES:
        return []
    p = PLACES[place]
    return _CACHE.get(("google_long", place), 3300,
                      lambda: fetch_google_hours(p["lat"], p["lon"], hours=_google_long_hours()),
                      stale=GOOGLE_STALE)


def _fetch_observations(place: str, now: datetime) -> tuple[list[dict[str, Any]], Optional[str]]:
    from scripts.weather_scoreboard import STATIONS, fetch_observations

    if place not in PLACES:
        return [], None

    def load():
        midnight = _local(now).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
        return fetch_observations(place, midnight, now)

    key = ("frost", place, now.replace(minute=0, second=0, microsecond=0))
    return _CACHE.get(key, 600, load), STATIONS.get(place, {}).get("name")


_TRUST: dict[str, Any] = {"rows": None, "days": 30, "loading": False, "at": 0.0}
_TRUST_LOCK = threading.Lock()


def _trust_rows() -> Optional[list[dict[str, Any]]]:
    """Treffsikkerhet fra scoreboardet. Tungt (leser 30 dager fra S3), så det
    regnes ut i bakgrunnen og holdes i 12 timer. Siden viser ingenting til da."""
    with _TRUST_LOCK:
        fresh = _TRUST["rows"] is not None and time.time() - _TRUST["at"] < 12 * 3600
        if fresh or _TRUST["loading"]:
            return _TRUST["rows"]
        _TRUST["loading"] = True

    def work():
        rows = _TRUST["rows"]
        try:
            from scripts.weather_scoreboard import report
            rows = report(days=_TRUST["days"])["score"].to_dict("records")
        except Exception:  # noqa: BLE001 - tillitskortet er pynt, ikke kritisk
            pass
        with _TRUST_LOCK:
            _TRUST.update(rows=rows, loading=False, at=time.time())

    threading.Thread(target=work, daemon=True).start()
    return _TRUST["rows"]


def _safe(fn: Callable[[], Any]) -> Any:
    try:
        return fn()
    except Exception:  # noqa: BLE001 - én kilde som feiler skal ikke velte siden
        return None


#: Yr er påkrevd. requests-timeouten (4 + 12 s) avgjør i praksis, dette er et tak.
YR_FRIST = 20.0
#: Felles frist for de valgfrie kildene, regnet fra Yr er klar. Det som ikke er
#: ferdig da, utelates fra svaret i stedet for å holde det.
EKSTRA_FRIST = 6.0


def _innen(future: Future, sekunder: Optional[float] = None, frist: Optional[float] = None) -> Any:
    if frist is not None:
        sekunder = max(0.0, frist - time.monotonic())
    try:
        return future.result(timeout=sekunder)
    except FutureTimeout:
        return None


def build_payload(place: str, now: Optional[datetime] = None) -> dict[str, Any]:
    """Som `_build_payload`, men med klokkeslett i stedets egen tid."""
    with _i_stedets_tid((sted_info(place) or {}).get("tz")):
        return _build_payload(place, now)


def _build_payload(place: str, now: Optional[datetime] = None) -> dict[str, Any]:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    # Ingen with-blokk: den venter på alle tråder ved utgang, og da holder én
    # hengende kilde (S3, Frost) hele svaret, mens nettleseren viser tomme kort.
    pool = ThreadPoolExecutor(max_workers=7)
    try:
        f_yr = pool.submit(_safe, lambda: _fetch_yr(place))
        f_nc = pool.submit(_safe, lambda: _fetch_nowcast(place))
        f_g = pool.submit(_safe, lambda: _fetch_google(place))
        f_gd = pool.submit(_safe, lambda: _fetch_google_days(place))
        f_obs = pool.submit(_safe, lambda: _fetch_observations(place, now))
        f_ref = pool.submit(_safe, lambda: _fetch_reference(place, now))
        f_wn = pool.submit(_safe, lambda: _fetch_weathernext(place, now))
        yr_payload = _innen(f_yr, YR_FRIST)
        frist = time.monotonic() + EKSTRA_FRIST
        nc_payload, google, obs = _innen(f_nc, frist=frist), _innen(f_g, frist=frist), _innen(f_obs, frist=frist)
        google_days = _innen(f_gd, frist=frist) or []
        ref_run, reference = _innen(f_ref, frist=frist) or (None, {})
        wn_varsel = _innen(f_wn, frist=frist)
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
    if not yr_payload:
        raise RuntimeError("Fikk ikke hentet varselet fra Yr.")
    rows = parse_yr(yr_payload)
    google = google or []
    obs_rows, station = obs if obs else ([], None)
    observed = observed_rain(obs_rows, now)
    today = build_today(rows, google, observations_by_hour(obs_rows), reference, now)
    hour_now = now.replace(minute=0, second=0, microsecond=0)
    hours = build_hours(rows, google, hour_now)
    nowcast = parse_nowcast(nc_payload, now) if nc_payload else {"available": False, "steps": []}

    current = next((h for h in hours), None) or {}
    now_block = {
        "temp": nowcast.get("temp") if nowcast.get("temp") is not None else current.get("temp"),
        "wind": nowcast.get("wind") if nowcast.get("wind") is not None else current.get("wind"),
        "wind_dir": nowcast.get("wind_dir") if nowcast.get("wind_dir") is not None else current.get("wind_dir"),
        "gust": current.get("gust"),
        "symbol": current.get("symbol"),
        "text": symbol_text(current.get("symbol")),
    }
    now_block["feels_like"] = feels_like(now_block["temp"], now_block["wind"])
    trust_rows = _trust_rows() if place in PLACES else None
    meta = (yr_payload.get("properties") or {}).get("meta") or {}
    days = build_days(rows, google, observed, now)
    wn_days = weathernext_by_day(wn_varsel, now)
    yr_dates = [d["date"] for d in days if d.get("tmin") is not None]
    days += weathernext_extra_days(wn_days, yr_dates[-1] if yr_dates else None)
    info = sted_info(place)
    _legg_til_soltimer(days, rows, wn_varsel, info)
    detail_hours = build_hours(rows, google, hour_now, count=100)
    _merk_fint(info, hours, detail_hours, [h for h in today if not h.get("past")])
    blocks = [{"start": _local(p["start"]).isoformat(), "end": _local(p["end"]).isoformat(),
               "symbol": p["symbol"], "rain": p["rain"], "rain_min": p.get("rain_min"),
               "rain_max": p.get("rain_max"), "pop": p.get("pop"), "tmax": p["tmax"], "tmin": p["tmin"],
               "wind": p.get("wind"), "gust": p.get("gust")}
              for p in slices(rows) if p["end"] - p["start"] > timedelta(hours=1)]
    _merk_blokker(info, blocks)
    return {
        "dagslys": dagslys_neste(info["lat"], info["lon"], now, info["tz"]),
        "place": info,
        "generated_at": _local(now).isoformat(),
        "yr_updated_at": meta.get("updated_at"),
        "now": now_block,
        "observed": {"station": station, "today": round(sum(observed.values()), 1) if observed else None,
                     "available": bool(obs_rows)},
        "nowcast": nowcast,
        "rest_of_day": rest_of_day(rows, google, now),
        "later": night_or_tomorrow(rows, google, now),
        "best": best_window(rows, now),
        "hours": hours,
        "days": days,
        "wn_days": {k: {kk: v[kk] for kk in ("tmin", "tmax", "lo", "hi", "rain", "rain_hi")}
                    for k, v in wn_days.items()},
        "weathernext": ({"init": wn_varsel.get("init_lang"), "kilde": wn_varsel.get("kilde"),
                         "attribusjon": wn_varsel.get("attribusjon")} if wn_varsel else None),
        "today": today,
        "reference_run": ref_run.isoformat() if ref_run is not None else None,
        "today_score": today_score(today, ref_run),
        "detail_hours": detail_hours,
        "blocks": blocks,
        "google_days": google_days,
        "agreement": agreement(hours),
        "trust": trust_text(trust_rows, place, _TRUST["days"]) if trust_rows and place in PLACES else None,
        "google_available": bool(google),
    }


def _merk_fint(info: dict[str, Any], *lister: list[dict[str, Any]]) -> None:
    """Fint-score (scripts/fint_score.py) på timene. Lyst = sola over -6 grader."""
    from scripts.fint_score import merk_timer

    def lyst(h: dict[str, Any]) -> bool:
        return sun_elevation(info["lat"], info["lon"], datetime.fromisoformat(h["time"])) > TUSSMORKE_GRADER

    for rows in lister:
        merk_timer(rows, lyst, lambda h: feels_like(h.get("temp"), h.get("wind")))


def _merk_blokker(info: dict[str, Any], blocks: list[dict[str, Any]]) -> None:
    """Omtrentlig fint-score for seks-timersblokkene etter timesvarselet.

    Regnet som én time midt i blokken: snittet av maks/min-temperaturen,
    nedbøren fordelt jevnt over blokken og vinden ved blokkens start.
    """
    for b in blocks:
        start, end = datetime.fromisoformat(b["start"]), datetime.fromisoformat(b["end"])
        timer = max(1.0, (end - start).total_seconds() / 3600)
        temps = [t for t in (b.get("tmax"), b.get("tmin")) if t is not None]
        midt = {"time": (start + (end - start) / 2).isoformat(),
                "temp": sum(temps) / len(temps) if temps else None,
                "rain": (b.get("rain") or 0.0) / timer, "wind": b.get("wind"), "gust": b.get("gust"),
                "symbol": b.get("symbol")}
        _merk_fint(info, [midt])
        for k in ("fint", "fint_grunn", "lyst"):
            if k in midt:
                b[k] = midt[k]


#: Ferdig varsel per sted. Etter et minutt lages et nytt i bakgrunnen, mens
#: forrige svar leveres med en gang.
PAYLOAD_TTL = 60.0


def _payload_stale(place: str) -> float:
    # Faste steder har Google-data (maks én time) og holdes ferske av forvarmingen.
    return 600.0 if place in PLACES else 3600.0


def varsel_payload(place: str) -> dict[str, Any]:
    """Varselet for stedet fra cachen. Venter bare om det ikke finnes noe ennå."""
    return _CACHE.get(("payload", place), PAYLOAD_TTL, lambda: build_payload(place),
                      stale=_payload_stale(place))


def varsel_payload_forhaand(place: str) -> Optional[dict[str, Any]]:
    """Det som finnes i cachen nå (eller None), og start oppdatering i bakgrunnen."""
    _CACHE.prefetch(("payload", place), PAYLOAD_TTL, lambda: build_payload(place),
                    stale=_payload_stale(place))
    return _CACHE.peek(("payload", place))


#: Hvor ofte forvarmingen lager nytt varsel for de faste stedene (sekunder).
FORVARM_INTERVALL = 240
_FORVARM = {"startet": False}
_FORVARM_LOCK = threading.Lock()


def _forvarm_en_gang() -> None:
    from scripts import ai_varsel

    for place in PLACES:
        # place=place: hentingene kjører senere i egne tråder.
        _safe(lambda place=place: varsel_payload_forhaand(place))
        _safe(lambda place=place: series_payload(place))
        if ai_varsel.aktivert():
            _safe(lambda place=place: ai_varsel.hent(place, lambda: varsel_payload(place), vent=False))


def start_forvarming() -> None:
    """Holder varselet for de faste stedene varmt, så ingen besøkende venter på Yr.

    Startes ved første besøk på værsidene. Skrus av med VAER_FORVARM=0.
    """
    import os

    if os.environ.get("VAER_FORVARM", "1").strip().lower() in {"0", "false", "nei", "av"}:
        return
    with _FORVARM_LOCK:
        if _FORVARM["startet"]:
            return
        _FORVARM["startet"] = True

    def loop():
        while True:
            _safe(_forvarm_en_gang)
            time.sleep(FORVARM_INTERVALL)

    threading.Thread(target=loop, name="vaer-forvarming", daemon=True).start()


# ---------------------------------------------------------------------------
# Ruter
# ---------------------------------------------------------------------------

def _frame_headers(response: Response) -> Response:
    response.headers["Content-Security-Policy"] = (
        "frame-ancestors 'self' https://visitkvamskogen.no https://www.visitkvamskogen.no "
        "https://visitkvamskogen.onrender.com"
    )
    return response


#: visitkvamskogen.no bygger sin egen værside på disse API-ene.
CORS_ORIGINS = {
    "https://visitkvamskogen.no", "https://www.visitkvamskogen.no",
    "https://visitkvamskogen.onrender.com", "http://localhost:5173",
}
CORS_PATHS = ("/ver/api/varsel/", "/ver/api/timeserie/")


@vaer_varsel.after_request
def _cors(response: Response) -> Response:
    from flask import request

    origin = request.headers.get("Origin")
    if origin in CORS_ORIGINS and request.path.startswith(CORS_PATHS):
        response.headers["Access-Control-Allow-Origin"] = origin
        response.headers.add("Vary", "Origin")
    return response


@vaer_varsel.before_request
def _start_forvarming() -> None:
    from flask import current_app

    if not current_app.testing:
        start_forvarming()


@vaer_varsel.get("/ver/varsel")
def varsel_default():
    return redirect("/ver/varsel/bergen")


def _sted_fra_request(sted: str) -> Optional[dict[str, Any]]:
    from flask import request

    registrer_navn(sted, request.args.get("navn"))
    return sted_info(sted)


def radar_omraade(lat: float, lon: float) -> str:
    """MET-radarområdet som dekker punktet (grovt), til forsidens radar."""
    if lat < 59.6:
        return "southwestern_norway" if lon < 7.6 else "southeastern_norway"
    if lat < 62.3:
        return "western_norway" if lon < 8 else "eastern_norway"
    if lat < 64.5:
        return "northwestern_norway" if lon < 9 else "central_norway"
    if lat < 66.8:
        return "southern_nordland"
    if lat < 68.4:
        return "nordland"
    if lat < 69.3 and lon < 18:
        return "northern_nordland"
    return "troms" if lon < 23 else "finnmark"


def _ny_forside() -> bool:
    """Ny forside (blirdetfint-designet) er standard. ?klassisk=1 eller
    VAER_NY_FORSIDE=0 gir den gamle siden."""
    from flask import request

    if request.args.get("klassisk"):
        return False
    return (os.environ.get("VAER_NY_FORSIDE", "1") or "1").strip().lower() not in {"0", "false", "nei", "off"}


@vaer_varsel.get("/ver/varsel/<sted>")
def varsel_page(sted: str):
    info = _sted_fra_request(sted)
    if info is None:
        abort(404)
    places = sorted(({"id": k, "name": v["name"].split()[0], "lat": v["lat"], "lon": v["lon"]} for k, v in PLACES.items()),
                    key=lambda p: p["id"] != "bergen")  # Bergen først
    vis = {**info, "name": info["name"].split()[0] if info["fast"] else info["name"]}
    mal = "ver/varsel_ny.html" if _ny_forside() else "ver/varsel.html"
    omraade = None if sted in RADAR_AREA or not info.get("norge") else radar_omraade(info["lat"], info["lon"])
    return _frame_headers(make_response(render_template(
        mal, sted=sted, info=vis, places=places, vaersider=VAERSIDER,
        har_radar=sted in RADAR_AREA, radar_omraade=omraade, forhaand=varsel_payload_forhaand(sted))))


@vaer_varsel.get("/ver/klima")
def klima_page():
    """Norge i tall. Tallene er forhåndsberegnet (scripts/klima_norge.py), så
    siden svarer uten å vente på Frost eller Yr."""
    from scripts import klima_norge

    return _frame_headers(make_response(render_template("ver/klima_norge.html", data=klima_norge.offentlig())))


def _historikk_args(serie: str) -> dict[str, Any]:
    """Les fra/til/grense fra spørringen. Standard: denne måneden så langt."""
    from scripts import historikk

    if serie not in historikk.SERIER:
        abort(404)

    def md(tekst: Optional[str], standard: tuple[int, int]) -> tuple[int, int]:
        try:
            m, d = (int(x) for x in str(tekst).split("-")[:2])
            if 1 <= m <= 12 and 1 <= d <= 31:
                return m, d
        except (TypeError, ValueError):
            pass
        return standard

    naa = _local(datetime.now(timezone.utc)).date()
    siste = [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][naa.month - 1]
    try:
        grense = min(50.0, max(0.1, float(request.args.get("grense", "0.1"))))
    except ValueError:
        grense = 0.1
    return {"fra": md(request.args.get("fra"), (naa.month, 1)),
            "til": md(request.args.get("til"), (naa.month, siste)), "grense": grense}


def _historikk_resultat(serie: str) -> dict[str, Any]:
    from scripts import historikk

    a = _historikk_args(serie)
    df = historikk.hent(serie)
    key = f"historikk:{serie}:{len(df)}:{df.index.max().date()}:{df['tmid'].count()}:{a['fra']}:{a['til']}:{a['grense']}"
    resultat = _CACHE.get(key, 3600, lambda: historikk.beregn(df, a["fra"], a["til"], grense=a["grense"]))
    if not resultat["periode"]["pagaar"]:
        return resultat
    return {**resultat, "prognose": _historikk_prognose(serie, df, a, key)}


def _historikk_prognose(serie: str, df: Any, a: dict[str, Any], key: str) -> Optional[dict[str, Any]]:
    """Forventet nedbør og temperatur ved periodens slutt, med YR-varselet for stedet.
    Feiler varselet, vises siden som før, uten prognose."""
    from scripts import historikk

    cfg = historikk.SERIER[serie]

    def hent_varsel() -> dict[Any, dict[str, float]]:
        from yr_forecast import _fetch_yr_timeseries

        with requests.Session() as s:
            return historikk.varsel_dager(_fetch_yr_timeseries(cfg["lat"], cfg["lon"], s, timeout=8))

    try:
        varsel = _CACHE.get(f"historikk-varsel:{serie}", 3600, hent_varsel)
        dager = ",".join(f"{d}:{v['tmid']:.1f}:{v['rr']:.1f}" for d, v in sorted(varsel.items()))
        return _CACHE.get(f"{key}:prognose:{hash(dager)}", 3600,
                          lambda: historikk.prognose(df, a["fra"], a["til"], varsel, grense=a["grense"]))
    except Exception:
        return None


@vaer_varsel.get("/ver/historikk")
def historikk_index():
    return redirect("/ver/historikk/bergen", code=302)


@vaer_varsel.get("/ver/historikk/<serie>")
def historikk_page(serie: str):
    from scripts import historikk

    resultat = _historikk_resultat(serie)
    return _frame_headers(make_response(render_template(
        "ver/historikk.html", info=historikk.info(serie), resultat=resultat)))


@vaer_varsel.get("/ver/api/historikk/<serie>/status")
def historikk_status(serie: str):
    from scripts import historikk

    if serie not in historikk.SERIER:
        abort(404)
    response = jsonify(historikk.status(serie))
    response.headers["Cache-Control"] = "no-store"
    return response


@vaer_varsel.get("/ver/api/historikk/<serie>")
def historikk_api(serie: str):
    response = jsonify(_historikk_resultat(serie))
    response.headers["Cache-Control"] = "public, max-age=600"
    return response


@vaer_varsel.get("/ver/api/klima/norge")
def klima_api():
    from scripts import klima_norge

    response = jsonify(klima_norge.offentlig())
    response.headers["Cache-Control"] = "public, max-age=120"
    return response


@vaer_varsel.get("/ver/api/varsel/<sted>")
def varsel_api(sted: str):
    info = _sted_fra_request(sted)
    if info is None:
        return jsonify(error="Ukjent sted."), 404
    if request.args.get("mode") == "sted-statistikk":
        from scripts.sted_statistikk import payload as sted_statistikk_payload
        response = jsonify(sted_statistikk_payload(info))
        response.headers["Cache-Control"] = "no-store"
        return response
    try:
        payload = varsel_payload(sted)
    except RuntimeError as exc:
        return jsonify(error=str(exc)), 503
    response = jsonify(payload)
    response.headers["Cache-Control"] = "no-store"
    return response


# ---------------------------------------------------------------------------
# Mine steder: kompakt dagsvarsel for et vilkårlig punkt
# ---------------------------------------------------------------------------

#: Så mange dager vises per sted i "Mine steder" (i dag + tre), som hos Yr.
DAGSVARSEL_DAGER = 4


def build_dagsvarsel(payload: dict[str, Any], now: datetime, dager: int = DAGSVARSEL_DAGER) -> list[dict[str, Any]]:
    """Ett symbol, maks/min-temperatur og nedbør per dag fra Locationforecast.

    Dagene regnes i norsk tid. Symbolet er perioden som dekker midt på dagen
    (12-18), eller den første perioden som finnes for dagen (i dag på kvelden).
    """
    today = _local(now).date()
    by_day: dict[Any, dict[str, Any]] = {}
    for step in (payload.get("properties") or {}).get("timeseries") or []:
        try:
            t = datetime.fromisoformat(step["time"].replace("Z", "+00:00"))
        except (KeyError, ValueError):
            continue
        if t < now - timedelta(hours=1):
            continue
        lt = _local(t)
        day = lt.date()
        if (day - today).days >= dager or day < today:
            continue
        data = step.get("data") or {}
        temp = ((data.get("instant") or {}).get("details") or {}).get("air_temperature")
        d = by_day.setdefault(day, {"temps": [], "precip": 0.0, "symbol": None, "symbol_hour": None, "covered": 0})
        if temp is not None:
            d["temps"].append(float(temp))
        n1, n6 = data.get("next_1_hours"), data.get("next_6_hours")
        # Nedbør: timesverdier der de finnes, ellers seks timers blokker (uten overlapp).
        if n1:
            d["precip"] += float((n1.get("details") or {}).get("precipitation_amount") or 0)
            d["covered"] = max(d["covered"], lt.hour + 1)
        elif n6 and lt.hour >= d["covered"]:
            d["precip"] += float((n6.get("details") or {}).get("precipitation_amount") or 0)
            d["covered"] = lt.hour + 6
        period = n6 or n1
        code = ((period or {}).get("summary") or {}).get("symbol_code")
        if code:
            score = abs(lt.hour - 12)
            if d["symbol"] is None or score < d["symbol_hour"]:
                d["symbol"], d["symbol_hour"] = code, score
    out = []
    for day in sorted(by_day):
        d = by_day[day]
        if not d["temps"]:
            continue
        out.append({
            "date": day.isoformat(),
            "symbol": d["symbol"],
            "tmax": round(max(d["temps"])),
            "tmin": round(min(d["temps"])),
            "precip": round(d["precip"], 1),
        })
    return out


def _fetch_punkt(lat: float, lon: float) -> dict[str, Any]:
    # To desimaler (~1 km) gir felles cache for nesten like punkt; MET ber om
    # høyst fire og om at vi cacher.
    key = (round(lat, 2), round(lon, 2))
    return _CACHE.get(("punkt", key), 900, lambda: _get(
        f"{MET}/locationforecast/2.0/compact", lat=f"{key[0]:.2f}", lon=f"{key[1]:.2f}").json(),
        stale=VARSEL_STALE)


@vaer_varsel.get("/ver/api/dagsvarsel")
def dagsvarsel_api():
    from flask import request

    try:
        lat = float(request.args.get("lat", ""))
        lon = float(request.args.get("lon", ""))
    except ValueError:
        return jsonify(error="lat og lon må være tall."), 400
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return jsonify(error="Ugyldig koordinat."), 400
    try:
        payload = _fetch_punkt(lat, lon)
    except Exception:
        return jsonify(error="Fikk ikke hentet varselet fra Yr."), 503
    from scripts.open_meteo_varsel import i_norge

    with _i_stedets_tid(tidssone(lat, lon)):  # dagene følger stedets døgn
        days = build_dagsvarsel(payload, datetime.now(timezone.utc))
    response = jsonify(days=days, norge=i_norge(lat, lon))
    response.headers["Cache-Control"] = "public, max-age=600"
    return response


def build_series_payload(place: str, now: Optional[datetime] = None) -> dict[str, Any]:
    """Som `_build_series_payload`, men med klokkeslett i stedets egen tid."""
    with _i_stedets_tid((sted_info(place) or {}).get("tz")):
        return _build_series_payload(place, now)


def _build_series_payload(place: str, now: Optional[datetime] = None) -> dict[str, Any]:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    # Ingen with-blokk (se build_payload): Google (ti kall) skal ikke kunne holde
    # svaret. Det som ikke er ferdig innen fristen, kommer med ved neste oppdatering.
    pool = ThreadPoolExecutor(max_workers=2)
    try:
        f_yr = pool.submit(_safe, lambda: _fetch_yr(place))
        f_g = pool.submit(_safe, lambda: _fetch_google_long(place))
        yr_payload = _innen(f_yr, YR_FRIST)
        google = _innen(f_g, frist=time.monotonic() + SERIE_GOOGLE_FRIST) or []
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
    if not yr_payload:
        raise RuntimeError("Fikk ikke hentet varselet fra Yr.")
    p = sted_info(place)
    hours = build_series(parse_yr(yr_payload), google, now, p["lat"], p["lon"])
    last = {src: next((h["time"] for h in reversed(hours) if h["src"] == src), None)
            for src in ("yr", "yr6", "google")}
    return {
        "place": p,
        "generated_at": _local(now).isoformat(),
        "google_available": bool(google),
        "yr_hourly_until": last["yr"],
        "hours": hours,
    }


#: Så lenge timeserien venter på Google etter at Yr er klar (sekunder).
SERIE_GOOGLE_FRIST = 8.0
SERIE_TTL = 120.0


def series_payload(place: str) -> dict[str, Any]:
    return _CACHE.get(("serie", place), SERIE_TTL, lambda: build_series_payload(place),
                      stale=_payload_stale(place))


@vaer_varsel.get("/ver/api/ai-varsel/<sted>")
def ai_varsel_api(sted: str):
    """AI-oppsummering (kort sikt og overblikk). Lages høyst én gang i timen."""
    from scripts import ai_varsel

    if _sted_fra_request(sted) is None:
        return jsonify(error="Ukjent sted."), 404
    if not ai_varsel.aktivert():
        return jsonify(available=False)
    # vent=False: har stedet en tekst fra før, vises den mens ny lages i bakgrunnen.
    tekster = ai_varsel.hent(sted, lambda: varsel_payload(sted), vent=False)
    if not tekster:
        return jsonify(available=False)
    response = jsonify(available=True, **tekster)
    response.headers["Cache-Control"] = "no-store"
    return response


@vaer_varsel.get("/ver/api/timeserie/<sted>")
def timeserie_api(sted: str):
    """Samlet timeserie for værsøket: Yr der Yr har timer, Google-fordelt ellers."""
    if _sted_fra_request(sted) is None:
        return jsonify(error="Ukjent sted."), 404
    try:
        payload = series_payload(sted)
    except RuntimeError as exc:
        return jsonify(error=str(exc)), 503
    response = jsonify(payload)
    # Kort nettlesercache: Googles timedata skal ikke ligge lenger enn en time.
    response.headers["Cache-Control"] = "private, max-age=600"
    return response


# ---------------------------------------------------------------------------
# Google for vilkårlige punkter (aktivt varsel)
# ---------------------------------------------------------------------------

class GoogleQuotaExceeded(Exception):
    pass


_QUOTA = {"day": None, "calls": 0}
_QUOTA_LOCK = threading.Lock()


def _google_quota() -> int:
    import os

    try:
        return max(0, int(os.environ.get("GOOGLE_PUNKT_MAKS_PER_DOGN", "200")))
    except ValueError:
        return 200


def _count_google_call() -> None:
    """Teller kall mot Google for vilkårlige steder og stopper ved dagens tak."""
    today = datetime.now(timezone.utc).date()
    with _QUOTA_LOCK:
        if _QUOTA["day"] != today:
            _QUOTA.update(day=today, calls=0)
        if _QUOTA["calls"] >= _google_quota():
            raise GoogleQuotaExceeded()
        _QUOTA["calls"] += 1


def _fixed_place(lat: float, lon: float) -> Optional[str]:
    for place, p in PLACES.items():
        if abs(p["lat"] - lat) <= 0.05 and abs(p["lon"] - lon) <= 0.05:
            return place
    return None


def google_point(lat: float, lon: float) -> dict[str, Any]:
    """Googles timesvarsel for et punkt, i samme form som WeatherNext-API-et.

    Faste steder bruker den felles cachen. Andre steder deles i ruter på
    0,02 grad (ca. 2 km) med én time cache per rute, slik at
    flere oppslag i samme område bare koster ett sett kall.
    """
    from scripts.weather_comparison import ForecastError, fetch_google_hours

    place = _fixed_place(lat, lon)
    if place:
        hours = _fetch_google(place)
        cell = (PLACES[place]["lat"], PLACES[place]["lon"])
    else:
        # Ruter på 0,02 grad (ca. 2 km). Med 0,1 grad kunne punktet havne 5-6 km
        # unna, og ved kysten gir det merkbart andre nattetemperaturer.
        cell = (round(round(lat / 0.02) * 0.02, 2), round(round(lon / 0.02) * 0.02, 2))
        try:
            hours = _CACHE.get(("google_point", cell), 3300,
                               lambda: fetch_google_hours(cell[0], cell[1], on_call=_count_google_call),
                               stale=GOOGLE_STALE)
        except ForecastError:
            raise RuntimeError("Google svarte ikke.") from None
    # Dagsvarselet (10 dager, ett kall) er valgfritt: feiler det, vises bare timene.
    try:
        if place:
            dager = _fetch_google_days(place)
        else:
            dager = _google_days_at(cell[0], cell[1], ("google_days_point", cell), on_call=_count_google_call)
    except GoogleQuotaExceeded:
        dager = []
    except Exception:  # noqa: BLE001
        dager = []
    timer = [{"t": h["start"],
              "temp": {"mean": h["temp"]} if h.get("temp") is not None else None,
              "regn": {"mean": h["rain"]} if h.get("rain") is not None else None,
              "vind": {"mean": h["wind"]} if h.get("wind") is not None else None}
             for h in hours]
    return {"kilde": "google-api", "celle": {"lat": cell[0], "lon": cell[1]}, "timer": timer, "dager": dager}


@vaer_varsel.get("/ver/api/google-punkt")
def google_point_api():
    from flask import request

    lat = request.args.get("lat", type=float)
    lon = request.args.get("lon", type=float)
    if lat is None or lon is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return jsonify(error="lat/lon mangler"), 400
    try:
        payload = google_point(lat, lon)
    except GoogleQuotaExceeded:
        return jsonify(error="Dagens kvote for Google-oppslag er brukt opp."), 429
    except RuntimeError as exc:
        return jsonify(error=str(exc)), 503
    if not payload["timer"]:
        return jsonify(error="Google returnerte ingen timer."), 503
    response = jsonify(payload)
    # Nettleseren kan gjenbruke svaret en stund, men ikke lenger enn Googles vilkår tillater.
    response.headers["Cache-Control"] = "private, max-age=900"
    return response


#: MET-radarområder vi videresender (samme navn som i radar/2.0). Brukes av forsiden
#: for steder uten fast radar, slik at nettleseren aldri snakker med api.met.no selv.
RADAR_OMRAADER = {
    "central_norway", "eastern_norway", "finnmark", "nordland", "northern_nordland",
    "northwestern_norway", "norway", "southeastern_norway", "southern_nordland",
    "southern_norway", "southwestern_norway", "troms", "western_norway",
}


@vaer_varsel.get("/ver/api/radar/omraade/<area>.gif")
def radar_omraade_gif(area: str):
    if area not in RADAR_OMRAADER:
        abort(404)
    body = None
    for forsok in dict.fromkeys((area, "norway")):  # hele Norge hvis området mangler hos MET
        try:
            body = _fetch_radar(forsok)
            break
        except requests.RequestException:
            continue
    if body is None:
        return Response("Radaren er ikke tilgjengelig akkurat nå.", status=502, mimetype="text/plain")
    return Response(body, mimetype="image/gif", headers={"Cache-Control": "public, max-age=300"})


# ---------------------------------------------------------------------------
# Farevarsel fra MET (MetAlerts 2.0), bare i Norge
# ---------------------------------------------------------------------------

def _farge(props: dict[str, Any]) -> str:
    tekst = " ".join(str(props.get(k) or "") for k in ("riskMatrixColor", "awareness_level", "severity")).lower()
    if "red" in tekst or "rød" in tekst or "extreme" in tekst:
        return "red"
    if "orange" in tekst or "severe" in tekst:
        return "orange"
    return "yellow"


_ISO_I_TITTEL = re.compile(r",?\s*\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2})?(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?")


def parse_farevarsel(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Aktive farevarsler, alvorligste først. Tåler at felter mangler."""
    rang = {"red": 0, "orange": 1, "yellow": 2}
    ut = []
    for f in (payload or {}).get("features") or []:
        props = f.get("properties") or {}
        if str(props.get("status") or "Actual").lower() not in {"actual", ""}:
            continue
        intervall = ((f.get("when") or {}).get("interval") or [None, None])
        tittel = props.get("title") or " ".join(
            x for x in (props.get("eventAwarenessName"), props.get("area")) if x) or "Farevarsel"
        # MET legger start og slutt som rå ISO-tider bak i tittelen; tidsrommet vises for seg.
        tittel = _ISO_I_TITTEL.sub("", tittel).strip(" ,") or "Farevarsel"
        ut.append({
            "farge": _farge(props),
            "tittel": tittel,
            "beskrivelse": props.get("description") or "",
            "rad": props.get("instruction") or "",
            "start": intervall[0] if intervall else None,
            "slutt": intervall[1] if len(intervall) > 1 else None,
        })
    return sorted(ut, key=lambda v: rang[v["farge"]])


def _fetch_farevarsel(lat: float, lon: float) -> dict[str, Any]:
    key = (round(lat, 2), round(lon, 2))
    return _CACHE.get(("farevarsel", key), 600, lambda: _get(
        f"{MET}/metalerts/2.0/current.json", lat=f"{key[0]:.2f}", lon=f"{key[1]:.2f}", lang="no").json(),
        stale=1800)


@vaer_varsel.get("/ver/api/farevarsel/<sted>")
def farevarsel_api(sted: str):
    info = _sted_fra_request(sted)
    if info is None:
        return jsonify(error="Ukjent sted."), 404
    if not info.get("norge"):
        return jsonify(varsler=[])
    try:
        varsler = parse_farevarsel(_fetch_farevarsel(info["lat"], info["lon"]))
    except Exception:
        varsler = []  # Ingen feilmelding på siden: uten svar vises bare ingen varsler.
    response = jsonify(varsler=varsler)
    response.headers["Cache-Control"] = "public, max-age=300"
    return response


@vaer_varsel.get("/ver/api/rainviewer.json")
def rainviewer_api():
    """RainViewer sin liste over radarbilder, via oss (unngår CORS og blokkering i nettleseren).
    Selve kartflisene hentes rett fra RainViewer."""
    try:
        data = _CACHE.get(("rainviewer",), 300, lambda: requests.get(
            "https://api.rainviewer.com/public/weather-maps.json", headers=HEADERS, timeout=(4, 10)).json(), stale=900)
    except Exception:
        return jsonify(error="Radarlisten er ikke tilgjengelig."), 502
    response = jsonify(data)
    response.headers["Cache-Control"] = "public, max-age=120"
    return response


@vaer_varsel.get("/ver/api/radar/<sted>.gif")
def radar_gif(sted: str):
    area = RADAR_AREA.get(sted)
    if area is None:
        abort(404)
    try:
        body = _fetch_radar(area)
    except requests.RequestException:
        return Response("Radaren er ikke tilgjengelig akkurat nå.", status=502, mimetype="text/plain")
    return Response(body, mimetype="image/gif", headers={"Cache-Control": "public, max-age=300"})


@vaer_varsel.get("/ver/avis")
def vaeravis_side():
    from scripts.vaeravis import vis
    return vis()
