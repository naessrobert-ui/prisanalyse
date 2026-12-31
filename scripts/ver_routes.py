from __future__ import annotations

import math
from functools import lru_cache
from flask import current_app
import os
import json
import time
import traceback
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date as _date
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import pandas as pd
import requests
from flask import Blueprint, request, render_template, Response, jsonify, redirect, url_for, send_from_directory
from mapbox_vector_tile import decode as mvt_decode
from metno_locationforecast import Place

try:
    from zoneinfo import ZoneInfo  # py3.9+
    OSLO = ZoneInfo("Europe/Oslo")
except Exception:
    OSLO = timezone.utc  # fallback

from snow_map import build_snow_map_html
from precip_map import build_precip_county_map_html
from sunshine_map import build_sunshine_map_html
from temp_map import build_min_temp_map_html, build_temp_comparison_map_html, _comparison_initial_map
from wind_map import build_wind_map_html
from ver_station_db import load_station_db
from yr_forecast import fetch_precip_forecast, fetch_temp_forecast

from scripts.ferie_destinasjoner import DESTINASJONER, alle_tags
from scripts.ferieplanlegger import (
    Kriterier,
    LangtidKriterier,
    planlegg_korttid,
    planlegg_langtid,
    resultat_til_dict,
)

# Snøprognose-logikk fra snow_increase.py
from snow_increase import (
    STASJONER,
    _env_auth,
    hent_intervaller,
    hent_snømåling_frost,
    simuler_snøprognose,
    snøandel,
    snødybde_spenn,
)
from scripts import sno_hoyde
from scripts import gull_kurser

# Legg snow_increase.py i scripts/-mappen (eller samme mappe som ver_routes.py)

# ✅ Blueprint heter "ver" og URL-prefix er /ver
ver = Blueprint("ver", __name__, url_prefix="/ver")


# =========================
# SKILØYPER (Kvamskogen)
# =========================
UPSTREAM_SEGMENTS = "https://api.loyper.net/segments/{z}/{x}/{y}"
_loyper_session = requests.Session()

KVAM_LAT = 60.37834747146485
KVAM_LNG = 5.979590206513535
KVAM_LOCATION_ID = "kvamskogen"


def _as_float(value: Any) -> Optional[float]:
    try:
        if value is None:
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def _first_yr_block(data: dict[str, Any], *periods: str) -> dict[str, Any]:
    """Returnerer første tilgjengelige YR-periodeblokk (next_1/6/12_hours)."""
    for period in periods:
        block = data.get(period)
        if block:
            return block
    return {}


def _yr_symbol_with_fallback(data: dict[str, Any]) -> str:
    """
    Henter værsymbol med fallback:
    next_1_hours -> next_6_hours -> next_12_hours.
    """
    for period in ("next_1_hours", "next_6_hours", "next_12_hours"):
        symbol = (((data.get(period) or {}).get("summary") or {}).get("symbol_code") or "").strip()
        if symbol:
            return symbol
    return "cloudy"


def _symbol_from_cloud_cover(cloud_pct: Optional[float], dt_utc: datetime) -> str:
    """
    Fallback når YR ikke sender symbol:
      - <= 20% skyer: clear/fair
      - >20% og <=65%: partlycloudy (lettskyet)
      - >65%: cloudy
    Dag/natt styres grovt av lokal klokkeslett.
    """
    if cloud_pct is None:
        return "cloudy"

    try:
        hour_local = pd.Timestamp(dt_utc, tz="UTC").tz_convert(OSLO).hour
    except Exception:
        hour_local = dt_utc.hour
    is_day = 6 <= int(hour_local) < 22

    c = max(0.0, min(100.0, float(cloud_pct)))
    if c <= 20.0:
        return "fair_day" if is_day else "fair_night"
    if c <= 65.0:
        return "partlycloudy_day" if is_day else "partlycloudy_night"
    return "cloudy"


def _latlng_to_tile(lat: float, lng: float, z: int) -> Tuple[int, int]:
    n = 2 ** z
    x = int((lng + 180.0) / 360.0 * n)
    lat_rad = math.radians(lat)
    y = int((1.0 - math.log(math.tan(lat_rad) + 1 / math.cos(lat_rad)) / math.pi) / 2.0 * n)
    return x, y


def _parse_last_update(s: Any) -> Optional[datetime]:
    if not s:
        return None
    try:
        local_dt = datetime.strptime(str(s), "%Y-%m-%d %H:%M:%S").replace(tzinfo=OSLO)
        return local_dt.astimezone(timezone.utc)
    except Exception:
        return None


@dataclass
class _CacheEntry:
    expires_at: float
    payload: dict


_STATS_CACHE: Dict[tuple, _CacheEntry] = {}


# =========================
# GULL – smeltekalkulator (blirdetfint.no/gull)
# =========================
# Midlertidig: én statisk side som henter gullpris og USD/NOK i nettleseren.
# Den har noindex og havner derfor ikke i sitemap eller søk.
_GULL_DIR = Path(__file__).resolve().parent.parent / "static" / "gull"


@ver.get("/gull")
def gull_smelteverdi():
    resp = send_from_directory(_GULL_DIR, "index.html", max_age=300)
    resp.headers["X-Robots-Tag"] = "noindex"
    return resp


@ver.get("/api/gull-kurser")
def gull_kurser_api():
    """Gullpris (USD/oz) og USD/NOK, hentet og mellomlagret på serveren."""
    kurser = gull_kurser.hent_kurser()
    status = 200 if (kurser["gull"] or kurser["valuta"]) else 503
    resp = jsonify(kurser)
    resp.status_code = status
    resp.headers["Cache-Control"] = "public, max-age=60"
    return resp


# =========================
# HUB / MENY
# =========================
@ver.route("/")
@ver.route("/oversikt")
def ver_hub() -> str:
    return """<!DOCTYPE html>
<html lang="no">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Vær og snø – prisanalyse.no</title>
<style>
*{box-sizing:border-box;margin:0;padding:0;}
body{background:#0a0f1e;color:#e2e8f0;font-family:system-ui,-apple-system,sans-serif;line-height:1.5;min-height:100vh;}

/* Nav */
.topnav{padding:14px 28px;display:flex;align-items:center;justify-content:space-between;border-bottom:1px solid #1e293b;}
.topnav-left{font-size:13px;color:#64748b;}
.topnav-left a{color:#64748b;text-decoration:none;}
.topnav-left a:hover{color:#e2e8f0;}
.topnav-brand{font-weight:800;font-size:15px;color:#e2e8f0;}
.topnav-brand span{color:#3b82f6;}
.topnav-dato{font-size:12px;color:#475569;}

/* Hero */
.hero{
  padding:52px 28px 44px;text-align:center;
  background:radial-gradient(ellipse 80% 55% at 50% 0%,rgba(59,130,246,.12) 0%,transparent 70%);
  border-bottom:1px solid #1e293b;
}
.hero-badge{
  display:inline-flex;align-items:center;gap:6px;
  background:rgba(59,130,246,.1);border:1px solid rgba(59,130,246,.22);
  border-radius:20px;padding:4px 14px;font-size:11px;font-weight:700;
  color:#60a5fa;margin-bottom:18px;letter-spacing:.05em;text-transform:uppercase;
}
.hero h1{font-size:clamp(26px,4.5vw,44px);font-weight:800;letter-spacing:-.4px;line-height:1.15;margin-bottom:12px;}
.hero h1 em{font-style:normal;color:#3b82f6;}
.hero-sub{font-size:15px;color:#64748b;max-width:500px;margin:0 auto;}

/* Stats */
.stats{display:flex;justify-content:center;border-bottom:1px solid #1e293b;flex-wrap:wrap;}
.stat{padding:16px 28px;text-align:center;border-right:1px solid #1e293b;}
.stat:last-child{border-right:none;}
.stat-val{font-size:20px;font-weight:800;color:#3b82f6;}
.stat-lbl{font-size:10px;color:#475569;text-transform:uppercase;letter-spacing:.06em;margin-top:2px;}

/* Main */
.main{max-width:1080px;margin:0 auto;padding:36px 20px 64px;}

/* Seksjoner */
.seksjon{margin-bottom:36px;}
.seksjon-tittel{
  font-size:10px;font-weight:700;text-transform:uppercase;letter-spacing:.1em;
  color:#475569;margin-bottom:14px;display:flex;align-items:center;gap:10px;
}
.seksjon-tittel::after{content:'';flex:1;height:1px;background:#1e293b;}

/* Kort-grid */
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:14px;}
.grid-wide{grid-template-columns:repeat(auto-fill,minmax(340px,1fr));}

/* Kort */
.kort{
  background:#111827;border:1px solid #1e293b;border-radius:16px;
  padding:20px 22px;text-decoration:none;color:inherit;
  display:flex;flex-direction:column;gap:8px;
  transition:border-color .15s,background .15s,box-shadow .15s;
  cursor:pointer;
}
.kort:hover{border-color:#3b82f6;background:#141e33;box-shadow:0 0 0 1px rgba(59,130,246,.15),0 8px 24px rgba(0,0,0,.3);}
.kort-topp{display:flex;align-items:flex-start;justify-content:space-between;gap:10px;}
.kort-ikon{font-size:26px;line-height:1;flex-shrink:0;}
.kort-badge{
  font-size:10px;font-weight:700;padding:3px 9px;border-radius:20px;
  text-transform:uppercase;letter-spacing:.05em;flex-shrink:0;
}
.b-blå{background:rgba(59,130,246,.15);color:#60a5fa;}
.b-grønn{background:rgba(34,197,94,.12);color:#4ade80;}
.b-gul{background:rgba(245,158,11,.12);color:#fbbf24;}
.b-rød{background:rgba(239,68,68,.12);color:#f87171;}
.b-lilla{background:rgba(139,92,246,.12);color:#a78bfa;}
.b-cyan{background:rgba(6,182,212,.12);color:#22d3ee;}
.b-hvit{background:rgba(148,163,184,.1);color:#94a3b8;}
.kort-tittel{font-size:15px;font-weight:700;color:#f1f5f9;margin-top:2px;}
.kort-tekst{font-size:12px;color:#64748b;line-height:1.6;flex:1;}
.kort-lenke{
  display:inline-flex;align-items:center;gap:5px;margin-top:4px;
  font-size:12px;font-weight:600;color:#3b82f6;
}
.kort-lenke::after{content:'→';}

/* Fremhevet kort (nyhet/anbefalt) */
.kort-featured{
  background:linear-gradient(135deg,#111e3a 0%,#0f1829 100%);
  border-color:rgba(59,130,246,.35);
}
.kort-featured:hover{border-color:#3b82f6;}

@media(max-width:600px){
  .hero{padding:36px 16px 30px;}
  .stat{padding:14px 18px;}
  .main{padding:24px 14px 48px;}
}
</style>
</head>
<body>

<nav class="topnav">
  <div class="topnav-left">
    <a href="/">prisanalyse.no</a> › Vær og snø
  </div>
  <div class="topnav-brand">pris<span>analyse</span>.no</div>
  <div class="topnav-dato" id="nav-dato"></div>
</nav>

<div class="hero">
  <div class="hero-badge">🌨️ Sanntidsdata fra Frost &amp; Yr</div>
  <h1>Norge i <em>sanntid</em> —<br>vær, snø og sol</h1>
  <div class="hero-sub">Snødybde, nedbør, solskinn og temperaturer fra hele landet — pluss egne moduler for både skiføre og turvær på Kvamskogen.</div>
</div>

<div class="stats">
  <div class="stat"><div class="stat-val">442</div><div class="stat-lbl">Snøstasjoner</div></div>
  <div class="stat"><div class="stat-val">Frost</div><div class="stat-lbl">Datakilde</div></div>
  <div class="stat"><div class="stat-val">Yr</div><div class="stat-lbl">Prognose</div></div>
  <div class="stat"><div class="stat-val">8 dager</div><div class="stat-lbl">Fremtidsutsikt</div></div>
</div>

<div class="main">

  <!-- Skitur og snø -->
  <div class="seksjon">
    <div class="seksjon-tittel">⛷️ Skitur og snøforhold</div>
    <div class="grid grid-wide">

      <a class="kort kort-featured" href="/snø/">
        <div class="kort-topp">
          <div class="kort-ikon">🏔️</div>
          <span class="kort-badge b-blå">Nytt</span>
        </div>
        <div class="kort-tittel">Snødashboard – Norge</div>
        <div class="kort-tekst">Finn de beste skiforholdene i hele Norge. Sanntids snødybde, prognose 8 dager frem og skituranbefaling for hver dag. Klikk «Finn snø nær meg» for å starte.</div>
        <div class="kort-lenke">Åpne dashboard</div>
      </a>

      <a class="kort kort-featured" href="/kvamskogen/">
        <div class="kort-topp">
          <div class="kort-ikon">🎿</div>
          <span class="kort-badge b-grønn">Kvamskogen</span>
        </div>
        <div class="kort-tittel">Kvamskogen – Snø og vær</div>
        <div class="kort-tekst">Detaljert snø- og værstatus for Kvamskogen. Historikk, prognose, skituranbefaling og løypestatus direkte fra Frost og Yr.</div>
        <div class="kort-lenke">Åpne Kvamskogen</div>
      </a>

      <a class="kort kort-featured" href="/kvamskogen-sommer/">
        <div class="kort-topp">
          <div class="kort-ikon">🥾</div>
          <span class="kort-badge b-gul">Turvær</span>
        </div>
        <div class="kort-tittel">Kvamskogen sommer – tur i terreng</div>
        <div class="kort-tekst">Egen modul for turvær uten skiløyper, ski eller snøfokus. Fremhever dager uten regn, med lite vind og minst 5 timer sol.</div>
        <div class="kort-lenke">Åpne sommermodul</div>
      </a>

      <a class="kort" href="/ver/varsel-kvamskogen">
        <div class="kort-topp">
          <div class="kort-ikon">📊</div>
          <span class="kort-badge b-lilla">Prognose</span>
        </div>
        <div class="kort-tittel">Snøprognoser</div>
        <div class="kort-tekst">Time for time prognose basert på Yr-varsel og observert snødybde. Velg blant alle norske snøstasjoner.</div>
        <div class="kort-lenke">Åpne</div>
      </a>

      <a class="kort" href="/ver/skiloyper-kvamskogen">
        <div class="kort-topp">
          <div class="kort-ikon">🗺️</div>
          <span class="kort-badge b-cyan">Kart</span>
        </div>
        <div class="kort-tittel">Skiløyper – Kvamskogen</div>
        <div class="kort-tekst">Sanntids løypestatus med alder-farger og egne markeringer. Se hvilke løyper som er preparert.</div>
        <div class="kort-lenke">Åpne kart</div>
      </a>

    </div>
  </div>

  <!-- Nedbør og temperatur -->
  <div class="seksjon">
    <div class="seksjon-tittel">🌡️ Nedbør og temperatur</div>
    <div class="grid">

      <a class="kort" href="/ver/sno">
        <div class="kort-topp">
          <div class="kort-ikon">❄️</div>
          <span class="kort-badge b-blå">Kart</span>
        </div>
        <div class="kort-tittel">Snømengde</div>
        <div class="kort-tekst">Snødybde fra Frost. Zoom og pan for å hente data for ønsket utsnitt av Norge.</div>
        <div class="kort-lenke">Åpne</div>
      </a>

      <a class="kort" href="/ver/nedbor">
        <div class="kort-topp">
          <div class="kort-ikon">🌧️</div>
          <span class="kort-badge b-grønn">24t</span>
        </div>
        <div class="kort-tittel">Nedbør</div>
        <div class="kort-tekst">Siste 24 timer (rullerende) pluss dag-, måneds- og årsakkumulering per stasjon.</div>
        <div class="kort-lenke">Åpne</div>
      </a>

      <a class="kort" href="/ver/solskinn">
        <div class="kort-topp">
          <div class="kort-ikon">☀️</div>
          <span class="kort-badge b-gul">Dagslys</span>
        </div>
        <div class="kort-tittel">Solskinn</div>
        <div class="kort-tekst">Soltimer siste 24 timer (rullerende) pluss dag-, måneds- og årsakkumulering.</div>
        <div class="kort-lenke">Åpne</div>
      </a>

      <a class="kort" href="/ver/normaler">
        <div class="kort-topp">
          <div class="kort-ikon">🗺️</div>
          <span class="kort-badge b-lilla">Nytt</span>
        </div>
        <div class="kort-tittel">Værnormaler på kart</div>
        <div class="kort-tekst">Årsnedbør, nedbørdager, vind og månedsnormaler for temperatur – rundt 900 stasjoner. Zoom inn for rangering, eller filtrer til kun byer.</div>
        <div class="kort-lenke">Åpne</div>
      </a>

      <a class="kort" href="/ver/min-temp">
        <div class="kort-topp">
          <div class="kort-ikon">🌡️</div>
          <span class="kort-badge b-rød">Temp</span>
        </div>
        <div class="kort-tittel">Temperatur i Norge</div>
        <div class="kort-tekst">Sammenlign gjennomsnitt, minimum og maksimum for målinger og varsler.</div>
        <div class="kort-lenke">Åpne</div>
      </a>

      <a class="kort" href="/ver/temp-sammenlign">
        <div class="kort-topp">
          <div class="kort-ikon">📊</div>
          <span class="kort-badge b-lilla">Nytt</span>
        </div>
        <div class="kort-tittel">Sammenlign to år</div>
        <div class="kort-tekst">Velg en datoperiode (f.eks. jan–mai) og sammenlign gjennomsnittlig middeltemperatur mellom to år, stasjon for stasjon.</div>
        <div class="kort-lenke">Åpne</div>
      </a>

      <a class="kort" href="/ver/vind">
        <div class="kort-topp">
          <div class="kort-ikon">💨</div>
          <span class="kort-badge b-cyan">Vind</span>
        </div>
        <div class="kort-tittel">Vind og vindkast</div>
        <div class="kort-tekst">Se høyeste og gjennomsnittlig vind i kartet, eller bytt til forventet vind (Yr) for neste 24 timer.</div>
        <div class="kort-lenke">Åpne</div>
      </a>

      <a class="kort kort-featured" href="/ver/aktivt-varsel">
        <div class="kort-topp">
          <div class="kort-ikon">🏃</div>
          <span class="kort-badge b-blå">Ny</span>
        </div>
        <div class="kort-tittel">Aktivitetsvarsel for alle steder</div>
        <div class="kort-tekst">Velg nærmeste punkt eller søk sted. Få detaljert 24t-varsel, kvalitetsvurdering og vinduer for fint vær de neste dagene.</div>
        <div class="kort-lenke">Åpne</div>
      </a>

      <a class="kort" href="/ver/varsel/bergen">
        <div class="kort-topp"><div class="kort-ikon">☂️</div><span class="kort-badge b-blå">Ny</span></div>
        <div class="kort-tittel">Været i Bergen</div>
        <div class="kort-tekst">Regner det de neste to timene? Radar, resten av dagen, i natt og åtte dager fremover, med Yr og Google side om side.</div>
        <div class="kort-lenke">Åpne værsiden</div>
      </a>

      <a class="kort" href="/ver/sammenlign">
        <div class="kort-topp"><div class="kort-ikon">🌦️</div><span class="kort-badge b-blå">Nytt</span></div>
        <div class="kort-tittel">Yr og Google – enige om været?</div>
        <div class="kort-tekst">Sammenlign temperatur, nedbør, vind og vindkast time for time for Bergen og Kvamskogen.</div>
        <div class="kort-lenke">Sammenlign varsler</div>
      </a>

    </div>
  </div>

  <!-- Ferie og reise -->
  <div class="seksjon">
    <div class="seksjon-tittel">🌴 Ferie og reise</div>
    <div class="grid grid-wide">

      <a class="kort kort-featured" href="/ver/ferieplanlegger">
        <div class="kort-topp">
          <div class="kort-ikon">✈️</div>
          <span class="kort-badge b-gul">Ferie</span>
        </div>
        <div class="kort-tittel">Ferieplanlegger – Hvor er det sol?</div>
        <div class="kort-tekst">Sjekk Yr-prognosen for neste 7 dager, eller klimanormaler måned for måned, for ~190 destinasjoner i Norge og Europa. Filtrer på temperatur, nedbør, sol og type ferie (strand, by, fjell).</div>
        <div class="kort-lenke">Åpne ferieplanlegger</div>
      </a>

    </div>
  </div>

  <!-- Byvær -->
  <div class="seksjon">
    <div class="seksjon-tittel">🌍 Byvær – detaljert prognose</div>
    <div class="grid">
      <div class="kort" style="cursor:default;grid-column:1/-1;max-width:560px;">
        <div class="kort-topp">
          <div class="kort-ikon">🌦</div>
          <span class="kort-badge b-blå">BYVÆR</span>
        </div>
        <div class="kort-tittel">Søk opp et sted</div>
        <div class="kort-tekst" style="margin-bottom:6px;">10-dagers prognose og time-for-time for et valgfritt sted i verden.</div>
        <form action="/ver/byvarsel" method="get" style="display:flex;gap:8px;">
          <input name="q" type="text" placeholder="By, sted eller flyplass …"
            style="flex:1;padding:8px 12px;border-radius:10px;border:1px solid #1e293b;background:#0a0f1e;color:#e2e8f0;font-size:14px;outline:none;"
            autocomplete="off"/>
          <button type="submit"
            style="padding:8px 18px;border-radius:10px;border:none;background:#3b82f6;color:white;font-weight:700;font-size:14px;cursor:pointer;white-space:nowrap;">Vis vær</button>
        </form>
      </div>
    </div>
  </div>

</div>

<script>
(function(){
  const el = document.getElementById('nav-dato');
  if (el) {
    el.textContent = new Date().toLocaleDateString('no-NO',{weekday:'long',day:'numeric',month:'long'});
  }
})();
</script>
</body>
</html>"""


# =========================
# SNØPROGNOSE (Kvamskogen)
# =========================

def _vær_type(temp: float, nedbør: float) -> dict:
    """Klassifisering basert på temp og nedbør, samme snø/regn-grense som snømodellen."""
    if nedbør < 0.1:
        return {"icon": "☀️", "label": "Oppholdsvær"} if temp > 2 else {"icon": "❄️", "label": "Tørt og kaldt"}
    andel = snøandel(temp)
    if andel >= 0.9:
        if nedbør >= 3.0:
            return {"icon": "🌨️", "label": "Kraftig snø"}
        return {"icon": "❄️", "label": "Snø"}
    if andel > 0:
        return {"icon": "🌨️", "label": "Sludd"}
    if nedbør >= 5.0:
        return {"icon": "🌧️", "label": "Kraftig regn"}
    return {"icon": "🌧️", "label": "Regn"}


def _is_missing_value(value: Any) -> bool:
    if value is None:
        return True
    try:
        return bool(pd.isna(value))
    except Exception:
        return False


def _pick_first_value(obj: Any, *names: str) -> Any:
    """Finn første ikke-tomme felt, både direkte og ett nivå ned i vanlige beholdere."""
    if obj is None:
        return None

    containers = [obj]

    def _add_subcontainers(container: Any) -> None:
        for subname in ("details", "data", "instant", "values", "forecast", "weather", "properties"):
            sub = None
            if isinstance(container, dict):
                sub = container.get(subname)
            else:
                sub = getattr(container, subname, None)
            if sub is not None:
                containers.append(sub)

    _add_subcontainers(obj)
    # Ett ekstra nivå ned gir støtte for f.eks. {"instant": {"details": {...}}}
    for container in list(containers):
        _add_subcontainers(container)

    for container in containers:
        if isinstance(container, dict):
            for name in names:
                if name in container and not _is_missing_value(container[name]):
                    return container[name]
        else:
            for name in names:
                if hasattr(container, name):
                    value = getattr(container, name)
                    if not _is_missing_value(value):
                        return value
    return None


def _safe_float(value: Any) -> Optional[float]:
    if _is_missing_value(value):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _normalize_time_key(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, pd.Timestamp):
        ts = value
    else:
        try:
            ts = pd.to_datetime(value, utc=True)
        except Exception:
            try:
                txt = str(value).strip()
                if txt.endswith("Z"):
                    txt = txt[:-1] + "+00:00"
                ts = pd.to_datetime(txt, utc=True)
            except Exception:
                return str(value)
    if pd.isna(ts):
        return None
    if getattr(ts, "tzinfo", None) is None:
        ts = ts.tz_localize(timezone.utc)
    else:
        ts = ts.tz_convert(timezone.utc)
    return ts.isoformat()


def _build_raw_interval_lookup(intervaller: Any) -> dict[str, Any]:
    lookup: dict[str, Any] = {}
    for iv in intervaller or []:
        start_value = _pick_first_value(
            iv,
            "start", "from", "time", "referenceTime", "valid_from", "start_time",
            "fra", "tid",
        )
        key = _normalize_time_key(start_value)
        if key and key not in lookup:
            lookup[key] = iv
    return lookup


def _row_pick_first(rad: pd.Series, *names: str) -> Any:
    for name in names:
        if name in rad.index:
            value = rad.get(name)
            if not _is_missing_value(value):
                return value
    return None


def _hent_prognose_data(
    stasjon_navn: str,
    *,
    lat: Optional[float] = None,
    lon: Optional[float] = None,
    moh: Optional[float] = None,
    frost_id: Optional[str] = None,
    hoyde: Optional[float] = None,
    startdybde_cm: Optional[float] = None,
    lang: bool = True,
) -> dict[str, Any]:
    """Henter og beregner snøprognose. Returnerer dict klar for JSON.

    hoyde: høyden prognosen skal gjelde for (f.eks. 800 for Såta). Temperaturen
        fra Yr korrigeres av MET, WeatherNext kalibreres mot Yr, nedbøren skaleres
        med `sno_hoyde.nedbør_faktor`, og startdybden hentes fra seNorge når
        høyden avviker fra stasjonen.
    startdybde_cm: overstyrer startdybden (f.eks. egen måling i løypa).
    lang: forleng med WeatherNext (ca. 15 døgn) der det finnes.
    """
    config = STASJONER.get(stasjon_navn)
    if not config:
        if lat is None or lon is None or not frost_id:
            return {
                "error": (
                    "Ukjent stasjon. Velg en foreslått snøstasjon, eller oppgi lat/lon + frost_id."
                ),
                "stasjoner": list(STASJONER.keys()),
            }
        place = (
            Place(stasjon_navn, float(lat), float(lon), int(moh))
            if (moh is not None and float(moh) > 0)
            else Place(stasjon_navn, float(lat), float(lon))
        )
        config = {
            "place": place,
            "frost_id": frost_id,
        }

    auth = _env_auth()
    session = requests.Session()

    place = config["place"]
    stasjon_moh = place.coordinates.get("altitude")
    p_lat, p_lon = place.coordinates["latitude"], place.coordinates["longitude"]
    if hoyde is not None and hoyde <= 0:
        hoyde = None
    mål_moh = hoyde if hoyde is not None else stasjon_moh
    yr_place = Place(place.name, p_lat, p_lon, int(round(hoyde))) if hoyde is not None else place

    # 1) Startdybde: egen verdi, seNorge i ønsket høyde, eller stasjonsmålingen
    måling = hent_snømåling_frost(config["frost_id"], session=session, auth=auth)
    stasjon_cm = måling["cm"] if måling is not None else None
    start_info: dict[str, Any] = {"stasjon_cm": stasjon_cm, "stasjon_moh": stasjon_moh,
                                "målt_tid": måling["målt_tid"] if måling else None,
                                "alder_timer": måling["alder_timer"] if måling else None,
                                "oppslag": måling["oppslag"] if måling else None}
    snødybde_cm: Optional[float] = None
    if startdybde_cm is not None and startdybde_cm >= 0:
        snødybde_cm = float(startdybde_cm)
        start_info.update(kilde="egen verdi", tekst=f"Egen startdybde {snødybde_cm:g} cm")
    elif hoyde is not None and (stasjon_moh is None or abs(hoyde - stasjon_moh) > sno_hoyde.HØYDE_TOLERANSE_M):
        sn = sno_hoyde.senorge_snødybde(p_lat, p_lon, hoyde)
        if sn is not None:
            snødybde_cm = float(sn["sd_cm"])
            start_info.update(kilde="seNorge", senorge=sn,
                              tekst=f"seNorge (NVE) i {round(hoyde)} moh: {snødybde_cm:g} cm")
        else:
            start_info["merknad"] = "seNorge svarte ikke; bruker siste stasjonsmåling hvis tilgjengelig"
    if snødybde_cm is None:
        snødybde_cm = stasjon_cm
        hvor = f" ({round(stasjon_moh)} moh)" if stasjon_moh else ""
        if måling is not None:
            from zoneinfo import ZoneInfo
            lokal = datetime.fromisoformat(måling["målt_tid"]).astimezone(ZoneInfo("Europe/Oslo"))
            start_info.update(kilde="Frost", tekst=(
                f"Sist målt {lokal:%d.%m. kl. %H:%M} på {config['frost_id']}{hvor}: {stasjon_cm:g} cm"))
        else:
            start_info.update(kilde="mangler", tekst="Mangler gyldig snødybdemåling siste 48 timer. Bare nysnø kan anslås.")
    kjent_dybde = snødybde_cm is not None

    # 2) YR-varsel i ønsket høyde (MET korrigerer temperaturen), nedbør skalert
    faktor = sno_hoyde.nedbør_faktor(hoyde, stasjon_moh) if hoyde is not None else 1.0
    intervaller = hent_intervaller(yr_place)
    for iv in intervaller:
        iv["start"], iv["slutt"] = sno_hoyde._utc(iv["start"]), sno_hoyde._utc(iv["slutt"])
        iv["kilde"] = "yr"
        for felt in ("nedbør_mm", "nedbør_min_mm", "nedbør_maks_mm"):
            if iv.get(felt) is not None:
                iv[felt] = iv[felt] * faktor
    raw_interval_lookup = _build_raw_interval_lookup(intervaller)

    # 2b) Forleng med WeatherNext etter at Yr slutter
    wn_info: dict[str, Any] = {"brukt": False}
    if lang and intervaller:
        wn = _weathernext_for(p_lat, p_lon)
        if wn:
            avvik = sno_hoyde.temperatur_avvik(intervaller, wn.get("timer") or [])
            if avvik is None:
                wn_info["merknad"] = "For få felles timer med Yr til å kalibrere WeatherNext"
            else:
                ekstra = sno_hoyde.weathernext_intervaller(
                    wn.get("timer") or [], intervaller[-1]["slutt"],
                    temp_avvik=avvik, nedbør_skala=faktor)
                intervaller.extend(ekstra)
                wn_info = {"brukt": bool(ekstra), "temp_avvik_c": round(avvik, 1),
                           "init": wn.get("init_lang"), "intervaller": len(ekstra)}

    # 3) Simuler
    df = simuler_snøprognose(intervaller, snødybde_cm).copy()
    lav, høy = snødybde_spenn(intervaller, snødybde_cm) if kjent_dybde else ([], [])
    if kjent_dybde and len(lav) == len(df):
        df["snødybde_lav_cm"] = [min(a, b) for a, b in zip(lav, høy)]
        df["snødybde_høy_cm"] = [max(a, b) for a, b in zip(lav, høy)]

    # 3b) Berik dataframe med vindkast og vindretning fra rå YR-intervaller
    if "vind_kast_ms" not in df.columns:
        df["vind_kast_ms"] = None
    if "vindretning_grader" not in df.columns:
        df["vindretning_grader"] = None

    for idx, rad in df.iterrows():
        gust = _safe_float(_row_pick_first(
            rad,
            "vind_kast_ms", "vindkast_ms", "vind_kast", "vindkast",
            "wind_speed_of_gust", "wind_speed_of_gust_ms", "wind_gust_ms",
            "wind_gust", "gust_ms", "gust",
        ))
        direction = _safe_float(_row_pick_first(
            rad,
            "vindretning_grader", "vindretning", "vindretning_deg",
            "wind_from_direction_deg", "wind_from_direction",
            "wind_direction_deg", "wind_direction", "direction_deg",
        ))

        if gust is None or direction is None:
            raw_iv = raw_interval_lookup.get(_normalize_time_key(rad.get("start")))
            if raw_iv is not None:
                if gust is None:
                    gust = _safe_float(_pick_first_value(
                        raw_iv,
                        "vind_kast_ms", "vindkast_ms", "vind_kast", "vindkast",
                        "wind_speed_of_gust", "wind_speed_of_gust_ms",
                        "wind_gust_ms", "wind_gust", "gust_ms", "gust",
                    ))
                if direction is None:
                    direction = _safe_float(_pick_first_value(
                        raw_iv,
                        "vindretning_grader", "vindretning", "vindretning_deg",
                        "wind_from_direction_deg", "wind_from_direction",
                        "wind_direction_deg", "wind_direction", "direction_deg",
                    ))

        if gust is not None:
            df.at[idx, "vind_kast_ms"] = gust
        if direction is not None:
            df.at[idx, "vindretning_grader"] = direction

    # 4) Bygg intervall-data med vær-type
    intervall_data = []
    for _, rad in df.iterrows():
        vær = _vær_type(rad["temperatur_c"], rad["nedbør_mm"])
        gust = _safe_float(_row_pick_first(
            rad,
            "vind_kast_ms", "vindkast_ms", "vind_kast", "vindkast",
            "wind_speed_of_gust", "wind_speed_of_gust_ms", "wind_gust_ms",
            "wind_gust", "gust_ms", "gust",
        ))
        direction = _safe_float(_row_pick_first(
            rad,
            "vindretning_grader", "vindretning", "vindretning_deg",
            "wind_from_direction_deg", "wind_from_direction",
            "wind_direction_deg", "wind_direction", "direction_deg",
        ))
        intervall_data.append({
            "kilde":        rad.get("kilde", "yr"),
            "snødybde_lav_cm": rad.get("snødybde_lav_cm"),
            "snødybde_høy_cm": rad.get("snødybde_høy_cm"),
            "start":        rad["start"].isoformat() if hasattr(rad["start"], "isoformat") else str(rad["start"]),
            "slutt":        rad["slutt"].isoformat() if hasattr(rad["slutt"], "isoformat") else str(rad["slutt"]),
            "timer":        rad["timer"],
            "temperatur_c": rad["temperatur_c"],
            "nedbør_mm":    rad["nedbør_mm"],
            "nedbør_min_mm": round(float(rad.get("nedbør_min_mm")), 1) if pd.notna(rad.get("nedbør_min_mm")) else None,
            "nedbør_maks_mm": round(float(rad.get("nedbør_maks_mm")), 1) if pd.notna(rad.get("nedbør_maks_mm")) else None,
            "nedbør_sannsynlighet_pct": int(round(float(rad.get("nedbør_sannsynlighet_pct")))) if pd.notna(rad.get("nedbør_sannsynlighet_pct")) else None,
            "ny_snø_mm":    rad["ny_snø_mm"],
            "smelting_mm":  rad["smelting_mm"],
            "netto_mm":     rad["netto_mm"],
            "snødybde_cm":  rad["snødybde_cm"],
            "snøfaktor":    rad["snøfaktor"],
            "vind_ms":      round(float(rad.get("vind_ms")), 1) if pd.notna(rad.get("vind_ms")) else None,
            "vind_kast_ms": round(float(gust), 1) if gust is not None else None,
            "vindretning_grader": int(round(float(direction))) if direction is not None else None,
            "vær_ikon":     vær["icon"],
            "vær_label":    vær["label"],
        })

    # 5) Daglig sammendrag
    df2 = df.copy()
    df2["dato"] = pd.to_datetime(df2["start"], utc=True).dt.tz_convert("Europe/Oslo").dt.date
    daglig = (
        df2.groupby("dato")
        .agg(
            min_temp_c=("temperatur_c", "min"),
            maks_temp_c=("temperatur_c", "max"),
            total_nedbør_mm=("nedbør_mm", "sum"),
            total_ny_snø_mm=("ny_snø_mm", "sum"),
            total_smelting_mm=("smelting_mm", "sum"),
            snødybde_slutt_cm=("snødybde_cm", "last"),
            vind_ms_snitt=("vind_ms", "mean"),
            vind_ms_maks=("vind_ms", "max"),
            vind_kast_ms_maks=("vind_kast_ms", "max"),
        )
        .round(1)
    )

    daglig_data = []
    for dato, rad in daglig.iterrows():
        dag_df = df2[df2["dato"] == dato]
        # Nedbørsvektet: hvor mye av døgnets nedbør faller som snø vs regn
        andel = dag_df["temperatur_c"].map(snøandel)
        snø_nedbør = float((dag_df["nedbør_mm"] * andel).sum())
        regn_nedbør = float((dag_df["nedbør_mm"] * (1 - andel)).sum())
        if snø_nedbør + regn_nedbør >= 0.1 and snø_nedbør >= 2 * regn_nedbør:
            vær = {"icon": "❄️", "label": "Snø"}
        elif snø_nedbør + regn_nedbør >= 0.1 and regn_nedbør >= 2 * snø_nedbør:
            vær = {"icon": "🌧️", "label": "Regn"}
        elif snø_nedbør + regn_nedbør >= 0.1:
            vær = {"icon": "🌨️", "label": "Sludd"}
        else:
            vær = {"icon": "☀️", "label": "Oppholdsvær"} if rad["maks_temp_c"] > 0 else {"icon": "❄️", "label": "Kaldt"}

        daglig_data.append({
            "dato":              str(dato),
            "kilde":             "weathernext" if (dag_df["kilde"] == "weathernext").mean() > 0.5 else "yr",
            "min_temp_c":        rad["min_temp_c"],
            "maks_temp_c":       rad["maks_temp_c"],
            "total_nedbør_mm":   rad["total_nedbør_mm"],
            "total_ny_snø_mm":   rad["total_ny_snø_mm"],
            "total_smelting_mm": rad["total_smelting_mm"] if kjent_dybde else None,
            "snødybde_slutt_cm": rad["snødybde_slutt_cm"],
            "vind_ms_snitt":     rad["vind_ms_snitt"],
            "vind_ms_maks":      rad["vind_ms_maks"],
            "vind_kast_ms_maks": rad.get("vind_kast_ms_maks"),
            "vær_ikon":          vær["icon"],
            "vær_label":         vær["label"],
        })

    # 6) Nærprognose (neste 1t / 3t / 24t)
    def _snødybde_ved_timer(timer_frem: float) -> float:
        if not kjent_dybde:
            return float("nan")
        if df.empty:
            return float(snødybde_cm)

        kumulativ_tid = df["timer"].cumsum()
        treff = df[kumulativ_tid >= timer_frem]
        if treff.empty:
            return float(df["snødybde_cm"].iloc[-1])
        return float(treff.iloc[0]["snødybde_cm"])

    base_for_regning = snødybde_cm if kjent_dybde else float("nan")
    snø_1t = _snødybde_ved_timer(1.0)
    snø_3t = _snødybde_ved_timer(3.0)
    snø_24t = _snødybde_ved_timer(24.0)

    # 7) Sammendrag-tall (neste 48t)
    df_48 = df.head(48) if len(df) > 48 else df
    sammendrag = {
        "start_snødybde_cm": snødybde_cm,
        "slutt_snødybde_cm": float(df["snødybde_cm"].iloc[-1]) if not df.empty else snødybde_cm,
        "endring_cm":        round(float(df["snødybde_cm"].iloc[-1]) - base_for_regning, 1) if kjent_dybde and not df.empty else None,
        "snø_neste_time_cm": round(snø_1t, 1),
        "snø_neste_3t_cm":   round(snø_3t, 1),
        "snø_neste_døgn_cm": round(snø_24t, 1),
        "endring_neste_time_cm": round(snø_1t - base_for_regning, 1),
        "endring_neste_3t_cm":   round(snø_3t - base_for_regning, 1),
        "endring_neste_døgn_cm": round(snø_24t - base_for_regning, 1),
        "total_nedbør_mm":   round(float(df_48["nedbør_mm"].sum()), 1),
        "total_ny_snø_mm":   round(float(df_48["ny_snø_mm"].sum()), 1),
        "total_ny_snø_cm":   round(float(df_48["ny_snø_mm"].sum()) / 10, 1),
        "total_smelting_mm": round(float(df_48["smelting_mm"].sum()), 1) if kjent_dybde else None,
        "temperatur_nå_c":   round(float(df["temperatur_c"].iloc[0]), 1) if not df.empty else None,
        "min_temp_c":        round(float(df_48["temperatur_c"].min()), 1),
        "maks_temp_c":       round(float(df_48["temperatur_c"].max()), 1),
    }

    return _json_safe({
        "modell": {
            "høyde_moh":      round(mål_moh) if mål_moh is not None else None,
            "stasjon_moh":    stasjon_moh,
            "nedbør_faktor":  round(faktor, 2),
            "startdybde":     start_info,
            "weathernext":    wn_info,
            "slutt":          df["slutt"].iloc[-1].isoformat() if not df.empty else None,
        },
        "stasjon":     stasjon_navn,
        "lat":         place.coordinates["latitude"],
        "lon":         place.coordinates["longitude"],
        "moh":         place.coordinates.get("altitude"),
        "frost_id":    config["frost_id"],
        "hentet":      datetime.now().isoformat(timespec="seconds"),
        "sammendrag":  sammendrag,
        "intervaller": intervall_data,
        "daglig":      daglig_data,
    })


def _weathernext_for(lat: float, lon: float) -> Optional[dict[str, Any]]:
    """Lagret WeatherNext-varsel for et fast sted innen 10 km, eller None."""
    try:
        from scripts import weathernext
        from scripts.weather_comparison import PLACES as _WN_STEDER
        from scripts.vaer_varsel import WEATHERNEXT_MAX_AGE, WEATHERNEXT_PLACES
    except Exception:
        return None
    for sted in WEATHERNEXT_PLACES:
        p = _WN_STEDER.get(sted)
        if not p:
            continue
        km = math.hypot((p["lat"] - lat) * 111.2, (p["lon"] - lon) * 111.2 * math.cos(math.radians(lat)))
        if km > 10:
            continue
        try:
            varsel = weathernext.les_siste(sted)
        except Exception:
            return None
        hentet = sno_hoyde._utc((varsel or {}).get("hentet"))
        if not varsel or hentet is None or datetime.now(timezone.utc) - hentet > WEATHERNEXT_MAX_AGE:
            return None
        return varsel
    return None


def _finn_snøstasjoner(query: str = "", limit: int = 30) -> list[dict[str, Any]]:
    """Søk i lokal Frost-stasjonsdatabase etter stasjoner som rapporterer snø."""
    items: list[dict[str, Any]] = []

    # 1) Håndplukkede standardvalg først
    for navn, conf in STASJONER.items():
        place = conf["place"]
        items.append({
            "label": navn,
            "frost_id": conf["frost_id"],
            "lat": place.coordinates["latitude"],
            "lon": place.coordinates["longitude"],
            "moh": place.coordinates["altitude"],
            "source": "preset",
        })

    # 2) Fyll på fra lokal stasjons-DB
    try:
        df = load_station_db()
        if not df.empty:
            d = df[df["has_snow"] == True].copy()
            if query:
                q = query.strip().lower()
                if q:
                    d = d[d["name"].astype(str).str.lower().str.contains(q, na=False)]
            d = d.head(limit)
            for _, rad in d.iterrows():
                frost_id = str(rad.get("baseId", "")).strip()
                if not frost_id:
                    continue
                items.append({
                    "label": str(rad.get("name") or frost_id),
                    "frost_id": frost_id,
                    "lat": float(rad.get("lat")) if pd.notna(rad.get("lat")) else None,
                    "lon": float(rad.get("lon")) if pd.notna(rad.get("lon")) else None,
                    "moh": None,
                    "source": "frost_db",
                })
    except Exception:
        pass

    # dedup på frost_id
    unike: dict[str, dict[str, Any]] = {}
    for it in items:
        fid = str(it.get("frost_id") or "")
        if fid and fid not in unike:
            unike[fid] = it

    out = list(unike.values())
    out.sort(key=lambda x: x["label"].lower())
    return out[:limit]


@ver.get("/api/snostasjoner")
def api_snostasjoner():
    q = request.args.get("q", "").strip()
    limit = min(max(int(request.args.get("limit", 30)), 1), 100)
    return jsonify({"items": _finn_snøstasjoner(query=q, limit=limit)})


def _json_safe(obj: Any) -> Any:
    """Gjør pandas/numpy-verdier JSON-gyldige: NaN/inf -> None, numpy -> Python."""
    if isinstance(obj, dict):
        return {k: _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_json_safe(v) for v in obj]
    if hasattr(obj, "item") and not isinstance(obj, (str, bytes)):
        try:
            obj = obj.item()  # numpy-skalar -> Python-skalar
        except (ValueError, TypeError):
            pass
    if isinstance(obj, float) and not math.isfinite(obj):
        return None
    if obj is pd.NaT:
        return None
    return obj


@ver.get("/api/snovarsel")
def api_snovarsel():
    stasjon = request.args.get("stasjon", "Kvamskogen")
    lat = request.args.get("lat", type=float)
    lon = request.args.get("lon", type=float)
    moh = request.args.get("moh", type=float)
    frost_id = request.args.get("frost_id")
    hoyde = request.args.get("hoyde", type=float)
    startdybde = request.args.get("startdybde", type=float)
    lang = request.args.get("lang", "1") not in {"0", "false", "nei"}
    try:
        data = _hent_prognose_data(stasjon, lat=lat, lon=lon, moh=moh, frost_id=frost_id,
                                   hoyde=hoyde, startdybde_cm=startdybde, lang=lang)
        return jsonify(_json_safe(data))
    except Exception as e:
        traceback.print_exc()
        return jsonify({"error": str(e)}), 500


_VISIT_KVAMSKOGEN_ORIGINER = {
    "https://visitkvamskogen.no", "https://www.visitkvamskogen.no",
    "https://visitkvamskogen.onrender.com", "http://localhost:5173",
}
_SNODYBDE_KVAM_TTL = 1800.0
_snodybde_kvam_cache: dict[str, Any] = {}
_snodybde_kvam_lock = threading.Lock()


def _kort_snodybde_kvamskogen() -> dict[str, Any]:
    data = _hent_prognose_data("Kvamskogen", lang=False)
    if data.get("error"):
        raise RuntimeError(data["error"])
    modell = data.get("modell") or {}
    start = modell.get("startdybde") or {}
    sammendrag = data.get("sammendrag") or {}
    saata = None
    try:
        sn = sno_hoyde.senorge_snødybde(data["lat"], data["lon"], 800)
        if sn is not None:
            saata = round(float(sn["sd_cm"]))
    except Exception:
        traceback.print_exc()
    return {
        "hentet": data.get("hentet"),
        "moh": data.get("moh"),
        "frost_id": data.get("frost_id"),
        "malt_cm": start.get("stasjon_cm"),
        "malt_tid": start.get("målt_tid"),
        "malt_alder_timer": start.get("alder_timer"),
        "start_kilde": start.get("kilde"),
        "start_cm": sammendrag.get("start_snødybde_cm"),
        "start_tekst": start.get("tekst"),
        "neste_dogn_cm": sammendrag.get("snø_neste_døgn_cm"),
        "saata_cm": saata,
        "dager": [
            {
                "dato": d.get("dato"),
                "snodybde_cm": d.get("snødybde_slutt_cm"),
                "ny_sno_mm": d.get("total_ny_snø_mm"),
                "smelting_mm": d.get("total_smelting_mm"),
            }
            for d in (data.get("daglig") or [])[:10]
        ],
    }


@ver.get("/api/snodybde/kvamskogen")
def api_snodybde_kvamskogen():
    """Kort snødybde-oppsummering for snøkortet på visitkvamskogen.no/vaer.

    Hele snøvarselet er tungt (Frost, Yr og simulering), så svaret caches en halvtime.
    """
    now_ts = time.time()
    with _snodybde_kvam_lock:
        treff = _snodybde_kvam_cache.get("svar")
    if treff and now_ts < treff[0]:
        response = jsonify(treff[1])
    else:
        try:
            payload = _json_safe(_kort_snodybde_kvamskogen())
            with _snodybde_kvam_lock:
                _snodybde_kvam_cache["svar"] = (now_ts + _SNODYBDE_KVAM_TTL, payload)
            response = jsonify(payload)
        except Exception as e:
            traceback.print_exc()
            response = jsonify({"error": str(e)})
            response.status_code = 502
    origin = request.headers.get("Origin")
    if origin in _VISIT_KVAMSKOGEN_ORIGINER:
        response.headers["Access-Control-Allow-Origin"] = origin
        response.headers.add("Vary", "Origin")
    response.headers["Cache-Control"] = "public, max-age=600"
    return response


@ver.get("/varsel-kvamskogen")
def varsel_kvamskogen():
    resp = Response(_VARSEL_HTML, mimetype="text/html; charset=utf-8")
    # ?embed=1 vises i iframe på visitkvamskogen.no/snovarsel
    resp.headers["Content-Security-Policy"] = (
        "frame-ancestors 'self' https://visitkvamskogen.no https://www.visitkvamskogen.no "
        "https://visitkvamskogen.onrender.com http://localhost:5173"
    )
    return resp


# HTML for snøvarsel-siden (self-contained)
_VARSEL_HTML = r'''<!DOCTYPE html>
<html lang="no">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Snøvarsel – Kvamskogen</title>
<link rel="preconnect" href="https://fonts.googleapis.com"/>
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin/>
<link href="https://fonts.googleapis.com/css2?family=Outfit:wght@300;400;600;700;800&family=Playfair+Display:wght@700;900&display=swap" rel="stylesheet"/>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<style>
:root{
  --bg:#080e1f; --surface:rgba(15,23,48,.85); --surface2:rgba(22,34,62,.7);
  --border:rgba(100,130,200,.1); --ink:#dce4f5; --muted:#7b8db5;
  --accent:#5eead4; --accent2:#818cf8; --snow-c:#a5d8ff; --rain-c:#74c0fc;
  --warm-c:#ffa94d; --cold-c:#66d9e8; --neg-c:#ff6b6b; --pos-c:#69db7c;
  --serif:'Playfair Display',Georgia,serif; --sans:'Outfit',system-ui,sans-serif;
  --shadow:0 8px 40px rgba(0,0,0,.5);
}
*,*::before,*::after{box-sizing:border-box;margin:0;padding:0}
body{background:var(--bg);color:var(--ink);font-family:var(--sans);line-height:1.55;min-height:100vh;overflow-x:hidden;}
.page{position:relative;z-index:1;max-width:1060px;margin:0 auto;padding:20px 14px 50px}
.back{display:inline-block;color:var(--accent);text-decoration:none;font-size:13px;font-weight:600;margin-bottom:10px;opacity:.8}
.back:hover{opacity:1;text-decoration:underline}
.hero{text-align:center;padding:18px 0 8px}
.hero h1{font-family:var(--serif);font-weight:900;font-size:clamp(26px,5vw,40px);background:linear-gradient(135deg,var(--accent),var(--accent2));-webkit-background-clip:text;-webkit-text-fill-color:transparent;background-clip:text;letter-spacing:-.02em;}
.hero .sub{color:var(--muted);font-size:13px;margin-top:4px}
.loc-bar{display:flex;justify-content:center;gap:8px;flex-wrap:wrap;margin:14px 0 6px;align-items:center;}
.loc-bar select,.loc-bar input{background:var(--surface2);color:var(--ink);border:1px solid var(--border);border-radius:10px;padding:8px 12px;font-size:13px;font-family:var(--sans);}
.loc-bar button{background:linear-gradient(135deg,var(--accent),var(--accent2));color:#0a0f1f;border:none;border-radius:10px;padding:8px 18px;font-weight:700;cursor:pointer;font-family:var(--sans);font-size:13px;}
.status{text-align:center;color:var(--muted);font-size:12px;min-height:18px;margin:4px 0 14px}
.status.err{color:var(--neg-c)}
.card{background:var(--surface);border:1px solid var(--border);border-radius:16px;padding:18px;margin-bottom:14px;box-shadow:var(--shadow);backdrop-filter:blur(12px);}
.card h2{font-family:var(--serif);font-size:18px;font-weight:700;margin-bottom:12px;color:var(--snow-c);}
.sg{display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:8px;margin-bottom:14px}
.sb{background:var(--surface2);border-radius:12px;padding:12px 8px;text-align:center;}
.sb .v{font-size:22px;font-weight:800;line-height:1.1}
.sb .l{font-size:10px;color:var(--muted);margin-top:4px;text-transform:uppercase;letter-spacing:.04em}
.sb .m{font-size:9px;color:var(--muted);margin-top:3px;opacity:.85}
.sb.snow .v{color:var(--snow-c)} .sb.rain .v{color:var(--rain-c)}
.sb.warm .v{color:var(--warm-c)} .sb.cold .v{color:var(--cold-c)}
.sb.pos .v{color:var(--pos-c)} .sb.neg .v{color:var(--neg-c)}
.cw{position:relative;height:220px}
.hs{overflow-x:auto;padding-bottom:8px}
.ht{display:flex;gap:0}
.hc{min-width:56px;padding:8px 4px;text-align:center;border-right:1px solid var(--border);position:relative;}
.hc.night{background:rgba(8,14,31,.4)}
.hc .t{font-size:11px;color:var(--muted);font-weight:700}
.hc .wi{font-size:20px;margin:4px 0}
.hc .tp{font-size:12px;font-weight:700}
.hc .pr{font-size:10px;color:var(--rain-c);min-height:14px}
.hc .sn{font-size:10px;color:var(--snow-c);min-height:14px}
.hc .sd{font-size:10px;color:var(--muted);margin-top:2px}
.hc .wd{font-size:10px;color:var(--accent);font-weight:700}
.day-sep{position:absolute;top:-18px;left:0;right:0;font-size:9px;color:var(--accent);font-weight:700;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.dg{display:grid;grid-template-columns:repeat(auto-fill,minmax(125px,1fr));gap:8px}
.dc{background:var(--surface2);border-radius:12px;padding:12px 10px;text-align:center}
.dc .dn{font-size:11px;color:var(--accent);font-weight:700;margin-bottom:4px}
.dc .di{font-size:24px;margin:4px 0}
.dc .dt{font-size:13px;font-weight:700} .dc .hi{color:var(--warm-c)} .dc .lo{color:var(--cold-c)}
.dc .dp{font-size:11px;color:var(--rain-c);min-height:16px}
.dc .ds{font-size:11px;color:var(--snow-c);min-height:16px}
.dc .dd{font-size:11px;color:var(--muted);margin-top:4px}
@keyframes spin{to{transform:rotate(360deg)}}
.spinner{width:28px;height:28px;border:3px solid var(--border);border-top-color:var(--accent);border-radius:50%;animation:spin .7s linear infinite;margin:0 auto}
.loc-bar input.kort{width:120px}
.chips{display:flex;justify-content:center;gap:6px;flex-wrap:wrap;margin:2px 0 4px}
.chip{background:var(--surface2);color:var(--muted);border:1px solid var(--border);border-radius:999px;padding:4px 11px;font-size:12px;cursor:pointer;font-family:var(--sans)}
.chip.on{color:#0a0f1f;background:var(--accent);border-color:var(--accent);font-weight:700}
.modell{font-size:12px;color:var(--muted);line-height:1.7}
.modell b{color:var(--ink);font-weight:600}
.src{display:inline-block;font-size:9px;font-weight:700;letter-spacing:.04em;color:var(--accent2);border:1px solid rgba(129,140,248,.4);border-radius:6px;padding:0 5px;margin-left:4px;vertical-align:middle}
.dc.wn{opacity:.88;border:1px dashed rgba(129,140,248,.35)}
body.embed .back{display:none}
body.embed .page{padding-top:6px}
body.embed .hero{padding-top:4px}
@media(max-width:600px){.sg{grid-template-columns:repeat(2,1fr)}.dg{grid-template-columns:repeat(auto-fill,minmax(100px,1fr))}}
</style>
</head>
<body>
<div class="page">
  <a class="back" href="/ver/">← Tilbake</a>
  <div class="hero">
    <h1>❄️ Snøvarsel</h1>
    <p class="sub">Yr de første ca. 10 døgnene, deretter Google WeatherNext (ca. 15 døgn). Startdybde fra <a href="https://frost.met.no" target="_blank">Frost</a> eller <a href="https://www.senorge.no" target="_blank">seNorge</a> i valgt høyde.</p>
  </div>
  <div class="loc-bar">
    <input id="stasjon-query" placeholder="Søk sted / stasjonsnavn"/>
    <button onclick="loadStations()">Søk</button>
    <select id="stasjon-sel"></select>
    <input id="hoyde" class="kort" type="number" min="0" max="2500" step="10" placeholder="Høyde (moh)"/>
    <input id="startdybde" class="kort" type="number" min="0" max="1000" step="1" placeholder="Startdybde cm"/>
    <button onclick="load()">Hent prognose</button>
  </div>
  <div class="chips" id="chips">
    <button class="chip" data-h="">Stasjonshøyde</button>
    <button class="chip" data-h="700">700 moh</button>
    <button class="chip" data-h="800">800 moh (Såta)</button>
    <button class="chip" data-h="1000">1000 moh</button>
  </div>
  <div class="status" id="status"></div>
  <div id="cards" style="display:none">
    <div class="card" id="c-sum">
      <h2>📊 Sammendrag</h2>
      <div class="sg" id="sum-grid"></div>
      <div class="modell" id="modell-info"></div>
    </div>
    <div class="card" id="c-snow">
      <h2>🏔 Snødybde-prognose</h2>
      <div class="cw"><canvas id="chart-snow"></canvas></div>
    </div>
    <div class="card" id="c-tw">
      <h2>🌡 Temperatur & nedbør</h2>
      <div class="cw"><canvas id="chart-tw"></canvas></div>
    </div>
    <div class="card" id="c-hourly">
      <h2>🕐 Time for time</h2>
      <div class="hs" id="hourly-scroll"></div>
    </div>
    <div class="card" id="c-daily">
      <h2>📅 Videre utvikling dag for dag</h2>
      <div class="dg" id="daily-grid"></div>
    </div>
  </div>
</div>
<script>
const MONTHS=['jan','feb','mar','apr','mai','jun','jul','aug','sep','okt','nov','des'];
const DAYS=['søn','man','tir','ons','tor','fre','lør'];
const statusEl=document.getElementById('status');
const cardsEl=document.getElementById('cards');
let snowChart=null, twChart=null;

function fmtDH(s){const d=new Date(s);return d.getDate()+'.'+MONTHS[d.getMonth()]+' '+String(d.getHours()).padStart(2,'0')+'h'}
function fmtH(s){const d=new Date(s);return String(d.getHours()).padStart(2,'0')+':00'}
function fmtWeekdayHour(s){const d=new Date(s);return DAYS[d.getDay()]+' '+fmtH(s)}

async function loadStations(){
  const q=(document.getElementById('stasjon-query').value||'').trim();
  const sel=document.getElementById('stasjon-sel');
  try{
    const r=await fetch('/ver/api/snostasjoner?q='+encodeURIComponent(q));
    const data=await r.json();
    const items=data.items||[];
    if(!items.length){
      sel.innerHTML='<option value="">Ingen stasjoner funnet</option>';
      return;
    }
    const defaultIdx=Math.max(0, items.findIndex(it=>it.frost_id==='SN50310' || String(it.label||'').toLowerCase().includes('kvamskogen')));
    sel.innerHTML=items.map((it,idx)=>`<option value="${it.label}" data-frost="${it.frost_id}" data-lat="${it.lat ?? ''}" data-lon="${it.lon ?? ''}" data-moh="${it.moh ?? 0}" ${idx===defaultIdx?'selected':''}>${it.label} (${it.frost_id})</option>`).join('');
  }catch(e){
    sel.innerHTML='<option value="Kvamskogen" data-frost="SN50310" data-lat="60.3983" data-lon="5.9728" data-moh="500" selected>Kvamskogen (SN50310)</option>';
  }
}

async function load(){
  const sel=document.getElementById('stasjon-sel');
  const opt=sel.options[sel.selectedIndex];
  if(!opt){return;}
  const st=opt.value;
  const frostId=opt.dataset.frost || '';
  const lat=opt.dataset.lat || '';
  const lon=opt.dataset.lon || '';
  const moh=opt.dataset.moh || '';
  const hoyde=(document.getElementById('hoyde').value||'').trim();
  const startdybde=(document.getElementById('startdybde').value||'').trim();
  markChips();
  try{const u=new URL(location.href);hoyde?u.searchParams.set('hoyde',hoyde):u.searchParams.delete('hoyde');history.replaceState(null,'',u);}catch(e){}
  statusEl.innerHTML='<div class="spinner"></div>';
  statusEl.className='status';
  cardsEl.style.display='none';
  try{
    const p={stasjon:st,frost_id:frostId,lat,lon,moh};
    if(hoyde) p.hoyde=hoyde;
    if(startdybde) p.startdybde=startdybde;
    const qs=new URLSearchParams(p).toString();
    const r=await fetch('/ver/api/snovarsel?'+qs);
    const d=await r.json();
    if(d.error){throw new Error(d.error);}
    render(d);
    cardsEl.style.display='';
    statusEl.innerHTML='Hentet '+new Date(d.hentet).toLocaleString('no-NO');
  }catch(e){
    statusEl.textContent='Feil: '+e.message;
    statusEl.className='status err';
  }
}

const isWN=x=>x.kilde==='weathernext';
function markChips(){
  const h=(document.getElementById('hoyde').value||'').trim();
  document.querySelectorAll('#chips .chip').forEach(c=>c.classList.toggle('on',c.dataset.h===h));
}
document.querySelectorAll('#chips .chip').forEach(c=>c.addEventListener('click',()=>{
  document.getElementById('hoyde').value=c.dataset.h;load();
}));
function fmtDato(s){const d=new Date(s);return DAYS[d.getDay()]+' '+d.getDate()+'. '+MONTHS[d.getMonth()]}

function renderModell(d){
  const m=d.modell||{}; const st=m.startdybde||{}; const wn=m.weathernext||{};
  const lines=[];
  lines.push(`<b>Høyde:</b> ${m.høyde_moh!=null?m.høyde_moh+' moh':'stasjonens høyde'}`+
    (m.stasjon_moh!=null && m.høyde_moh!==m.stasjon_moh?` (stasjonen står på ${Math.round(m.stasjon_moh)} moh)`:''));
  lines.push(`<b>Startdybde:</b> ${st.tekst||'ukjent'}`+
    (st.kilde!=='Frost' && st.stasjon_cm!=null?`. Siste stasjonsmåling ${st.stasjon_cm} cm`:'')+
    (st.senorge&&st.senorge.cm_pr_100m!=null?`. seNorge rundt punktet: ${st.senorge.cm_pr_100m>0?'+':''}${st.senorge.cm_pr_100m} cm per 100 m`:'')+
    (st.merknad?`. ${st.merknad}`:''));
  if(m.nedbør_faktor && m.nedbør_faktor!==1) lines.push(`<b>Nedbør:</b> skalert ×${m.nedbør_faktor} for høyden (tommelfingerregel 5 % per 100 m)`);
  if(wn.brukt) lines.push(`<b>Etter Yr:</b> WeatherNext til ${fmtDato(m.slutt)}, temperatur justert ${wn.temp_avvik_c>0?'+':''}${wn.temp_avvik_c} °C mot Yr i samme høyde. Stiplet = WeatherNext, skyggelagt = spenn lite/mye nedbør.`);
  else if(wn.merknad) lines.push(`<b>Etter Yr:</b> ${wn.merknad}`);
  document.getElementById('modell-info').innerHTML=lines.join('<br>');
}

function render(d){renderSummary(d);renderModell(d);renderSnowChart(d);renderTempChart(d);renderHourly(d);renderDaily(d);}

function renderSummary(d){
  const s=d.sammendrag;
  const endring=s.endring_cm;
  const fmtDelta=(v)=>v==null?'–':`${v>=0?'+':''}${v}`;
  const fmtDepth=v=>v==null?'–':v;
  const cls=(v)=>v==null?'':v>=0?'pos':'neg';
  const tempNow = s.temperatur_nå_c ?? 0;
  document.getElementById('sum-grid').innerHTML=`
    <div class="sb ${cls(s.endring_neste_time_cm)}"><div class="v">${fmtDelta(s.endring_neste_time_cm)} cm</div><div class="l">Endring neste time</div><div class="m">Snødybde: ${fmtDepth(s.snø_neste_time_cm)} cm</div></div>
    <div class="sb ${cls(s.endring_neste_3t_cm)}"><div class="v">${fmtDelta(s.endring_neste_3t_cm)} cm</div><div class="l">Endring neste 3 timer</div><div class="m">Snødybde: ${fmtDepth(s.snø_neste_3t_cm)} cm</div></div>
    <div class="sb ${cls(s.endring_neste_døgn_cm)}"><div class="v">${fmtDelta(s.endring_neste_døgn_cm)} cm</div><div class="l">Endring neste døgn</div><div class="m">Snødybde: ${fmtDepth(s.snø_neste_døgn_cm)} cm</div></div>
    <div class="sb snow"><div class="v">${fmtDepth(s.start_snødybde_cm)}</div><div class="l">Snødybde, start (cm)</div><div class="m">${(d.modell.startdybde||{}).tekst||""}</div></div>
    <div class="sb ${endring>=0?'pos':'neg'}"><div class="v">${fmtDelta(endring)}</div><div class="l">Endring (cm)</div></div>
    <div class="sb snow"><div class="v">${s.slutt_snødybde_cm==null?'–':s.slutt_snødybde_cm.toFixed(1)}</div><div class="l">Prognose slutt (cm)</div><div class="m">${d.modell&&d.modell.slutt?fmtDato(d.modell.slutt):''}</div></div>
    <div class="sb rain"><div class="v">${s.total_nedbør_mm}</div><div class="l">Nedbør 48t (mm)</div></div>
    <div class="sb snow"><div class="v">${s.total_ny_snø_cm.toFixed(1)}</div><div class="l">Ny snø 48t (cm)</div></div>
    <div class="sb warm"><div class="v">${s.maks_temp_c}°</div><div class="l">Maks temp</div></div>
    <div class="sb ${tempNow<=0?'cold':'warm'}"><div class="v">${tempNow>0?'+':''}${tempNow}°</div><div class="l">Temperatur nå</div></div>
    <div class="sb cold"><div class="v">${s.min_temp_c}°</div><div class="l">Min temp</div></div>
    <div class="sb neg"><div class="v">${fmtDepth(s.total_smelting_mm)}</div><div class="l">Smelting 48t (mm)</div></div>`;
}

function renderSnowChart(d){
  const iv=d.intervaller;
  const ctx=document.getElementById('chart-snow').getContext('2d');
  if(snowChart) snowChart.destroy();
  const dash={borderDash:(c)=>isWN(iv[c.p1DataIndex])?[6,4]:undefined};
  // Venstre akse skaleres etter snødybden (ikke spennet), og nullpunktet
  // legges i samme høyde på begge aksene.
  const niceCeil=v=>{if(v<=0)return 1;const st=Math.pow(10,Math.floor(Math.log10(v)));return Math.ceil(v/st*2)/2*st;};
  const sd=iv.map(x=>x.snødybde_cm??null), net=iv.map(x=>x.netto_mm??null);
  const maxSd=Math.max(0,...sd);
  const yTop=niceCeil(Math.max(maxSd*1.4,maxSd+5,5));
  const nPos=Math.max(0,...net), nNeg=Math.max(0,...net.map(v=>-v));
  const r=nPos>0?Math.min(nNeg/nPos,1):(nNeg>0?1:0);
  const y1Top=niceCeil(Math.max(nPos,r>0?nNeg/r:0,1)*1.1);
  snowChart=new Chart(ctx,{type:'line',data:{labels:iv.map(x=>fmtDH(x.start)),datasets:[
    {label:'Spenn høy',data:iv.map(x=>x.snødybde_høy_cm),borderColor:'transparent',backgroundColor:'rgba(165,216,255,.08)',fill:'+1',pointRadius:0,tension:.3,yAxisID:'y',order:2},
    {label:'Spenn lav',data:iv.map(x=>x.snødybde_lav_cm),borderColor:'transparent',backgroundColor:'transparent',fill:false,pointRadius:0,tension:.3,yAxisID:'y',order:2},
    {label:'Snødybde (cm)',data:sd,borderColor:'#e0f2ff',backgroundColor:'rgba(165,216,255,.18)',fill:{target:{value:0}},tension:.3,borderWidth:3,pointRadius:0,pointHoverRadius:5,yAxisID:'y',segment:dash,order:0},
    {label:'Netto snø/smelting (mm)',data:net,type:'bar',backgroundColor:net.map(v=>v>=0?'rgba(116,192,252,.35)':'rgba(255,107,107,.4)'),borderRadius:2,yAxisID:'y1',order:3}
  ]},options:{responsive:true,maintainAspectRatio:false,interaction:{mode:'index',intersect:false},
    plugins:{legend:{labels:{color:'#7b8db5',font:{family:'Outfit',size:11},filter:(it)=>!String(it.text).startsWith('Spenn')}},tooltip:{backgroundColor:'rgba(15,23,48,.92)',titleFont:{family:'Outfit'},bodyFont:{family:'Outfit'}}},
    scales:{x:{ticks:{color:'#7b8db5',font:{size:9,family:'Outfit'},maxRotation:45,autoSkip:true,maxTicksLimit:18},grid:{color:'rgba(100,130,200,.08)'}},
      y:{position:'left',min:-yTop*r,max:yTop,title:{display:true,text:'Snødybde (cm)',color:'#a5d8ff',font:{family:'Outfit',size:11}},ticks:{color:'#a5d8ff',font:{size:10,family:'Outfit'},callback:v=>v<0?'':v},grid:{color:(c)=>c.tick&&c.tick.value===0?'rgba(165,216,255,.25)':'rgba(100,130,200,.06)'}},
      y1:{position:'right',min:-y1Top*r,max:y1Top,title:{display:true,text:'Netto mm',color:'#7b8db5',font:{family:'Outfit',size:11}},ticks:{color:'#7b8db5',font:{size:10,family:'Outfit'},callback:(v,i)=>(i===0&&r>0)?'':v},grid:{drawOnChartArea:false}}}}});
}

function renderTempChart(d){
  const iv=d.intervaller;
  const ctx=document.getElementById('chart-tw').getContext('2d');
  if(twChart) twChart.destroy();
  twChart=new Chart(ctx,{type:'line',data:{labels:iv.map(x=>fmtDH(x.start)),datasets:[
    {label:'Temperatur (°C)',data:iv.map(x=>x.temperatur_c),borderColor:'#4dabf7',segment:{borderColor:(ctx)=>ctx.p0.parsed.y<=0&&ctx.p1.parsed.y<=0?'#4dabf7':'#ff6b6b',borderDash:(ctx)=>isWN(iv[ctx.p1DataIndex])?[6,4]:undefined},backgroundColor:'transparent',tension:.3,borderWidth:2,pointRadius:0,pointHoverRadius:4,yAxisID:'y'},
    {label:'Nedbør (mm)',data:iv.map(x=>x.nedbør_mm),type:'bar',backgroundColor:iv.map(x=>x.temperatur_c<=0?'rgba(116,192,252,.55)':'rgba(255,107,107,.5)'),borderRadius:2,yAxisID:'y1'}
  ]},options:{responsive:true,maintainAspectRatio:false,interaction:{mode:'index',intersect:false},
    plugins:{legend:{labels:{color:'#7b8db5',font:{family:'Outfit',size:11}}},tooltip:{backgroundColor:'rgba(15,23,48,.92)',titleFont:{family:'Outfit'},bodyFont:{family:'Outfit'}}},
    scales:{x:{ticks:{color:'#7b8db5',font:{size:9,family:'Outfit'},maxRotation:45,autoSkip:true,maxTicksLimit:18},grid:{color:'rgba(100,130,200,.08)'}},
      y:{position:'left',title:{display:true,text:'°C',color:'#7dd3fc',font:{family:'Outfit',size:11}},ticks:{color:'#7dd3fc',font:{size:10,family:'Outfit'}},grid:{color:'rgba(100,130,200,.06)'}},
      y1:{position:'right',title:{display:true,text:'Nedbør (mm)',color:'#74c0fc',font:{family:'Outfit',size:11}},ticks:{color:'#74c0fc',font:{size:10,family:'Outfit'}},grid:{drawOnChartArea:false},min:0}}}});
}

function renderHourly(d){
  const el=document.getElementById('hourly-scroll');
  let html='<div class="ht">';
  let prevDate='';
  for(const iv of d.intervaller){
    if(iv.timer>1) continue;
    const dt=new Date(iv.start);
    const h=dt.getHours();
    const isNight=h<7||h>=22;
    const dateStr=dt.getDate()+'. '+MONTHS[dt.getMonth()];
    let daySep='';
    if(dateStr!==prevDate){daySep=`<div class="day-sep">${DAYS[dt.getDay()]} ${dateStr}</div>`;prevDate=dateStr;}
    html+=`<div class="hc${isNight?' night':''}">
      ${daySep}
      <div class="wd">${fmtWeekdayHour(iv.start)}</div>
      <div class="wi">${iv.vær_ikon}</div>
      <div class="tp" style="color:${iv.temperatur_c<=0?'var(--cold-c)':'var(--warm-c)'}">${iv.temperatur_c>0?'+':''}${iv.temperatur_c}°</div>
      <div class="pr">${iv.nedbør_mm>0?iv.nedbør_mm+'mm':''}</div>
      <div class="sn">${iv.ny_snø_mm>0?'❄ '+(iv.ny_snø_mm/10).toFixed(1)+'cm':''}</div>
      <div class="pr">${iv.vind_ms!==null?'💨 '+iv.vind_ms+' m/s':''}</div>
      <div class="sd">${iv.snødybde_cm==null?'–':iv.snødybde_cm+'cm'}</div>
    </div>`;}
  el.innerHTML=html+'</div>';
}

function renderDaily(d){
  let html='';
  for(const dag of d.daglig){
    const dt=new Date(dag.dato+'T12:00:00');
    const dayName=DAYS[dt.getDay()]+' '+dt.getDate()+'.'+MONTHS[dt.getMonth()];
    html+=`<div class="dc${dag.kilde==='weathernext'?' wn':''}">
      <div class="dn">${dayName}${dag.kilde==='weathernext'?'<span class="src" title="Google WeatherNext">WN</span>':''}</div>
      <div class="di">${dag.vær_ikon}</div>
      <div class="dt"><span class="hi">${dag.maks_temp_c>0?'+':''}${dag.maks_temp_c}°</span> / <span class="lo">${dag.min_temp_c}°</span></div>
      <div class="dp">${dag.total_nedbør_mm>0?'💧 '+dag.total_nedbør_mm+'mm':''}</div>
      <div class="ds">${dag.total_ny_snø_mm>0?'❄ +'+(dag.total_ny_snø_mm/10).toFixed(1)+'cm':''}</div>
      <div class="dp">${dag.vind_ms_snitt!==null?'💨 '+dag.vind_ms_snitt+' m/s':''}</div>
      <div class="dd">Snø: ${dag.snødybde_slutt_cm==null?'–':dag.snødybde_slutt_cm+'cm'}</div>
    </div>`;}
  document.getElementById('daily-grid').innerHTML=html;
}

// Innebygd (iframe): skjul tilbake-lenken og meld høyden til foreldresiden
(function(){
  let embed=false;
  try{embed=new URLSearchParams(location.search).get('embed')==='1' && window.parent!==window;}catch(e){}
  if(!embed) return;
  document.body.classList.add('embed');
  document.querySelectorAll('a[href]').forEach(a=>{if(!a.target)a.target='_blank';});
  const meld=()=>{try{window.parent.postMessage({type:'snovarsel-hoyde',h:document.documentElement.scrollHeight},'*');}catch(e){}};
  try{new ResizeObserver(meld).observe(document.body);}catch(e){setInterval(meld,1000);}
  window.addEventListener('load',meld);
})();

// Last automatisk ved oppstart (?hoyde=800 i adressen forhåndsvelger høyden)
try{const h=new URLSearchParams(location.search).get('hoyde');if(h)document.getElementById('hoyde').value=h;}catch(e){}
loadStations().then(()=>load());
</script>
</body>
</html>
'''


# =========================
# SKILØYPER
# =========================
@ver.get("/skiloyper-kvamskogen")
def skiloyper_kvamskogen_index():
    return render_template("ver/loypekart_kvamskogen.html")


@ver.get("/skiloyper-kvamskogen/tiles/segments/<int:z>/<int:x>/<int:y>.pbf")
def skiloyper_kvamskogen_tile(z: int, x: int, y: int):
    url = UPSTREAM_SEGMENTS.format(z=z, x=x, y=y)
    r = _loyper_session.get(url, timeout=15)
    status = r.status_code
    if status not in (200, 204):
        return Response("Upstream error", status=status)
    resp = Response(r.content, status=status, mimetype="application/x-protobuf")
    resp.headers["Cache-Control"] = "public, max-age=60"
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "*"
    return resp


def fetch_loyper_stats(
    z: int = 13,
    radius: int = 2,
    fresh_hours: int = 12,
    cache_seconds: int = 60,
) -> dict:
    """
    Kjernelogikk for løypestatus – ingen Flask-avhengighet.
    Kan kalles direkte fra andre moduler (f.eks. kvamskogen_routes.py)
    uten å være inne i en request-kontekst.
    """
    z = max(0, min(19, z)); radius = max(0, min(6, radius))
    fresh_hours = max(1, min(72, fresh_hours)); cache_seconds = max(0, min(600, cache_seconds))

    cache_key = ("kvamskogen", z, radius, fresh_hours)
    now_ts = time.time()
    if cache_seconds > 0:
        hit = _STATS_CACHE.get(cache_key)
        if hit and hit.expires_at > now_ts:
            return hit.payload

    center_x, center_y = _latlng_to_tile(KVAM_LAT, KVAM_LNG, z)
    now_utc = datetime.now(timezone.utc)
    fresh_seconds = fresh_hours * 3600
    seen = set()
    total = active = freshly_groomed = with_last_update = missing_last_update = 0
    newest_dt_utc = newest_dt_local = newest_seg_id = newest_track_id = newest_age_seconds = None

    for dx in range(-radius, radius + 1):
        for dy in range(-radius, radius + 1):
            url = UPSTREAM_SEGMENTS.format(z=z, x=center_x+dx, y=center_y+dy)
            r = _loyper_session.get(url, timeout=15)
            if r.status_code not in (200,): continue
            try: tile = mvt_decode(r.content)
            except Exception: continue
            layer = tile.get("segments")
            if not layer: continue
            for f in layer.get("features", []):
                props = f.get("properties", {}) or {}
                if str(props.get("location_id", "")) != KVAM_LOCATION_ID: continue
                key = (props.get("id"), props.get("track_id"))
                if key in seen: continue
                seen.add(key); total += 1
                is_active = bool(props.get("is_active"))
                if is_active: active += 1
                last_dt_utc = _parse_last_update(props.get("last_update"))
                if last_dt_utc:
                    with_last_update += 1
                    if newest_dt_utc is None or last_dt_utc > newest_dt_utc:
                        newest_dt_utc = last_dt_utc
                        newest_dt_local = last_dt_utc.astimezone(OSLO)
                        newest_seg_id = props.get("id")
                        newest_track_id = props.get("track_id")
                        newest_age_seconds = (now_utc - last_dt_utc).total_seconds()
                    if is_active and not bool(props.get("open_not_groomed")):
                        if (now_utc - last_dt_utc).total_seconds() <= fresh_seconds:
                            freshly_groomed += 1
                else:
                    missing_last_update += 1

    payload = {
        "location_id": KVAM_LOCATION_ID, "fresh_hours": fresh_hours,
        "sample": {"z": z, "radius": radius, "tiles": (2*radius+1)**2},
        "counts": {"segments_total": total, "segments_active": active, "segments_freshly_groomed": freshly_groomed},
        "updates": {
            "latest_update_utc": newest_dt_utc.isoformat() if newest_dt_utc else None,
            "latest_update_local": newest_dt_local.isoformat() if newest_dt_local else None,
            "newest_segment": {"id": newest_seg_id, "track_id": newest_track_id, "age_seconds": newest_age_seconds},
            "coverage": {"with_last_update": with_last_update, "missing_last_update": missing_last_update},
        },
    }
    if cache_seconds > 0:
        _STATS_CACHE[cache_key] = _CacheEntry(expires_at=now_ts + cache_seconds, payload=payload)
    return payload


@ver.get("/skiloyper-kvamskogen/stats")
def skiloyper_kvamskogen_stats():
    z            = int(request.args.get("z", 13))
    radius       = int(request.args.get("radius", 2))
    fresh_hours  = int(request.args.get("fresh_hours", 12))
    cache_seconds = int(request.args.get("cache_seconds", 60))
    response = jsonify(fetch_loyper_stats(z, radius, fresh_hours, cache_seconds))
    # Visit Kvamskogen leser denne offentlige statistikken fra sitt eget domene.
    origin = request.headers.get("Origin")
    if origin in {
        "https://visitkvamskogen.no", "https://www.visitkvamskogen.no",
        "https://visitkvamskogen.onrender.com",
    }:
        response.headers["Access-Control-Allow-Origin"] = origin
        response.headers.add("Vary", "Origin")
    return response


# =========================
# MIN TEMP
# =========================
@ver.get("/min-temp")
def min_temp_index():
    return render_template("ver/min_temp_index.html")


@ver.get("/temp-sammenlign")
def temp_sammenlign_index():
    return render_template("ver/temp_sammenlign_index.html")


# =========================
# KLIMANORMALER
# =========================
# Datafila er statisk og bygges av scripts/bygg_vaernormaler.py. Hele kartet
# kjører i nettleseren på den ene JSON-en, så ruta gjør ingenting annet enn å
# levere HTML-et.
@ver.get("/normaler")
def normaler_index():
    return render_template(
        "ver/normaler.html",
        data_url=url_for("static", filename="data/vaernormaler.json"),
    )


@ver.get("/temp-sammenlign-kart")
def temp_sammenlign_kart():
    from datetime import date as _date_cls
    today = _date_cls.today()

    # Vis tomt valgpanel ved første sidelast (ingen parametere = ingen API-kall)
    if not request.args.get("from_month"):
        html = _comparison_initial_map(year1=today.year, year2=today.year - 1)
        return Response(html, mimetype="text/html; charset=utf-8")

    try:
        year1 = int(request.args.get("year1", today.year))
    except (TypeError, ValueError):
        year1 = today.year
    try:
        year2 = int(request.args.get("year2", today.year - 1))
    except (TypeError, ValueError):
        year2 = today.year - 1
    try:
        from_month = int(request.args.get("from_month", 1))
    except (TypeError, ValueError):
        from_month = 1
    try:
        to_month = int(request.args.get("to_month", 5))
    except (TypeError, ValueError):
        to_month = 5

    html = build_temp_comparison_map_html(
        county=request.args.get("county") or "ALL",
        from_month=from_month,
        to_month=to_month,
        year1=year1,
        year2=year2,
        timeout=30,
        qualities="0,1,2,3,4",
    )
    return Response(html, mimetype="text/html; charset=utf-8")


@ver.get("/min-temp-kart")
def min_temp_map():
    try:
        top_n = int(request.args.get("top", 0))
    except (TypeError, ValueError):
        top_n = 0
    html = build_min_temp_map_html(
        county=request.args.get("county") or "ALL",
        temp=request.args.get("temp", "mean"),
        period=request.args.get("period", "last"),
        date_str=request.args.get("date"),
        month_str=request.args.get("month"),
        year_str=request.args.get("year"),
        top_n=top_n,
        timeout=20, batch_size=80, limit=1000, qualities="0,1,2,3,4",
    )
    return Response(html, mimetype="text/html; charset=utf-8")


# =========================
# SNØ
# =========================
@ver.route("/sno")
def sno_index() -> str:
    today_str = datetime.now(OSLO).date().isoformat()
    snow_tools = render_template("ver/sno_varsel.html", sites=_finn_snøstasjoner(limit=5000))
    default_bbox = "57.0,4.0,62.5,12.5"
    default_z = "5"; default_clat = "60.5"; default_clon = "8.5"
    return f"""<!doctype html>
<html lang="no"><head><meta charset="utf-8"/><title>Snø i Norge</title>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<style>
:root{{--bg:#f5f7fb;--card:#fff;--ink:#0f172a;--muted:#475569;--border:#e2e8f0;--shadow:0 18px 45px rgba(15,23,42,.10);--blue:#2563eb;--blue2:#1d4ed8;--pill:#eef2ff;}}
body{{margin:0;font-family:system-ui,sans-serif;background:var(--bg);color:var(--ink);}}
.page{{max-width:1240px;margin:28px auto;padding:0 16px 28px;}}
.card{{background:var(--card);border-radius:18px;padding:16px 18px;box-shadow:var(--shadow);border:1px solid rgba(226,232,240,.8);margin-bottom:14px;}}
.hdr{{display:flex;gap:12px;align-items:flex-start;justify-content:space-between;flex-wrap:wrap;}}
h1{{margin:0;font-size:22px;}} .sub{{margin:6px 0 0;color:var(--muted);font-size:13px;}}
.controls{{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-top:12px;}}
.field{{display:flex;flex-direction:column;gap:6px;min-width:180px;}}
.field label{{font-size:12px;color:var(--muted);font-weight:700;}}
select,input[type="date"]{{padding:9px 10px;border-radius:12px;border:1px solid var(--border);background:white;outline:none;font-size:14px;}}
.seg{{display:flex;gap:6px;padding:6px;border:1px solid var(--border);border-radius:14px;background:#fff;}}
.seg button{{border:none;border-radius:12px;padding:8px 12px;font-weight:800;cursor:pointer;background:transparent;color:var(--muted);}}
.seg button.active{{background:var(--pill);color:var(--blue2);}}
.actions{{display:flex;gap:10px;align-items:center;margin-left:auto;}}
.btn{{padding:10px 14px;border-radius:999px;border:none;background:var(--blue);color:white;font-weight:900;cursor:pointer;}}
.ghost{{padding:10px 14px;border-radius:999px;border:1px solid var(--border);background:white;color:var(--ink);font-weight:900;cursor:pointer;}}
.toggle{{display:flex;align-items:center;gap:10px;padding:10px 12px;border-radius:14px;border:1px solid var(--border);background:#fff;}}
.toggle .tlabel{{font-weight:900;}}
.switch{{position:relative;width:44px;height:26px;background:#e2e8f0;border-radius:999px;cursor:pointer;flex:0 0 auto;}}
.switch::after{{content:"";position:absolute;top:3px;left:3px;width:20px;height:20px;background:white;border-radius:999px;box-shadow:0 8px 16px rgba(15,23,42,.15);transition:transform .18s ease;}}
.switch.on{{background:rgba(22,163,74,.25);}} .switch.on::after{{transform:translateX(18px);background:#16a34a;}}
.panel{{margin-top:10px;padding:12px;border-radius:16px;border:1px solid var(--border);display:none;}}
.panel.show{{display:block;}} .panel .row{{display:flex;gap:10px;align-items:flex-end;flex-wrap:wrap;}}
.hint{{font-size:12px;color:var(--muted);margin:8px 0 0;}}
#map-frame{{width:100%;height:80vh;border:none;border-radius:18px;background:#e5e7eb;box-shadow:var(--shadow);}}
</style></head><body>
<div class="page">
  {snow_tools}
  <div class="card" id="measured" hidden>
    <div class="hdr">
      <div><p class="sub">Siste målte snødybde i cm. Velg en stasjon på kartet for å se snøvarslet der.</p></div>
      <div class="actions">
        <div class="seg"><button type="button" id="tab-latest" class="active">Siste måling</button><button type="button" id="tab-day">Dato</button></div>
        <button type="button" id="btn-reset" class="ghost">Vis hele regionen</button>
        <button type="button" id="btn-go" class="btn">Vis</button>
      </div>
    </div>
    <div class="controls">
      <div class="field"><label>Region</label>
        <select id="region-select"><option value="south" selected>Sør</option><option value="mid">Midt</option><option value="north">Nord</option><option value="all">Hele landet</option></select>
      </div>
      <div class="field"><label>Måledato</label><input type="date" id="date-input" value="{today_str}" max="{today_str}"></div>
      <div class="toggle"><div class="switch" id="change-switch" role="switch" aria-checked="false" tabindex="0"></div>
        <div><div class="tlabel">Endring</div><div style="font-size:12px;color:var(--muted);font-weight:700;">Forskjell fra tidligere måling</div></div>
      </div>
    </div>
    <div class="panel" id="change-panel">
      <div class="row">
        <div class="field"><label>Sammenlign med</label>
          <select id="since-select"><option value="døgn" selected>Siste døgn</option><option value="3døgn">Siste 3 døgn</option><option value="year">I år</option><option value="date">Valgt dato</option></select>
        </div>
        <div class="field" id="since-date-field" style="display:none;"><label>Siden dato</label><input type="date" id="since-date" value="{today_str}" max="{today_str}"></div>
      </div>
      <p class="hint">Tips: Endring beregnes kun for stasjoner i nåværende utsnitt.</p>
    </div>
  </div>
  <iframe title="Kart over målt snødybde" id="map-frame" hidden data-src="/ver/snomengde-kart?mode=latest&region=south&bbox={default_bbox}&z={default_z}&clat={default_clat}&clon={default_clon}" loading="lazy"></iframe>
</div>
<script>
const STORE_KEY="snow_view_v2";
const frame=document.getElementById("map-frame");
const tabLatest=document.getElementById("tab-latest"),tabDay=document.getElementById("tab-day");
const regionSelect=document.getElementById("region-select"),dateInput=document.getElementById("date-input");
const changeSwitch=document.getElementById("change-switch"),changePanel=document.getElementById("change-panel");
const sinceSelect=document.getElementById("since-select"),sinceDateField=document.getElementById("since-date-field"),sinceDate=document.getElementById("since-date");
let mode="latest",changeOn=false;
const RDEFS={{south:{{bbox:"57.0,4.0,62.5,12.5",z:"5",clat:"60.5",clon:"8.5"}},mid:{{bbox:"62.0,4.0,66.7,16.5",z:"5",clat:"64.5",clon:"10.5"}},north:{{bbox:"66.3,10.0,71.5,31.5",z:"4",clat:"68.8",clon:"19.0"}},all:{{bbox:"57.0,4.0,71.5,31.5",z:"4",clat:"64.0",clon:"14.0"}}}};
function readSaved(){{try{{const r=sessionStorage.getItem(STORE_KEY);return r?JSON.parse(r):null;}}catch(e){{return null;}}}}
function saveFU(){{try{{const u=new URL(frame.contentWindow.location.href);const b=u.searchParams.get("bbox");if(!b)return;sessionStorage.setItem(STORE_KEY,JSON.stringify({{bbox:b,z:u.searchParams.get("z")||"",clat:u.searchParams.get("clat")||"",clon:u.searchParams.get("clon")||""}}));}}catch(e){{}}}}
frame.addEventListener("load",saveFU);
function setMode(m){{mode=m;tabLatest.classList.toggle("active",m==="latest");tabDay.classList.toggle("active",m==="day");dateInput.disabled=m!=="day";dateInput.style.opacity=m==="day"?"1":"0.55";}}
function setChange(on){{changeOn=on;changeSwitch.classList.toggle("on",on);changeSwitch.setAttribute("aria-checked",on?"true":"false");changePanel.classList.toggle("show",on);}}
sinceSelect.addEventListener("change",()=>{{sinceDateField.style.display=sinceSelect.value==="date"?"block":"none";}});
function buildUrl(reset=false){{
  const reg=regionSelect.value||"south",d=dateInput.value||"{today_str}";
  const qs=new URLSearchParams();qs.set("region",reg);
  if(changeOn){{qs.set("mode","latest");qs.set("change","1");qs.set("since",sinceSelect.value==="date"?(sinceDate.value||"{today_str}"):sinceSelect.value);}}
  else{{qs.set("mode",mode);if(mode==="day")qs.set("date",d);}}
  const def=RDEFS[reg]||RDEFS.south;
  if(reset){{qs.set("bbox",def.bbox);qs.set("z",def.z);qs.set("clat",def.clat);qs.set("clon",def.clon);}}
  else{{const s=readSaved();if(s){{if(s.bbox)qs.set("bbox",s.bbox);if(s.z)qs.set("z",s.z);if(s.clat)qs.set("clat",s.clat);if(s.clon)qs.set("clon",s.clon);}}else{{qs.set("bbox",def.bbox);qs.set("z",def.z);qs.set("clat",def.clat);qs.set("clon",def.clon);}}}}
  return "/ver/snomengde-kart?"+qs.toString();
}}
function go(r=false){{frame.src=buildUrl(r);}}
tabLatest.addEventListener("click",()=>{{setMode("latest");go();}});
tabDay.addEventListener("click",()=>{{setMode("day");go();}});
document.getElementById("btn-go").addEventListener("click",()=>go());
document.getElementById("btn-reset").addEventListener("click",()=>{{try{{sessionStorage.removeItem(STORE_KEY);}}catch(e){{}}go(true);}});
regionSelect.addEventListener("change",()=>{{try{{sessionStorage.removeItem(STORE_KEY);}}catch(e){{}}go(true);}});
changeSwitch.addEventListener("click",()=>{{setChange(!changeOn);go();}});
changeSwitch.addEventListener("keydown",(e)=>{{if(e.key==="Enter"||e.key===" "){{e.preventDefault();setChange(!changeOn);go();}}}});
setMode("latest");setChange(false);
</script></body></html>"""


@ver.route("/snomengde-kart")
def snomengde_kart():
    mode = request.args.get("mode", "latest")
    if mode not in {"latest", "day"}: mode = "latest"
    html = build_snow_map_html(
        date_str=request.args.get("date"), mode=mode,
        bbox=request.args.get("bbox"), region=request.args.get("region"),
        z=request.args.get("z"), clat=request.args.get("clat"), clon=request.args.get("clon"),
        show_heatmap=True,
        change=(request.args.get("change","") or "").strip().lower() in {"1","true","yes","on"},
        since=request.args.get("since") or "",
        timeout=20, qualities="0,1,2,3,4", window_days=2,
    )
    return Response(html, mimetype="text/html; charset=utf-8")


# =========================
# NEDBØR
# =========================
@ver.route("/nedbor")
def nedbor_index():
    from precip_map import NORWAY_COUNTIES
    return render_template("ver/nedbor.html", counties=NORWAY_COUNTIES,
                           today=datetime.now(OSLO).date().isoformat())


@ver.route("/nedbor-data")
def nedbor_data():
    from precip_map import NORWAY_COUNTIES
    from scripts.precip_view import county_data
    county = request.args.get("county")
    mode = request.args.get("mode", "last24h")
    if county not in NORWAY_COUNTIES or mode not in {"day","mtd","ytd","last24h","next24h","next48h","next7d"}:
        return jsonify(error="Ugyldig valg"), 400
    today = datetime.now(OSLO).date()
    try:
        day = _date.fromisoformat(request.args.get("date") or today.isoformat()) if mode in {"day","mtd","ytd"} else today
        if day > today:
            return jsonify(error="Velg en tidligere dato"), 400
        return jsonify(county_data(county, mode, day, int(time.time() // 900)))
    except ValueError:
        return jsonify(error="Ugyldig dato eller måling"), 400
    except (requests.RequestException, RuntimeError):
        current_app.logger.exception("Nedbør for %s", county)
        return jsonify(error="Kunne ikke hente nedbør"), 502


@ver.route("/nedbor-kurve")
def nedbor_kurve():
    today = datetime.now(OSLO).date()
    from precip_map import NORWAY_COUNTIES
    st = load_station_db()
    valid = st.county.str.casefold().isin([c.casefold() for c in NORWAY_COUNTIES])
    requested = request.args.get("ids", "").split(",")[:6]
    precip = st.has_precip.fillna(False)
    if precip.any():
        valid &= precip | st.baseId.isin(requested)
    st = st.loc[valid].dropna(subset=["lat","lon","baseId","name"]).drop_duplicates("baseId")
    catalog = [[str(s.baseId), str(s.name), str(s.county), float(s.lat), float(s.lon)]
               for s in st.itertuples()]
    return render_template("ver/solskinn_kurve.html", rain=True, catalog=catalog, today=today.isoformat(),
                           start=today.replace(month=1, day=1).isoformat())


@lru_cache(maxsize=64)
def _rain_days(year, ids, slot):
    from scripts.precip_view import observed
    from precip_map import NORWAY_COUNTIES
    st = load_station_db()
    st = st[st.baseId.isin(ids) & st.county.str.casefold().isin([c.casefold() for c in NORWAY_COUNTIES])]
    if st.empty:
        return []
    start, end = _date(year,1,1), _date(year+1,1,1)
    obs = observed(st, start, end)
    # Several road stations publish hourly totals only. Require 24 distinct
    # hourly sums for each UTC day, with timestamps at the end of the hour.
    missing = st if obs.empty else st[~st.baseId.isin(obs.baseId)]
    if not missing.empty:
        offset = pd.Timedelta(hours=1)
        try:
            hourly = observed(missing, pd.Timestamp(start, tz="UTC") + offset,
                              pd.Timestamp(end, tz="UTC") + offset, hourly=True)
        except (requests.RequestException, RuntimeError):
            current_app.logger.exception("Mangler timesdata for nedbør")
            hourly = pd.DataFrame()
        if not hourly.empty:
            hourly["period"] = (hourly.period - offset).dt.floor("D")
            daily = hourly.groupby(["baseId", "period"]).value.agg(["sum", "size"]).reset_index()
            daily = daily.loc[daily["size"] == 24].rename(columns={"sum": "value"})
            obs = pd.concat([obs, daily[["baseId","period","value"]]], ignore_index=True)
    if obs.empty:
        return []
    names = dict(zip(st.baseId, st.name))
    return [{"id": sid, "name": str(names.get(sid, sid)),
             "days": dict(zip(g.period.dt.strftime("%Y-%m-%d"), g.value.astype(float)))}
            for sid, g in obs.groupby("baseId")]


@ver.route("/nedbor-dogn/<int:year>")
def nedbor_dogn(year):
    ids = tuple(sorted(set(request.args.get("ids", "").split(","))))
    if not 1 <= year <= datetime.now(OSLO).year or not 1 <= len(ids) <= 6:
        return jsonify(error="Ugyldig periode eller utvalg"), 400
    return jsonify(_rain_days(year, ids, int(time.time() // 1800)))


@ver.route("/nedbor-kart")
def nedbor_kart() -> Response:
    mode = request.args.get("mode", "last24h")
    if mode not in {"last24h", "day", "mtd", "ytd", "next24h", "next48h", "next7d"}: mode = "last24h"
    rank = request.args.get("rank", "max")
    if rank not in {"max", "min"}: rank = "max"
    return Response(build_precip_county_map_html(
        county=request.args.get("county") or None, mode=mode,
        date_str=request.args.get("date"), top_n=request.args.get("top", "50"), rank=rank,
        timeout=20, batch_size=80, limit=1000, qualities="0,1,2,3,4",
        # Varmekartet viste tetthet av stasjoner, ikke nedbør. Kan slås på med ?heat=1.
        show_heatmap=(request.args.get("heat", "") or "").strip().lower() in {"1", "true", "ja", "on"},
    ), mimetype="text/html; charset=utf-8")


# =========================
# SOLSKINN
# =========================
@lru_cache(maxsize=64)
def _sun_reference(sid):
    from sunshine_map import ELEMENT_SUN_DAILY, _env_auth, fetch_observations_interval

    with requests.Session() as session:
        df = fetch_observations_interval(
            session, auth=_env_auth(), sources=[sid],
            referencetime="1991-01-01/2021-01-01", elements=ELEMENT_SUN_DAILY,
            timeout=20, batch_size=1, limit=10000,
        )
    if df.empty:
        return {}
    df = df.loc[df.value.between(0, 24) & df.referenceTime.dt.year.between(1991, 2020)].copy()
    df["date"] = df.referenceTime.dt.strftime("%Y-%m-%d")
    df = df.sort_values(["qualityCode", "sourceId"]).drop_duplicates("date")
    summary = df.groupby(df.date.str[5:]).value.agg(["count", "mean"])
    return {md: round(row["mean"], 5) for md, row in summary.iterrows() if row["count"] >= 20}


@ver.route("/solskinn-normal/<sid>")
def solskinn_normal(sid):
    st = load_station_db()
    if not ((st.baseId == sid) & (st.has_sun == True)).any():
        return jsonify(error="Ukjent stasjon"), 404
    try:
        return jsonify(_sun_reference(sid))
    except (requests.RequestException, RuntimeError):
        current_app.logger.exception("Solhistorikk for %s", sid)
        return jsonify(error="Kunne ikke hente historikk"), 502


@ver.route("/solskinn-kurve")
def solskinn_kurve():
    today = datetime.now(OSLO).date()
    return render_template("ver/solskinn_kurve.html", today=today.isoformat(),
                           start=today.replace(month=1, day=1).isoformat())


@lru_cache(maxsize=16)
def _sun_daily(year, cache_slot):
    from sunshine_map import ELEMENT_SUN_DAILY, _env_auth, fetch_observations_interval

    stations = load_station_db()
    stations = stations.loc[stations["has_sun"] == True].dropna(subset=["baseId"])
    names = {str(row.baseId): str(row.name) if pd.notna(row.name) else str(row.baseId)
             for row in stations.itertuples()}
    with requests.Session() as session:
        df = fetch_observations_interval(
            session, auth=_env_auth(), sources=list(names),
            referencetime=f"{year:04d}-01-01/{year + 1:04d}-01-01",
            elements=ELEMENT_SUN_DAILY, timeout=15, batch_size=25, limit=10000,
        )
    if df.empty:
        return []
    df = df.loc[df["value"].between(0, 24) &
                (df["referenceTime"].dt.year == year)].copy()
    df["station"] = df["sourceId"].str.split(":").str[0]
    df["date"] = df["referenceTime"].dt.strftime("%Y-%m-%d")
    # One observation per site and day, even with parallel sensor series.
    df = df.sort_values(["qualityCode", "sourceId"]).drop_duplicates(["station", "date"])
    return [{"id": sid, "name": names.get(sid, sid),
             "days": dict(zip(group["date"], group["value"].astype(float)))}
            for sid, group in df.groupby("station")]


@ver.route("/solskinn-dogn/<int:year>")
def solskinn_dogn(year):
    if not 1 <= year <= datetime.now(OSLO).year:
        return jsonify(error="Ugyldig år"), 400
    try:
        return jsonify(_sun_daily(year, int(time.time() // 1800)))
    except (requests.RequestException, RuntimeError):
        current_app.logger.exception("Kunne ikke hente soltimer for %s", year)
        return jsonify(error="Kunne ikke hente soltimer fra Frost."), 502


@ver.route("/solskinn")
def solskinn_index() -> str:
    today_str = datetime.now(OSLO).date().isoformat()
    return f"""<!doctype html>
<html lang="no"><head><meta charset="utf-8"/><title>Solskinn i Norge</title>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<style>
body{{margin:0;font-family:system-ui,sans-serif;background:#f5f7fb;}}
.page{{max-width:1200px;margin:32px auto;padding:0 16px 32px;}}
.card{{background:white;border-radius:16px;padding:18px 22px;box-shadow:0 18px 45px rgba(15,23,42,.08);margin-bottom:16px;}}
.card h1{{margin:0 0 8px;}}
.controls{{display:flex;flex-wrap:wrap;gap:10px;margin-top:10px;align-items:center;}}
.controls input,.controls select{{padding:6px 10px;border-radius:10px;border:1px solid #d1d5db;}}
.controls button{{padding:7px 14px;border-radius:999px;border:none;background:#2563eb;color:white;cursor:pointer;}}
#map-frame{{width:100%;height:clamp(600px,76vh,880px);display:block;border:none;border-radius:16px;box-shadow:0 18px 45px rgba(15,23,42,.10);background:#e5e7eb;}}
@media(max-width:800px){{.page{{margin:8px auto;padding:0 6px 12px}}.card{{padding:12px;margin-bottom:8px}}.card h1{{font-size:23px}}#map-frame{{height:clamp(730px,100svh,940px)}}}}
</style></head><body>
<div class="page">
  <div class="card">
    <div style="display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;margin-bottom:10px">
      <h1>Solskinn i Norge</h1>
      <a href="solskinn-kurve" style="background:#fff1ca;color:#733e03;border-radius:12px;padding:10px 16px;text-decoration:none;font-weight:650">☀ Akkumulerte soltimer ↗</a>
    </div>
    <p style="margin:0;color:#475569;">Velg en stasjon i listen for å zoome inn på kartet.</p>
    <form id="controls-form" class="controls">
      <label for="date-input">Dato:</label><input type="date" id="date-input" value="{today_str}" max="{today_str}">
      <label for="mode-select">Periode:</label>
      <select id="mode-select"><option value="last24h" selected>I går</option><option value="day">Kalenderdøgn</option><option value="mtd">Hittil i måneden</option><option value="ytd">Hittil i året</option><option disabled>── Prognose (Yr) ──</option><option value="next24h">Neste 24 timer</option><option value="next48h">Neste 48 timer</option><option value="next7d">Neste 7 dager</option></select>
      <button type="submit">Oppdater</button><span role="status" id="status"></span>
    </form>
  </div>
  <iframe title="Solkart og rangering av stasjoner" id="map-frame" src="/ver/solskinn-kart?mode=last24h" loading="lazy"></iframe>
</div>
<script>

const frame=document.getElementById("map-frame");
const dateInput=document.getElementById("date-input"),modeSelect=document.getElementById("mode-select");
function updateMap(){{
  const qs=new URLSearchParams({{mode:modeSelect.value}});
  if(!dateInput.hidden) qs.set("date",dateInput.value||"{today_str}");
  document.getElementById("status").textContent="Henter soltimer …";
  frame.src="/ver/solskinn-kart?"+qs.toString();
}}
frame.addEventListener("load",()=>{{document.getElementById("status").textContent="";}});
document.getElementById("controls-form").addEventListener("submit",e=>{{e.preventDefault();updateMap();}});
const FORECAST_MODES=new Set(["next24h","next48h","next7d"]);
function toggleDateInput(){{const isFc=FORECAST_MODES.has(modeSelect.value)||modeSelect.value==="last24h";dateInput.hidden=isFc;dateInput.previousElementSibling.style.display=isFc?"none":"";}}
modeSelect.addEventListener("change",()=>{{toggleDateInput();updateMap();}});
toggleDateInput();
</script></body></html>"""


@ver.route("/solskinn-kart")
def solskinn_kart() -> str:
    mode = request.args.get("mode", "last24h")
    if mode not in {"last24h", "day", "mtd", "ytd", "next24h", "next48h", "next7d"}: mode = "last24h"
    return build_sunshine_map_html(
        date_str=request.args.get("date"), mode=mode,
        bbox=request.args.get("bbox"),
        z=request.args.get("z"), clat=request.args.get("clat"), clon=request.args.get("clon"),
        show_heatmap=False,
    )


# =========================
# VIND
# =========================
@ver.route("/vind")
def vind_index() -> str:
    today_str = _date.today().isoformat()
    return f"""<!doctype html>
<html lang="no"><head><meta charset="utf-8"/><title>Vind i Norge</title>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<style>
body{{margin:0;font-family:system-ui,sans-serif;background:#f5f7fb;}}
.page{{max-width:1200px;margin:32px auto;padding:0 16px 32px;}}
.card{{background:white;border-radius:16px;padding:18px 22px;box-shadow:0 18px 45px rgba(15,23,42,.08);margin-bottom:16px;}}
.card h1{{margin:0 0 8px;}}
.controls{{display:flex;flex-wrap:wrap;gap:10px;margin-top:10px;align-items:center;}}
.controls input,.controls select{{padding:6px 10px;border-radius:10px;border:1px solid #d1d5db;}}
.controls button{{padding:7px 14px;border-radius:999px;border:none;background:#2563eb;color:white;cursor:pointer;}}
#map-frame{{width:100%;height:80vh;border:none;border-radius:16px;box-shadow:0 18px 45px rgba(15,23,42,.10);background:#e5e7eb;}}
</style></head><body>
<div class="page">
  <div class="card">
    <h1>Vind i Norge</h1>
    <p style="margin:0;color:#475569;">Velg observerte vinddata (Frost) eller forventet vind neste 24 timer (Yr).</p>
    <form id="controls-form" class="controls">
      <label>Dato:</label><input type="date" id="date-input" value="{today_str}" max="{today_str}">
      <label>Kilde:</label>
      <select id="mode-select">
        <option value="observed" selected>Observerte data</option>
        <option value="forecast">Forventet vind</option>
      </select>
      <label>Region:</label>
      <select id="region-select">
        <option value="all" selected>Hele landet</option>
        <option value="south">Sør</option>
        <option value="mid">Midt</option>
        <option value="north">Nord</option>
      </select>
      <label>Periode:</label>
      <select id="period-select">
        <option value="hour" selected>Per time (siste 24t)</option>
        <option value="day">Per dag</option>
        <option value="month">Per måned</option>
      </select>
      <label>Værmelding:</label>
      <select id="forecast-hours">
        <option value="24" selected>I dag / neste 24t</option>
        <option value="72">Neste 3 døgn</option>
        <option value="168">Neste uke</option>
      </select>
      <label>Måling:</label>
      <select id="metric-select">
        <option value="avg">Gjennomsnittsvind</option>
        <option value="gust" selected>Maks vindkast</option>
      </select>
      <button type="submit">Vis</button>
      <button type="button" id="btn-reset">Reset kart</button>
    </form>
  </div>

  <details style="margin-top:12px;border:0.5px solid var(--color-border-tertiary,#e5e7eb);border-radius:8px;padding:8px 12px;">
    <summary style="cursor:pointer;font-size:13px;font-weight:500;color:var(--color-text-secondary,#6b7280);user-select:none;">
      &#128168; Hva betyr vindstyrken? (Beaufort-skalaen)
    </summary>
    <table style="width:100%;border-collapse:collapse;font-size:12px;margin-top:8px;">
      <thead><tr style="border-bottom:1px solid var(--color-border-tertiary,#e5e7eb);">
        <th style="text-align:left;padding:4px 6px;font-weight:500;color:var(--color-text-secondary,#6b7280);">Bf</th>
        <th style="text-align:left;padding:4px 6px;font-weight:500;color:var(--color-text-secondary,#6b7280);">m/s</th>
        <th style="text-align:left;padding:4px 6px;font-weight:500;color:var(--color-text-secondary,#6b7280);">Betegnelse</th>
        <th style="text-align:left;padding:4px 6px;font-weight:500;color:var(--color-text-secondary,#6b7280);display:none" class="bf-desc">Beskrivelse</th>
      </tr></thead>
      <tbody>
        <tr><td style="padding:3px 6px;color:#888">0</td><td style="padding:3px 6px;font-family:monospace">0–0.2</td><td style="padding:3px 6px">Stille</td></tr>
        <tr><td style="padding:3px 6px;color:#639922">1–3</td><td style="padding:3px 6px;font-family:monospace">0.3–5.4</td><td style="padding:3px 6px">Svak vind</td></tr>
        <tr><td style="padding:3px 6px;color:#639922">4</td><td style="padding:3px 6px;font-family:monospace">5.5–7.9</td><td style="padding:3px 6px">Laber bris</td></tr>
        <tr style="background:var(--color-background-secondary,#f9fafb)"><td style="padding:3px 6px;color:#BA7517">5</td><td style="padding:3px 6px;font-family:monospace">8–10.7</td><td style="padding:3px 6px">Frisk bris &#8212; sm&#229;tr&#230;r svaier</td></tr>
        <tr><td style="padding:3px 6px;color:#EF9F27">6</td><td style="padding:3px 6px;font-family:monospace">10.8–13.8</td><td style="padding:3px 6px">Liten kuling &#8212; store greiner beveger seg</td></tr>
        <tr style="background:var(--color-background-secondary,#f9fafb)"><td style="padding:3px 6px;color:#D85A30">7</td><td style="padding:3px 6px;font-family:monospace">13.9–17.1</td><td style="padding:3px 6px">Stiv kuling &#8212; tungt &#229; g&#229; mot vinden</td></tr>
        <tr><td style="padding:3px 6px;color:#993C1D">8</td><td style="padding:3px 6px;font-family:monospace">17.2–20.7</td><td style="padding:3px 6px">Sterk kuling &#8212; nesten umulig &#229; g&#229; mot vinden</td></tr>
        <tr style="background:var(--color-background-secondary,#f9fafb)"><td style="padding:3px 6px;color:#A32D2D">9</td><td style="padding:3px 6px;font-family:monospace">20.8–24.4</td><td style="padding:3px 6px">Liten storm &#8212; takstein kan l&#248;sne</td></tr>
        <tr><td style="padding:3px 6px;color:#791F1F">10</td><td style="padding:3px 6px;font-family:monospace">24.5–28.4</td><td style="padding:3px 6px">Full storm &#8212; tr&#230;r rykkes opp</td></tr>
        <tr style="background:var(--color-background-secondary,#f9fafb)"><td style="padding:3px 6px;color:#501313">11</td><td style="padding:3px 6px;font-family:monospace">28.5–32.6</td><td style="padding:3px 6px">Sterk storm &#8212; store &#248;deleggelser</td></tr>
        <tr><td style="padding:3px 6px;font-weight:500;color:#2C2C2A">12</td><td style="padding:3px 6px;font-family:monospace">32.7+</td><td style="padding:3px 6px;font-weight:500">Orkan &#8212; katastrofeskader</td></tr>
      </tbody>
    </table>
    <p style="font-size:11px;color:var(--color-text-secondary,#6b7280);margin-top:6px;">
      Kast er typisk 30&#8211;50% h&#248;yere enn middelvindhastigheten.
    </p>
  </details>
  <div style="position:relative;">
    <div style="padding:4px 0 6px;color:#64748b;font-size:12px;">
    💡 Klikk på en stasjon for time-for-time vær- og vinddata
  </div>
  <div id="map-loader" style="position:absolute;inset:0;z-index:10;background:rgba(15,23,42,0.85);display:flex;flex-direction:column;align-items:center;justify-content:center;border-radius:12px;min-height:400px;">
      <div style="width:48px;height:48px;border:5px solid #334155;border-top-color:#93c5fd;border-radius:50%;animation:spin 0.9s linear infinite;"></div>
      <div id="loader-text" style="color:#93c5fd;margin-top:16px;font-size:14px;font-family:system-ui;">Henter vinddata...</div>
    </div>
    <iframe id="map-frame" src="/ver/vind-kart?mode=observed&period=hour&metric=gust" height="700" style="width:100%;border:none;border-radius:12px;" onload="document.getElementById('map-loader').style.display='none';"></iframe>
  </div>
  <style>@keyframes spin{{from{{transform:rotate(0deg)}}to{{transform:rotate(360deg)}}}}</style>
</div>
<script>
const STORE_KEY="wind_view_v1";
const frame=document.getElementById("map-frame");
const dateInput=document.getElementById("date-input");
const modeSelect=document.getElementById("mode-select");
const regionSelect=document.getElementById("region-select");
const periodSelect=document.getElementById("period-select");
const forecastHoursSelect=document.getElementById("forecast-hours");
const metricSelect=document.getElementById("metric-select");
function readSaved(){{try{{const r=sessionStorage.getItem(STORE_KEY);return r?JSON.parse(r):null;}}catch(e){{return null;}}}}
function saveFU(){{try{{const u=new URL(frame.contentWindow.location.href);const b=u.searchParams.get("bbox");if(!b)return;sessionStorage.setItem(STORE_KEY,JSON.stringify({{bbox:b,z:u.searchParams.get("z")||"",clat:u.searchParams.get("clat")||"",clon:u.searchParams.get("clon")||""}}));}}catch(e){{}}}}
function showLoader(){{
  var el=document.getElementById('map-loader');
  var txt=document.getElementById('loader-text');
  if(el) el.style.display='flex';
  if(txt) txt.textContent='Henter vinddata...';
}}
function buildUrl(){{
  const qs=new URLSearchParams();
  qs.set("mode",modeSelect.value||"observed");
  qs.set("region",regionSelect.value||"all");
  qs.set("period",periodSelect.value||"hour");
  qs.set("forecast_hours",forecastHoursSelect.value||"24");
  qs.set("metric",metricSelect.value||"avg");
  qs.set("date",dateInput.value||"{today_str}");
  const s=readSaved();
  if(s){{if(s.bbox)qs.set("bbox",s.bbox);if(s.z)qs.set("z",s.z);if(s.clat)qs.set("clat",s.clat);if(s.clon)qs.set("clon",s.clon);}}
  return "/ver/vind-kart?"+qs.toString();
}}
frame.addEventListener("load",saveFU);
modeSelect.addEventListener("change",()=>{{
  const fc = modeSelect.value === "forecast";
  periodSelect.disabled = fc;
  forecastHoursSelect.disabled = !fc;

  showLoader(); frame.src=buildUrl();
}});
regionSelect.addEventListener("change",()=>{{try{{sessionStorage.removeItem(STORE_KEY);}}catch(e){{}}frame.src=buildUrl();}});
periodSelect.addEventListener("change",()=>{{showLoader();frame.src=buildUrl();}});
forecastHoursSelect.addEventListener("change",()=>{{showLoader();frame.src=buildUrl();}});
metricSelect.addEventListener("change",()=>{{showLoader();frame.src=buildUrl();}});
document.getElementById("controls-form").addEventListener("submit",e=>{{e.preventDefault();showLoader();frame.src=buildUrl();}});
document.getElementById("btn-reset").addEventListener("click",()=>{{try{{sessionStorage.removeItem(STORE_KEY);}}catch(e){{}}frame.src="/ver/vind-kart?mode="+(modeSelect.value||"observed")+"&region="+(regionSelect.value||"all")+"&period="+(periodSelect.value||"hour")+"&forecast_hours="+(forecastHoursSelect.value||"24")+"&metric="+(metricSelect.value||"avg")+"&date="+(dateInput.value||"{today_str}");}});
periodSelect.disabled = false; forecastHoursSelect.disabled = true;
</script></body></html>"""




# ── /ver/vind-popup ──────────────────────────────────────────────────────────
_VIND_POPUP_CACHE: dict = {}

def _vindretning_txt_vp(deg: float) -> str:
    d = ['N','NØ','Ø','SØ','S','SV','V','NV']
    return d[int((deg + 22.5) / 45) % 8]

def _hent_frost_timesdata(station_id: str) -> list:
    import os, requests as _req
    from datetime import datetime, timedelta, timezone
    from collections import defaultdict
    auth = (os.getenv('FROST_CLIENT_ID',''), os.getenv('FROST_CLIENT_SECRET',''))
    now  = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = now - timedelta(hours=24)
    rt = f"{start.strftime('%Y-%m-%dT%H:00:00Z')}/{now.strftime('%Y-%m-%dT%H:00:00Z')}"
    elements = 'wind_speed,max(wind_speed_of_gust PT1H),wind_from_direction,air_temperature,sum(precipitation_amount PT1H)'
    try:
        r = _req.get(
            'https://frost.met.no/observations/v0.jsonld',
            params={'sources': station_id, 'referencetime': rt, 'elements': elements, 'limit': 1000},
            auth=auth, headers={'Accept': 'application/json'}, timeout=20,
        )
        if r.status_code != 200:
            return []
    except Exception:
        return []
    by_time: dict = defaultdict(dict)
    for item in r.json().get('data', []) or []:
        t = item.get('referenceTime','')[:16]
        for obs in item.get('observations', []) or []:
            eid = obs.get('elementId','')
            val = obs.get('value')
            if val is None: continue
            if eid == 'wind_speed': by_time[t]['vind'] = round(float(val),1)
            elif eid == 'max(wind_speed_of_gust PT1H)': by_time[t]['kast'] = round(float(val),1)
            elif eid == 'wind_from_direction': by_time[t]['retning'] = _vindretning_txt_vp(float(val))
            elif eid == 'air_temperature': by_time[t]['temp'] = round(float(val),1)
            elif eid == 'sum(precipitation_amount PT1H)': by_time[t]['nedbor'] = round(float(val),1)
    rows = []
    for t in sorted(by_time.keys()):
        d = by_time[t]
        rows.append({'tid': t[11:16], 'dato': t[:10], 'vind': d.get('vind'),
                     'kast': d.get('kast'), 'retning': d.get('retning',''),
                     'retning_grader': None, 'temp': d.get('temp'), 'nedbor': d.get('nedbor', 0.0),
                     'nedbor_prob': None})
    return rows

def _hent_yr_timesdata(lat: float, lon: float, hours: int = 48) -> list:
    import requests as _req
    from datetime import datetime, timedelta, timezone
    import pandas as pd
    try:
        r = _req.get(
            'https://api.met.no/weatherapi/locationforecast/2.0/complete',
            params={'lat': f'{lat:.4f}', 'lon': f'{lon:.4f}'},
            headers={'User-Agent': 'prisanalyse.no/1.0 kontakt@prisanalyse.no'},
            timeout=20,
        )
        if r.status_code != 200:
            return []
    except Exception:
        return []
    ts = r.json()['properties']['timeseries']
    now = datetime.now(timezone.utc)
    horizon = now + timedelta(hours=hours)
    rows = []
    for it in ts:
        t = pd.to_datetime(it.get('time'), utc=True, errors='coerce')
        if pd.isna(t): continue
        t_py = t.to_pydatetime()
        if t_py < now or t_py > horizon: continue
        inst = ((it.get('data') or {}).get('instant') or {}).get('details') or {}
        n1d  = ((it.get('data') or {}).get('next_1_hours') or {}).get('details') or {}
        ws = inst.get('wind_speed')
        wg = inst.get('wind_speed_of_gust')
        wd = inst.get('wind_from_direction')
        tmp = inst.get('air_temperature')
        prec = n1d.get('precipitation_amount')
        prob = n1d.get('probability_of_precipitation')
        rows.append({
            'tid': t_py.astimezone().strftime('%H:%M'),
            'dato': t_py.astimezone().strftime('%a %d.%m'),
            'vind': round(ws,1) if ws is not None else None,
            'kast': round(wg,1) if wg is not None else None,
            'retning': _vindretning_txt_vp(wd) if wd is not None else '',
            'retning_grader': round(wd) if wd is not None else None,
            'temp': round(tmp,1) if tmp is not None else None,
            'nedbor': round(prec,1) if prec is not None else 0.0,
            'nedbor_prob': round(prob) if prob is not None else None,
        })
    return rows

def _vind_verdict(fc_rows: list, obs_rows: list) -> str:
    rows = fc_rows if fc_rows else obs_rows
    if not rows:
        return ''
    vind_vals  = [r.get('vind') or 0 for r in rows]
    kast_vals  = [r.get('kast') or 0 for r in rows]
    nedbor_sum = sum(r.get('nedbor') or 0 for r in rows)
    max_vind   = max(vind_vals) if vind_vals else 0
    max_kast   = max(kast_vals) if kast_vals else 0

    if max_kast >= 32.7 or max_vind >= 28.5:
        vind_badge = ('<span style="background:#7f1d1d;color:#fca5a5;padding:2px 8px;border-radius:4px;font-weight:700">' +
                      '&#128308; Orkan/storm</span>')
    elif max_kast >= 24.5 or max_vind >= 20.8:
        vind_badge = ('<span style="background:#7c2d12;color:#fdba74;padding:2px 8px;border-radius:4px;font-weight:700">' +
                      '&#128308; Sterk kuling</span>')
    elif max_kast >= 17.2 or max_vind >= 13.9:
        vind_badge = ('<span style="background:#713f12;color:#fde68a;padding:2px 8px;border-radius:4px;font-weight:700">' +
                      '&#128993; Kuling</span>')
    elif max_vind >= 8.0:
        vind_badge = ('<span style="background:#1c3d5a;color:#93c5fd;padding:2px 8px;border-radius:4px;font-weight:700">' +
                      '&#128994; Frisk bris</span>')
    else:
        vind_badge = ('<span style="background:#14532d;color:#86efac;padding:2px 8px;border-radius:4px;font-weight:700">' +
                      '&#128994; Svak vind</span>')

    if nedbor_sum >= 20:
        neb_badge = ('&nbsp;<span style="background:#1e3a5f;color:#60a5fa;padding:2px 8px;border-radius:4px;font-weight:700">' +
                     '&#127783; Kraftig neb&#248;r</span>')
    elif nedbor_sum >= 5:
        neb_badge = ('&nbsp;<span style="background:#1e3a5f;color:#93c5fd;padding:2px 8px;border-radius:4px;font-weight:700">' +
                     '&#127783; Moderat neb&#248;r</span>')
    else:
        neb_badge = ''

    maks_txt = f'Maks {max_vind:.0f}'
    if max_kast > max_vind:
        maks_txt += f' (kast {max_kast:.0f}) m/s'
    else:
        maks_txt += ' m/s'

    return (
        '<div style="padding:6px 12px 8px;display:flex;flex-wrap:wrap;gap:4px;align-items:center">' +
        vind_badge + neb_badge +
        f'<span style="color:#475569;font-size:10px;margin-left:6px">{maks_txt}</span>' +
        '</div>'
    )


def _build_popup_html(name: str, station_id: str, obs_rows: list, fc_rows: list, hours: int) -> str:
    # default=0 slik at tomme lister ikke gir ValueError; `or 1` hindrer divisjon på 0
    max_vind_obs = max(((r.get('vind') or 0) for r in obs_rows), default=0) or 1
    max_vind_fc  = max(((r.get('vind') or 0) for r in fc_rows), default=0) or 1

    def _vc(v, mx):
        if v is None: return '#64748b'
        ratio = v / mx
        if ratio < 0.4: return '#22c55e'
        if ratio < 0.7: return '#f59e0b'
        return '#ef4444'

    def _tc(t):
        if t is None: return '#94a3b8'
        if t < -5: return '#93c5fd'
        if t < 0:  return '#bfdbfe'
        if t < 5:  return '#fde68a'
        return '#fca5a5'

    def _make_tbody(rows, mx):
        prev_dato = ''
        tbody = ''
        for r in rows:
            dato_header = ''
            dato = r.get('dato','')
            if dato != prev_dato:
                prev_dato = dato
                dato_header = f'<tr><td colspan="6" style="background:#1e293b;color:#93c5fd;font-weight:700;padding:4px 8px;font-size:11px">{dato}</td></tr>'
            v = r.get('vind')
            k = r.get('kast')
            t = r.get('temp')
            n = r.get('nedbor') or 0
            p = r.get('nedbor_prob')
            ret = r.get('retning','')
            rdeg = r.get('retning_grader')
            pil = f'<span style="display:inline-block;transform:rotate({rdeg}deg)">&#8593;</span>' if rdeg is not None else ''
            neb = f'<span style="color:#60a5fa">{n:.1f}</span>' if n > 0 else '<span style="color:#334155">&#8212;</span>'
            if n > 0 and p: neb += f' <span style="color:#475569;font-size:10px">{p}%</span>'
            tbody += (
                dato_header +
                f'<tr>'
                f'<td style="padding:3px 6px;color:#94a3b8;white-space:nowrap">{r.get("tid","")}</td>'
                f'<td style="padding:3px 6px;color:{_tc(t)};font-weight:600">{f"{t:+.1f}" + chr(176) if t is not None else "&#8212;"}</td>'
                f'<td style="padding:3px 6px;color:{_vc(v,mx)};font-weight:700">{v if v is not None else "&#8212;"}</td>'
                f'<td style="padding:3px 6px;color:#64748b">{f"({k})" if k else ""}</td>'
                f'<td style="padding:3px 6px;color:#475569;font-size:11px;white-space:nowrap">{pil} {ret}</td>'
                f'<td style="padding:3px 6px">{neb}</td>'
                f'</tr>'
            )
        return tbody or '<tr><td colspan="6" style="color:#475569;padding:12px">Ingen data</td></tr>'

    obs_tbody = _make_tbody(obs_rows, max_vind_obs)
    fc_tbody  = _make_tbody(fc_rows,  max_vind_fc)

    thead = ('<thead><tr>'
             '<th>Tid</th><th>Temp</th><th>Vind</th><th>Kast</th><th>Retning</th><th>Neb&#248;r</th>'
             '</tr></thead>')

    css = (
        'body{margin:0;background:#0f172a;color:#e2e8f0;font:12px/1.4 system-ui}'
        'h2{margin:0;padding:8px 12px 2px;font-size:13px;color:#f1f5f9}'
        '.sub{padding:0 12px 6px;color:#475569;font-size:10px}'
        '.tabs{display:flex;border-bottom:1px solid #1e293b;}'
        '.tab{padding:6px 14px;cursor:pointer;color:#64748b;font-size:11px;font-weight:600;border-bottom:2px solid transparent}'
        '.tab.active{color:#93c5fd;border-bottom-color:#93c5fd}'
        '.panel{display:none}.panel.active{display:block}'
        'table{width:100%;border-collapse:collapse}'
        'th{padding:4px 6px;text-align:left;color:#475569;font-size:10px;border-bottom:1px solid #1e293b}'
        'tr:hover td{background:#ffffff08}'
        '.leg{padding:5px 12px;color:#334155;font-size:10px;border-top:1px solid #1e293b}'
    )

    js = (
        'function showTab(id){'
        'document.querySelectorAll(".tab").forEach(t=>t.classList.remove("active"));'
        'document.querySelectorAll(".panel").forEach(p=>p.classList.remove("active"));'
        'document.getElementById("tab-"+id).classList.add("active");'
        'document.getElementById("panel-"+id).classList.add("active");'
        '}'
    )

    return (
        f'<!DOCTYPE html><html><head><meta charset="utf-8">'
        f'<style>{css}</style></head><body>'
        f'<h2>&#128168; {name}</h2>'
        f'<div class="sub">{station_id}</div>'
        f'{_vind_verdict(fc_rows, obs_rows)}'
        f'<div class="tabs">'
        f'<div class="tab active" id="tab-fc" onclick="showTab(\'fc\')">&#128302; Prognose ({hours}t)</div>'
        f'<div class="tab" id="tab-obs" onclick="showTab(\'obs\')">&#128200; Observert (24t)</div>'
        f'</div>'
        f'<div class="panel active" id="panel-fc">'
        f'<table>{thead}<tbody>{fc_tbody}</tbody></table>'
        f'</div>'
        f'<div class="panel" id="panel-obs">'
        f'<table>{thead}<tbody>{obs_tbody}</tbody></table>'
        f'</div>'
        f'<div class="leg">Vind/kast i m/s &middot; Neb&#248;r mm/t</div>'
        f'<script>{js}</script>'
        f'</body></html>'
    )


@ver.route('/vind-popup')
def vind_popup():
    import time as _time
    station_id = request.args.get('id', '')
    mode       = request.args.get('mode', 'observed')
    lat        = request.args.get('lat', type=float)
    lon        = request.args.get('lon', type=float)
    name       = request.args.get('name', station_id)
    hours      = request.args.get('hours', 48, type=int)
    # Endepunktet er offentlig, så kall uten brukbare parametere (crawlere o.l.)
    # skal gi 400 med en forklaring – ikke en tom popup eller en 500.
    if not station_id and (lat is None or lon is None):
        from flask import Response as _Resp
        return _Resp(
            '<div style="padding:12px;font:12px/1.4 system-ui;color:#475569">'
            'Mangler parametere: oppgi <code>id</code> (Frost-stasjon) '
            'og/eller <code>lat</code> + <code>lon</code>.'
            '</div>',
            status=400, mimetype='text/html; charset=utf-8')
    cache_key  = (station_id, mode, hours, lat, lon)
    cached     = _VIND_POPUP_CACHE.get(cache_key)
    if cached and cached[0] > _time.time():
        from flask import Response as _Resp
        return _Resp(cached[1], mimetype='text/html; charset=utf-8')
    import concurrent.futures as _cf
    with _cf.ThreadPoolExecutor(max_workers=2) as ex:
        fut_obs = ex.submit(_hent_frost_timesdata, station_id) if station_id else None
        fut_fc  = ex.submit(_hent_yr_timesdata, lat, lon, hours) if (lat is not None and lon is not None) else None
        obs_rows = fut_obs.result() if fut_obs else []
        fc_rows  = fut_fc.result()  if fut_fc  else []
    # Filter obs to whole hours only
    obs_rows = [r for r in obs_rows if r.get('tid','').endswith(':00')]
    html = _build_popup_html(name, station_id, obs_rows, fc_rows, hours)
    # Ikke cache et tomt resultat i 30 min – det kan skyldes en forbigående
    # feil hos Frost/YR, og da får neste kall en ny sjanse.
    if obs_rows or fc_rows:
        _VIND_POPUP_CACHE[cache_key] = (_time.time() + 1800, html)
    from flask import Response as _Resp
    return _Resp(html, mimetype='text/html; charset=utf-8')





@ver.route("/vind-kart")
def vind_kart() -> str:
    mode = request.args.get("mode", "observed")
    period = request.args.get("period", "hour")
    metric = request.args.get("metric", "avg")
    forecast_hours = int(request.args.get("forecast_hours", "24") or "24")
    region = request.args.get("region", "all")
    return build_wind_map_html(
        mode=mode if mode in {"observed", "forecast"} else "observed",
        period=period if period in {"hour", "day", "month"} else "hour",
        metric=metric if metric in {"avg", "gust"} else "avg",
        date_str=request.args.get("date"),
        forecast_hours=max(6, min(forecast_hours, 168)),
        region=region if region in {"all", "south", "mid", "north"} else "all",
        bbox=request.args.get("bbox"),
        z=request.args.get("z"),
        clat=request.args.get("clat"),
        clon=request.args.get("clon"),
        show_heatmap=True,
        top_n=600,
    )


def _vindretning_txt_general(deg: Optional[float]) -> str:
    if deg is None:
        return "Ukjent"
    dirs = ["N", "NØ", "Ø", "SØ", "S", "SV", "V", "NV"]
    return dirs[int((float(deg) + 22.5) // 45) % 8]


def _hent_yr_komplett(lat: float, lon: float) -> list[dict[str, Any]]:
    r = requests.get(
        "https://api.met.no/weatherapi/locationforecast/2.0/complete",
        params={"lat": f"{lat:.4f}", "lon": f"{lon:.4f}"},
        headers={"User-Agent": "prisanalyse.no/1.0 kontakt@prisanalyse.no"},
        timeout=20,
    )
    r.raise_for_status()
    return ((r.json() or {}).get("properties") or {}).get("timeseries") or []


def _hent_prognose(lat: float, lon: float) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Yr i Norge, Open-Meteo ellers. Faller tilbake på Yr hvis Open-Meteo feiler."""
    from scripts import open_meteo_varsel as om

    if not om.i_norge(lat, lon):
        try:
            ts = om.hent_timeserie(lat, lon)
            if ts:
                return ts, om.KILDE_OM
        except Exception:
            traceback.print_exc()
    return _hent_yr_komplett(lat, lon), om.KILDE_YR


def _til_aktivitetstype(temp: float, rain: float, wind: float, gust: float, hour_local: Optional[int] = None) -> str:
    if hour_local is not None and (hour_local >= 23 or hour_local <= 5):
        if rain > 2.0 or gust >= 15:
            return "Natt: krevende forhold ute"
        return "Natt: rolig tur passer bedre enn løpetur"
    if rain > 2.0 or gust >= 15:
        return "Utfordrende utevær"
    if temp >= 19 and rain < 0.2 and wind <= 6:
        return "Svært bra for bading/sol"
    if 10 <= temp <= 22 and rain < 0.6 and wind <= 10:
        return "Bra for løping og tur"
    if temp < 3 and rain > 0:
        return "Kaldt og vått"
    return "Greit utevær"


def _lag_kvalitetsvurdering(temp: float, rain: float, wind: float, gust: float) -> dict[str, str]:
    if rain <= 0.2 and wind <= 6 and gust <= 10:
        return {"score": "5/5", "label": "Meget bra", "reason": "Lite nedbør og behagelig vind."}
    if rain <= 0.8 and gust <= 13:
        return {"score": "4/5", "label": "Bra", "reason": "Brukbare forhold med begrenset nedbør/vind."}
    if rain <= 1.8 and gust <= 17:
        return {"score": "3/5", "label": "Middels", "reason": "Noe regn eller vind trekker ned komforten."}
    if rain <= 3.0 and gust <= 22:
        return {"score": "2/5", "label": "Svakt", "reason": "Mye vind eller nedbør i perioder."}
    return {"score": "1/5", "label": "Dårlig", "reason": "Kraftig vind og/eller nedbør."}


def _i_norge(lat: float, lon: float) -> bool:
    from scripts.open_meteo_varsel import i_norge

    return i_norge(lat, lon)


@ver.get("/api/sted-sok")
def api_sted_sok():
    q = (request.args.get("q") or "").strip()
    if len(q) < 2:
        return jsonify({"items": []})

    # Hurtig-fallback for vanlige norske byer hvis tredjeparts geokoding feiler/er treg.
    by_fallback = {
        "oslo": (59.91387, 10.75225, "Oslo, Norge"),
        "bergen": (60.39299, 5.32415, "Bergen, Norge"),
        "trondheim": (63.4305, 10.3951, "Trondheim, Norge"),
        "stavanger": (58.97, 5.7331, "Stavanger, Norge"),
        "kristiansand": (58.1467, 7.9956, "Kristiansand, Norge"),
        "tromsø": (69.6492, 18.9553, "Tromsø, Norge"),
        "tromso": (69.6492, 18.9553, "Tromsø, Norge"),
    }

    try:
        r = requests.get(
            "https://nominatim.openstreetmap.org/search",
            params={"q": q, "format": "jsonv2", "addressdetails": 1, "limit": 8, "accept-language": "no"},
            headers={"User-Agent": "prisanalyse.no/1.0 kontakt@prisanalyse.no"},
            timeout=8,
        )
        r.raise_for_status()
        raw_items = r.json() or []
    except Exception:
        raw_items = []

    items = []
    for it in raw_items:
        try:
            items.append(
                {
                    "name": it.get("display_name"),
                    "lat": float(it.get("lat")),
                    "lon": float(it.get("lon")),
                    "norge": (it.get("address") or {}).get("country_code") == "no"
                    or _i_norge(float(it.get("lat")), float(it.get("lon"))),
                }
            )
        except Exception:
            continue

    if not items:
        q_lower = q.lower()
        for key, (lat, lon, label) in by_fallback.items():
            if q_lower in key or key in q_lower:
                items.append({"name": label, "lat": lat, "lon": lon, "norge": True})

    return jsonify({"items": items})


def _reverse_geocode_label(lat: float, lon: float) -> Optional[str]:
    try:
        r = requests.get(
            "https://nominatim.openstreetmap.org/reverse",
            params={"lat": lat, "lon": lon, "format": "jsonv2", "accept-language": "no"},
            headers={"User-Agent": "prisanalyse.no/1.0 kontakt@prisanalyse.no"},
            timeout=6,
        )
        r.raise_for_status()
        payload = r.json() or {}
        address = payload.get("address") or {}

        locality = (
            address.get("city")
            or address.get("town")
            or address.get("village")
            or address.get("municipality")
            or address.get("hamlet")
        )
        country = address.get("country")
        if locality and country:
            return f"{locality}, {country}"
        if locality:
            return str(locality)
        display_name = payload.get("display_name")
        if display_name:
            return str(display_name).split(",")[0].strip()
    except Exception:
        return None
    return None


def _open_meteo_symbol_from_code(weather_code: Optional[float], is_day: Optional[float], rain: Optional[float]) -> str:
    code = int(weather_code) if weather_code is not None else -1
    daytime = (is_day or 0) >= 1
    precip = float(rain or 0.0)

    if code in {0}:
        return "clearsky_day" if daytime else "clearsky_night"
    if code in {1}:
        return "fair_day" if daytime else "fair_night"
    if code in {2}:
        return "partlycloudy_day" if daytime else "partlycloudy_night"
    if code in {3, 45, 48}:
        return "cloudy"
    if code in {71, 73, 75, 77, 85, 86}:
        return "snow"
    if code in {95, 96, 99}:
        return "thunder"
    if code in {61, 63, 65, 80, 81, 82} or precip >= 0.2:
        return "rain"
    return "cloudy"


def _hent_open_meteo_dagshistorikk(lat: float, lon: float, day_start_local: pd.Timestamp, day_end_local: pd.Timestamp) -> dict[pd.Timestamp, dict[str, Any]]:
    try:
        params = {
            "latitude": lat,
            "longitude": lon,
            "timezone": "Europe/Oslo",
            # Open-Meteo svarer i km/t hvis vi ikke sier fra; YR gir m/s, og
            # resten av siden regner i m/s.
            "wind_speed_unit": "ms",
            "hourly": ",".join(
                [
                    "temperature_2m",
                    "precipitation",
                    "wind_speed_10m",
                    "wind_gusts_10m",
                    "wind_direction_10m",
                    "cloud_cover",
                    "weather_code",
                    "is_day",
                ]
            ),
            "start_date": day_start_local.date().isoformat(),
            "end_date": day_end_local.date().isoformat(),
        }
        r = requests.get("https://api.open-meteo.com/v1/forecast", params=params, timeout=6)
        r.raise_for_status()
        payload = r.json() or {}
        hourly = payload.get("hourly") or {}
        times = hourly.get("time") or []
        if not times:
            return {}

        out: dict[pd.Timestamp, dict[str, Any]] = {}
        for i, t_raw in enumerate(times):
            t_local = pd.to_datetime(t_raw, errors="coerce")
            if pd.isna(t_local):
                continue
            if t_local.tzinfo is None:
                t_local = t_local.tz_localize(OSLO)
            else:
                t_local = t_local.tz_convert(OSLO)
            t_local = t_local.floor("h")
            if t_local < day_start_local or t_local >= day_end_local:
                continue

            rain_val = (hourly.get("precipitation") or [None])[i]
            symbol = _open_meteo_symbol_from_code(
                (hourly.get("weather_code") or [None])[i],
                (hourly.get("is_day") or [None])[i],
                rain_val,
            )
            out[t_local] = {
                "time": t_local.tz_convert("UTC").to_pydatetime().isoformat(),
                "is_history": True,
                "temp": _as_float((hourly.get("temperature_2m") or [None])[i]),
                "wind": _as_float((hourly.get("wind_speed_10m") or [None])[i]),
                "gust": _as_float((hourly.get("wind_gusts_10m") or [None])[i]),
                "wind_deg": _as_float((hourly.get("wind_direction_10m") or [None])[i]),
                "cloud": _as_float((hourly.get("cloud_cover") or [None])[i]),
                "rain": _as_float(rain_val),
                "rain_min": _as_float(rain_val),
                "rain_max": _as_float(rain_val),
                "rain_prob": None,
                "symbol": symbol,
            }
        return out
    except Exception:
        return {}


# Gårsdagens varsel for dagens døgn (Open-Meteo "previous runs").
# Brukes til å vise "varslet" ved siden av "faktisk" på de historiske timene,
# slik at man ser om det har kommet mer eller mindre nedbør enn ventet.
_FORRIGE_KJORING_CACHE: Dict[tuple, _CacheEntry] = {}
_FORRIGE_KJORING_LOCK = threading.Lock()
_FORRIGE_KJORING_TTL = 1800.0      # 30 min – tallene endrer seg kun ved ny modellkjøring
_FORRIGE_KJORING_TTL_FEIL = 120.0  # kort TTL ved feil, så vi ikke hamrer på APIet


def _hent_open_meteo_forrige_kjoring(
    lat: float,
    lon: float,
    day_start_local: pd.Timestamp,
    day_end_local: pd.Timestamp,
) -> dict[pd.Timestamp, dict[str, Any]]:
    """Hva varselet sa i går for hver time i dagens døgn.

    Best effort med cache: returnerer {} hvis APIet er nede eller tregt, slik at
    resten av siden er upåvirket.
    """
    cache_key = (round(lat, 2), round(lon, 2), day_start_local.date().isoformat())
    now_ts = time.time()
    with _FORRIGE_KJORING_LOCK:
        entry = _FORRIGE_KJORING_CACHE.get(cache_key)
        if entry is not None and entry.expires_at > now_ts:
            return entry.payload

    out: dict[pd.Timestamp, dict[str, Any]] = {}
    try:
        r = requests.get(
            "https://previous-runs-api.open-meteo.com/v1/forecast",
            params={
                "latitude": lat,
                "longitude": lon,
                "timezone": "Europe/Oslo",
                "hourly": "precipitation_previous_day1,temperature_2m_previous_day1",
                "start_date": day_start_local.date().isoformat(),
                "end_date": day_start_local.date().isoformat(),
            },
            timeout=6,
        )
        r.raise_for_status()
        hourly = ((r.json() or {}).get("hourly") or {})
        times = hourly.get("time") or []
        rains = hourly.get("precipitation_previous_day1") or []
        temps = hourly.get("temperature_2m_previous_day1") or []
        for i, t_raw in enumerate(times):
            t_local = pd.to_datetime(t_raw, errors="coerce")
            if pd.isna(t_local):
                continue
            if t_local.tzinfo is None:
                t_local = t_local.tz_localize(OSLO)
            else:
                t_local = t_local.tz_convert(OSLO)
            t_local = t_local.floor("h")
            if t_local < day_start_local or t_local >= day_end_local:
                continue
            rain_exp = _as_float(rains[i]) if i < len(rains) else None
            temp_exp = _as_float(temps[i]) if i < len(temps) else None
            if rain_exp is None and temp_exp is None:
                continue
            out[t_local] = {"rain_expected": rain_exp, "temp_expected": temp_exp}
    except Exception:
        out = {}

    with _FORRIGE_KJORING_LOCK:
        _FORRIGE_KJORING_CACHE[cache_key] = _CacheEntry(
            expires_at=now_ts + (_FORRIGE_KJORING_TTL if out else _FORRIGE_KJORING_TTL_FEIL),
            payload=out,
        )
        if len(_FORRIGE_KJORING_CACHE) > 200:
            for stale in [k for k, v in _FORRIGE_KJORING_CACHE.items() if v.expires_at <= now_ts]:
                _FORRIGE_KJORING_CACHE.pop(stale, None)
    return out


# Faktiske måledata fra nærmeste Frost-stasjon. Open-Meteo sine historiske timer
# er modellanalyse, ikke målinger, og kan bomme grovt på nedbør – derfor henter vi
# observasjonene når vi har dem, og faller tilbake på modellen ellers.
_FROST_OBS_CACHE: Dict[tuple, _CacheEntry] = {}
_FROST_OBS_LOCK = threading.Lock()
_FROST_OBS_TTL = 600.0       # 10 min – observasjonene oppdateres én gang i timen
_FROST_OBS_TTL_FEIL = 120.0
_FROST_MAKS_KM = 25.0        # lenger unna enn dette sier lite om været der brukeren er
_FROST_ANTALL_STASJONER = 4  # be om flere i samme kall, bruk den nærmeste med data


def _avstand_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    f1, f2 = math.radians(lat1), math.radians(lat2)
    df, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(df / 2) ** 2 + math.cos(f1) * math.cos(f2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _naermeste_nedborstasjoner(lat: float, lon: float) -> list[dict[str, Any]]:
    """Nærmeste stasjoner med nedbør, fra den lokale stasjons-DB-en (ingen nettkall)."""
    try:
        df = load_station_db()
        if df.empty or "has_precip" not in df.columns:
            return []
        kand = df[df["has_precip"] == True].dropna(subset=["lat", "lon"])  # noqa: E712
        treff = []
        for rad in kand.itertuples():
            km = _avstand_km(lat, lon, float(rad.lat), float(rad.lon))
            if km <= _FROST_MAKS_KM:
                navn = str(rad.name)
                if navn.isupper():
                    # "SAMNANGER II" -> "Samnanger II", ikke "Samnanger Ii"
                    navn = " ".join(
                        ledd if all(c in "IVXL" for c in ledd) else ledd.title()
                        for ledd in navn.split(" ")
                    )
                treff.append({"id": str(rad.baseId), "navn": navn, "km": round(km, 1)})
        treff.sort(key=lambda s: s["km"])
        return treff[:_FROST_ANTALL_STASJONER]
    except Exception:
        return []


def _hent_frost_observasjoner(
    lat: float,
    lon: float,
    day_start_local: pd.Timestamp,
    day_end_local: pd.Timestamp,
) -> dict[str, Any]:
    """Målt nedbør og temperatur per time i dag fra nærmeste Frost-stasjon.

    Best effort: uten FROST_CLIENT_ID, uten stasjon i nærheten eller ved feil
    returneres {}, og kalleren beholder Open-Meteo-verdiene.
    """
    tomt: dict[str, Any] = {}
    client_id = os.getenv("FROST_CLIENT_ID")
    if not client_id:
        return tomt

    cache_key = (round(lat, 2), round(lon, 2), day_start_local.date().isoformat())
    now_ts = time.time()
    with _FROST_OBS_LOCK:
        entry = _FROST_OBS_CACHE.get(cache_key)
        if entry is not None and entry.expires_at > now_ts:
            return entry.payload

    resultat: dict[str, Any] = tomt
    try:
        stasjoner = _naermeste_nedborstasjoner(lat, lon)
        if not stasjoner:
            raise ValueError("ingen nedbørstasjon i nærheten")

        start_utc = day_start_local.tz_convert("UTC")
        slutt_utc = min(pd.Timestamp.now(tz="UTC"), day_end_local.tz_convert("UTC"))
        referencetime = (
            f"{start_utc.strftime('%Y-%m-%dT%H:%M:%SZ')}/"
            f"{slutt_utc.strftime('%Y-%m-%dT%H:%M:%SZ')}"
        )
        r = requests.get(
            "https://frost.met.no/observations/v0.jsonld",
            params={
                "sources": ",".join(s["id"] for s in stasjoner),
                "referencetime": referencetime,
                "elements": (
                    "sum(precipitation_amount PT1H),air_temperature,"
                    "wind_speed,max(wind_speed_of_gust PT1H)"
                ),
                "limit": 1000,
            },
            auth=(client_id, os.getenv("FROST_CLIENT_SECRET", "")),
            headers={"Accept": "application/json"},
            timeout=7,
        )
        r.raise_for_status()

        # Per stasjon: time -> målinger. Frost merker hver time med sin egen
        # referenceTime (UTC), på samme måte som Yr viser den i tabellen sin.
        per_stasjon: dict[str, dict[pd.Timestamp, dict[str, Any]]] = {}
        for item in (r.json() or {}).get("data") or []:
            sid = str(item.get("sourceId") or "").split(":")[0]
            if not sid:
                continue
            t = pd.to_datetime(item.get("referenceTime"), utc=True, errors="coerce")
            if pd.isna(t):
                continue
            slot = t.tz_convert(OSLO).floor("h")
            if slot < day_start_local or slot >= day_end_local:
                continue
            bøtte = per_stasjon.setdefault(sid, {}).setdefault(slot, {})
            for obs in item.get("observations") or []:
                verdi = _as_float(obs.get("value"))
                if verdi is None:
                    continue
                eid = obs.get("elementId")
                if eid == "sum(precipitation_amount PT1H)":
                    bøtte["rain"] = verdi
                elif eid == "max(wind_speed_of_gust PT1H)":
                    bøtte["gust"] = verdi
                elif t.minute == 0:
                    # kun hele timer, så vi ikke blander inn 10-minutters-verdier
                    if eid == "air_temperature":
                        bøtte["temp"] = verdi
                    elif eid == "wind_speed":
                        bøtte["wind"] = verdi

        # Bruk den nærmeste stasjonen som faktisk har nedbørstall i dag.
        for stasjon in stasjoner:
            timer = per_stasjon.get(stasjon["id"]) or {}
            if not any("rain" in v for v in timer.values()):
                continue
            resultat = {
                "stasjon": {"id": stasjon["id"], "navn": stasjon["navn"], "km": stasjon["km"]},
                "timer": timer,
            }
            break
    except Exception:
        resultat = tomt

    with _FROST_OBS_LOCK:
        _FROST_OBS_CACHE[cache_key] = _CacheEntry(
            expires_at=now_ts + (_FROST_OBS_TTL if resultat else _FROST_OBS_TTL_FEIL),
            payload=resultat,
        )
        if len(_FROST_OBS_CACHE) > 200:
            for stale in [k for k, v in _FROST_OBS_CACHE.items() if v.expires_at <= now_ts]:
                _FROST_OBS_CACHE.pop(stale, None)
    return resultat


def _lag_nedbortrend(hourly: list[dict[str, Any]]) -> Optional[dict[str, Any]]:
    """Sammenlign faktisk nedbør hittil i dag mot det gårsdagens varsel lovet."""
    alle = [
        (float(h.get("rain") or 0.0), float(h["rain_expected"]), h.get("rain_source"))
        for h in hourly
        if h.get("is_history") and h.get("rain_expected") is not None and h.get("rain") is not None
    ]
    # Har vi målinger, sammenligner vi kun timene som faktisk er målt. Å blande
    # målte og modellerte timer i samme sum ville gjort avviket meningsløst.
    malte = [p for p in alle if p[2] == "obs"]
    par = malte if len(malte) >= 3 else alle
    malt = bool(malte) and par is malte
    if len(par) < 3:
        return None

    faktisk = round(sum(p[0] for p in par), 1)
    varslet = round(sum(p[1] for p in par), 1)
    diff = round(faktisk - varslet, 1)

    # Terskel: både absolutt (mm) og relativ, så små tall ikke gir falske utslag.
    grense = max(0.5, varslet * 0.25)
    kilde = "Målt" if malt else "Beregnet"
    if diff >= grense:
        retning, label = "over", "Mer nedbør enn varslet"
        tekst = f"{kilde} nedbør ligger over det varselet lovet – godt mulig resten av døgnet også blir våtere."
    elif diff <= -grense:
        retning, label = "under", "Mindre nedbør enn varslet"
        tekst = f"{kilde} nedbør ligger under det varselet lovet – resten av døgnet kan bli tørrere enn grafen viser."
    else:
        retning, label = "treff", "Omtrent som varslet"
        tekst = "Varselet har truffet bra hittil i dag."

    return {
        "hours": len(par),
        "measured": malt,
        "actual_mm": faktisk,
        "expected_mm": varslet,
        "diff_mm": diff,
        "direction": retning,
        "label": label,
        "text": tekst,
    }


@ver.get("/api/weathernext")
def api_weathernext():
    """WeatherNext 3 for et punkt. Hentes separat av aktivt-varsel, slik at Yr
    vises med én gang og WN3 fylles inn når Earth Engine har svart."""
    from scripts import weathernext as wn

    lat = request.args.get("lat", type=float)
    lon = request.args.get("lon", type=float)
    if lat is None or lon is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return jsonify({"error": "lat/lon mangler"}), 400
    try:
        varsel = wn.for_punkt(lat, lon)
    except wn.WeatherNextError as exc:
        return jsonify({"error": str(exc), "aktiv": wn.konfigurert()}), 503
    # Fra midnatt lokal tid, så dagens graf også får timene som har vært.
    fra = pd.Timestamp.now(tz=OSLO).normalize().tz_convert("UTC").to_pydatetime()
    svar = jsonify(wn.kompakt(varsel, fra=fra))
    svar.headers["Cache-Control"] = "public, max-age=900"
    return svar


@ver.get("/api/aktivt-varsel")
def api_aktivt_varsel():
    lat = request.args.get("lat", type=float)
    lon = request.args.get("lon", type=float)
    sted = (request.args.get("sted") or "Valgt sted").strip()
    if lat is None or lon is None:
        return jsonify({"error": "lat/lon mangler"}), 400

    if sted.lower() in {"min posisjon", "my location", "current location"}:
        resolved_sted = _reverse_geocode_label(lat, lon)
        if resolved_sted:
            sted = resolved_sted

    now = datetime.now(timezone.utc)
    # `now` er allerede timezone-aware (UTC), så vi må ikke sende `tz=` på nytt.
    now_local = pd.Timestamp(now).tz_convert(OSLO)
    day_start_local = now_local.normalize()
    day_end_local = day_start_local + pd.Timedelta(days=1)
    day_start_utc = day_start_local.tz_convert("UTC").to_pydatetime()
    day_end_utc = day_end_local.tz_convert("UTC").to_pydatetime()
    horizon_24 = now + pd.Timedelta(hours=24)
    horizon_7d = now + pd.Timedelta(days=7)

    # Hent YR, Open-Meteo-historikk og gårsdagens varsel samtidig. Tre parallelle
    # kall bruker omtrent like lang tid som det tregeste av dem, så det nye
    # "varslet"-laget koster ingen ekstra ventetid (før var YR + historikk
    # sekvensielle).
    with ThreadPoolExecutor(max_workers=4) as pool:
        fut_yr = pool.submit(_hent_prognose, lat, lon)
        fut_hist = pool.submit(_hent_open_meteo_dagshistorikk, lat, lon, day_start_local, day_end_local)
        fut_forventet = pool.submit(_hent_open_meteo_forrige_kjoring, lat, lon, day_start_local, day_end_local)
        fut_obs = pool.submit(_hent_frost_observasjoner, lat, lon, day_start_local, day_end_local)
        ts, kilde = fut_yr.result()
        open_meteo_day = fut_hist.result()
        forventet_day = fut_forventet.result()
        frost_obs = fut_obs.result()

    obs_stasjon = frost_obs.get("stasjon") if frost_obs else None
    obs_timer: dict[pd.Timestamp, dict[str, Any]] = (frost_obs.get("timer") or {}) if frost_obs else {}

    rows_24 = []   # brukes til KPI + forward-only beregninger (fremdeles neste 24t)
    rows_day = []  # dagens døgn (00:00-23:59 lokal tid), inkl historikk/prognose
    rows_7d = []   # -4t til +7d (alt vi har)
    for it in ts:
        t = pd.to_datetime(it.get("time"), utc=True, errors="coerce")
        if pd.isna(t):
            continue
        t_py = t.to_pydatetime()
        if t_py < day_start_utc or t_py > horizon_7d:
            continue
        data = it.get("data") or {}
        inst = (data.get("instant") or {}).get("details") or {}
        precip_block = _first_yr_block(data, "next_1_hours", "next_6_hours", "next_12_hours")
        precip_details = (precip_block.get("details") or {})
        symbol = _yr_symbol_with_fallback(data)
        # Dersom vi bare har default "cloudy" (manglende YR-symbol), estimer symbol fra skydekke.
        if symbol == "cloudy":
            has_explicit_symbol = any(
                (((data.get(period) or {}).get("summary") or {}).get("symbol_code"))
                for period in ("next_1_hours", "next_6_hours", "next_12_hours")
            )
            if not has_explicit_symbol:
                symbol = _symbol_from_cloud_cover(inst.get("cloud_area_fraction"), t_py)
        rec = {
            "time": t_py.isoformat(),
            "is_history": t_py < now,
            "temp": float(inst.get("air_temperature")) if inst.get("air_temperature") is not None else None,
            "wind": float(inst.get("wind_speed")) if inst.get("wind_speed") is not None else 0.0,
            "gust": float(inst.get("wind_speed_of_gust")) if inst.get("wind_speed_of_gust") is not None else 0.0,
            "wind_deg": float(inst.get("wind_from_direction")) if inst.get("wind_from_direction") is not None else None,
            "cloud": float(inst.get("cloud_area_fraction")) if inst.get("cloud_area_fraction") is not None else None,
            # Bare Open-Meteo har dette (sekunder sol i timen); Yr gir None.
            "sun_s": float(inst.get("sunshine_duration")) if inst.get("sunshine_duration") is not None else None,
            "rain": float(precip_details.get("precipitation_amount")) if precip_details.get("precipitation_amount") is not None else 0.0,
            "rain_min": float(precip_details.get("precipitation_amount_min")) if precip_details.get("precipitation_amount_min") is not None else None,
            "rain_max": float(precip_details.get("precipitation_amount_max")) if precip_details.get("precipitation_amount_max") is not None else None,
            "rain_prob": float(precip_details.get("probability_of_precipitation")) if precip_details.get("probability_of_precipitation") is not None else None,
            "symbol": symbol,
            # Hvor mange timer symbol og nedbør gjelder: 1 de første ~2,5 døgnene,
            # deretter 6 (eller 12). Trengs for å telle soltimer riktig.
            "block_hours": 1 if data.get("next_1_hours") else 6 if data.get("next_6_hours") else 12 if data.get("next_12_hours") else 1,
        }
        rows_7d.append(rec)
        if day_start_utc <= t_py < day_end_utc:
            rows_day.append(rec)
        if now <= t_py <= horizon_24:
            rows_24.append(rec)

    rows_day_by_hour: dict[pd.Timestamp, dict[str, Any]] = {}
    for rec in rows_day:
        t_local = pd.to_datetime(rec["time"], utc=True).tz_convert(OSLO).floor("h")
        rows_day_by_hour[t_local] = rec

    full_day_slots = pd.date_range(start=day_start_local, end=day_end_local, inclusive="left", freq="h")
    history_limit = now_local.floor("h")
    for slot_local in full_day_slots:
        fallback = open_meteo_day.get(slot_local)
        if fallback is None:
            continue

        existing = rows_day_by_hour.get(slot_local)
        if existing is None and slot_local <= history_limit:
            rows_day_by_hour[slot_local] = fallback
            continue
        if existing is None:
            continue
        if not existing.get("is_history"):
            continue

        for field in ("temp", "wind", "gust", "wind_deg", "cloud"):
            if existing.get(field) is None and fallback.get(field) is not None:
                existing[field] = fallback[field]
        if fallback.get("rain") is not None:
            if existing.get("rain") is None or (existing.get("rain") == 0.0 and fallback.get("rain", 0.0) > 0.0):
                existing["rain"] = fallback["rain"]
                existing["rain_min"] = fallback.get("rain_min")
                existing["rain_max"] = fallback.get("rain_max")
        if (existing.get("symbol") or "cloudy") == "cloudy" and fallback.get("symbol"):
            existing["symbol"] = fallback["symbol"]

    # Målte verdier slår modellen på timene som har vært. Dette skjer før KPI,
    # kvalitetsvurdering og graf, slik at hele siden viser samme tall.
    for slot_local, malt in obs_timer.items():
        if slot_local > history_limit:
            continue
        rec = rows_day_by_hour.get(slot_local)
        if rec is None:
            # Ingen modelldata for timen (f.eks. Open-Meteo nede). Målingene
            # klarer seg fint alene – da er det de vi har.
            rec = {
                "time": slot_local.tz_convert("UTC").to_pydatetime().isoformat(),
                "is_history": True,
                "temp": None,
                "wind": None,
                "gust": None,
                "wind_deg": None,
                "cloud": None,
                "rain": None,
                "rain_min": None,
                "rain_max": None,
                "rain_prob": None,
                "symbol": "cloudy",
            }
            rows_day_by_hour[slot_local] = rec
        elif not rec.get("is_history"):
            continue
        if malt.get("rain") is not None:
            rec["rain"] = malt["rain"]
            # målt verdi har ingen usikkerhetsspenn
            rec["rain_min"] = malt["rain"]
            rec["rain_max"] = malt["rain"]
            rec["rain_source"] = "obs"
        if malt.get("temp") is not None:
            rec["temp"] = malt["temp"]
            rec["temp_source"] = "obs"
        if malt.get("wind") is not None:
            rec["wind"] = malt["wind"]
        if malt.get("gust") is not None:
            rec["gust"] = malt["gust"]

    rows_day = [rows_day_by_hour[t] for t in sorted(rows_day_by_hour.keys())]

    if not rows_24 and not rows_day:
        return jsonify({"error": "Fant ingen prognosedata"}), 502

    # KPI/visning tar utgangspunkt i dagens døgn (lokal tid)
    if rows_day:
        df_day = pd.DataFrame(rows_day)
    else:
        df_day = pd.DataFrame(rows_24)

    future_now = [r for r in rows_day if not r.get("is_history")] or rows_24
    df_now = pd.DataFrame(future_now) if future_now else df_day
    temp_now = float(df_now["temp"].dropna().iloc[0]) if not df_now["temp"].dropna().empty else 0.0
    rain_day = float(df_day["rain"].sum())
    max_wind = float(df_day["wind"].max())
    max_gust = float(df_day["gust"].max())
    quality = _lag_kvalitetsvurdering(temp_now, rain_day, max_wind, max_gust)

    best_windows = []
    current = None
    for rec in rows_7d:
        if rec.get("is_history"):
            continue
        ok = rec["rain"] <= 0.3 and rec["wind"] <= 8 and (rec["gust"] or 0) <= 12 and (rec["temp"] or -99) >= 8
        t_local = pd.to_datetime(rec["time"], utc=True).tz_convert(OSLO)
        if ok:
            if current is None:
                current = {"start": t_local, "end": t_local, "score": 0.0, "hours": 0}
            current["end"] = t_local
            current["hours"] += 1
            current["score"] += (max(0.0, 14 - rec["wind"]) + max(0.0, 0.5 - rec["rain"]) * 10 + max(0.0, (rec["temp"] or 8) - 8))
        elif current:
            if current["hours"] >= 2:
                best_windows.append(current)
            current = None
    if current and current["hours"] >= 2:
        best_windows.append(current)

    best_windows.sort(key=lambda x: (x["score"], x["hours"]), reverse=True)
    windows = []
    for w in best_windows[:6]:
        windows.append(
            {
                "start": w["start"].isoformat(),
                "end": (w["end"] + pd.Timedelta(hours=1)).isoformat(),
                "hours": w["hours"],
            }
        )

    # Bygg et komplett lokalt døgn (00:00–23:59) med timespunkter.
    # Hvis API mangler noen timer, fyller vi hull med tomme punkter slik at grafen alltid viser hele døgnet.
    rows_day_by_hour = {}
    for rec in rows_day:
        t_local = pd.to_datetime(rec["time"], utc=True).tz_convert(OSLO).floor("h")
        rows_day_by_hour[t_local] = rec

    hourly = []
    for slot_local in full_day_slots:
        rec = rows_day_by_hour.get(slot_local)
        is_history_slot = bool(slot_local.tz_convert("UTC").to_pydatetime() < now)

        forventet = forventet_day.get(slot_local) if is_history_slot else None
        rain_expected = forventet.get("rain_expected") if forventet else None
        temp_expected = forventet.get("temp_expected") if forventet else None

        if rec is None:
            hourly.append(
                {
                    "time": slot_local.isoformat(),
                    "is_history": is_history_slot,
                    "temp": None,
                    "temp_expected": round(float(temp_expected), 1) if temp_expected is not None else None,
                    "rain": None,
                    "rain_source": "model",
                    "rain_expected": round(float(rain_expected), 1) if rain_expected is not None else None,
                    "rain_min": None,
                    "rain_max": None,
                    "rain_prob": None,
                    "wind": None,
                    "gust": None,
                    "wind_dir": "Ukjent",
                    "cloud": None,
                    "activity": "Mangler historikk",
                    "symbol": "unknown",
                }
            )
            continue

        t_local = pd.to_datetime(rec["time"], utc=True).tz_convert(OSLO)
        hourly.append(
            {
                "time": t_local.isoformat(),
                "is_history": rec.get("is_history", False),
                "temp": round(float(rec["temp"]), 1) if rec["temp"] is not None else None,
                "temp_expected": round(float(temp_expected), 1) if temp_expected is not None else None,
                "rain_source": rec.get("rain_source", "model"),
                "rain": round(float(rec["rain"]), 1) if rec.get("rain") is not None else None,
                "rain_expected": round(float(rain_expected), 1) if rain_expected is not None else None,
                "rain_min": round(float(rec["rain_min"]), 1) if rec["rain_min"] is not None else None,
                "rain_max": round(float(rec["rain_max"]), 1) if rec["rain_max"] is not None else None,
                "rain_prob": int(round(rec["rain_prob"])) if rec["rain_prob"] is not None else None,
                "wind": round(float(rec["wind"]), 1) if rec.get("wind") is not None else None,
                "gust": round(float(rec["gust"]), 1) if rec.get("gust") is not None else None,
                "wind_dir": _vindretning_txt_general(rec["wind_deg"]),
                "cloud": round(float(rec["cloud"]), 0) if rec.get("cloud") is not None else None,
                "activity": _til_aktivitetstype(
                    rec["temp"] or 0.0,
                    rec["rain"] or 0.0,
                    rec["wind"] or 0.0,
                    rec["gust"] or 0.0,
                    t_local.hour,
                ),
                "symbol": rec["symbol"],
            }
        )

    # Hjelper: klassifiser en time som sol, skyet, eller nedbør basert på symbol
    def _sol_kategori(symbol: str, rain: float) -> str:
        s = (symbol or "").lower()
        if rain >= 0.2:
            return "rain"
        if "clearsky" in s or "fair" in s:
            return "sun"
        if "partlycloudy" in s:
            return "partly"
        return "cloudy"

    # Beste 6-timers blokk for en gitt liste av timesdata (kun dagtimer 06-22)
    def _beste_6t_blokk(hrs: list[dict]) -> Optional[dict]:
        # Score-funksjon per time: belønner lite regn, moderat temperatur, lite vind, lite skydekke
        def _score(h: dict) -> float:
            t = h.get("temp") or 0.0
            r = h.get("rain") or 0.0
            w = h.get("wind") or 0.0
            g = h.get("gust") or 0.0
            c = h.get("cloud") or 50.0
            # Ideell temp = 15-20°C, straff for kulde og varme
            temp_pts = max(0.0, 10 - abs(t - 17))
            rain_pts = max(0.0, 5 - r * 3)
            wind_pts = max(0.0, 8 - w) + max(0.0, 12 - g) * 0.5
            sun_pts = max(0.0, (100 - c) / 20)  # 0-5 poeng for sol
            return temp_pts + rain_pts + wind_pts + sun_pts

        # Filtrer dagtimer (06-22 lokal tid)
        dag = []
        for h in hrs:
            t_local = pd.to_datetime(h["time"], utc=True).tz_convert(OSLO)
            if 6 <= t_local.hour <= 22:
                dag.append({**h, "_local_hour": t_local.hour, "_local_iso": t_local.isoformat()})

        if len(dag) < 6:
            return None

        scores = [_score(h) for h in dag]
        best_sum = -1e9
        best_idx = 0
        for i in range(len(dag) - 5):
            s = sum(scores[i:i + 6])
            if s > best_sum:
                best_sum = s
                best_idx = i

        block = dag[best_idx:best_idx + 6]
        start_t = pd.to_datetime(block[0]["_local_iso"])
        end_t = pd.to_datetime(block[-1]["_local_iso"]) + pd.Timedelta(hours=1)
        return {
            "start": start_t.isoformat(),
            "end": end_t.isoformat(),
            "start_hour": block[0]["_local_hour"],
            "end_hour": (block[-1]["_local_hour"] + 1) % 24,
            "avg_temp": round(sum((h.get("temp") or 0) for h in block) / 6, 1),
            "total_rain": round(sum((h.get("rain") or 0) for h in block), 1),
            "max_wind": round(max((h.get("wind") or 0) for h in block), 1),
            "max_gust": round(max((h.get("gust") or 0) for h in block), 1),
        }

    daily = {}
    today_key = day_start_local.date().isoformat()
    for rec in rows_7d:
        if rec.get("is_history"):
            continue  # daglig-aggregat skal kun bruke prognose fremover
        t_local = pd.to_datetime(rec["time"], utc=True).tz_convert(OSLO)
        key = t_local.date().isoformat()
        daily.setdefault(key, []).append(rec)

    # Behold komplett "i dag"-visning (historikk + prognose) i dag-kortet.
    # Dette gjør at detaljgraf/-tabell fortsatt viser tidligere timer i dag
    # med temperatur, nedbør, vind og symboler.
    if rows_day:
        daily[today_key] = sorted(
            rows_day,
            key=lambda r: pd.to_datetime(r["time"], utc=True),
        )

    daily_out = []
    for d, vals in sorted(daily.items()):
        temps = [v["temp"] for v in vals if v["temp"] is not None]
        rains = [v["rain"] for v in vals if v.get("rain") is not None]
        winds = [v["wind"] for v in vals if v.get("wind") is not None]
        gusts = [v["gust"] for v in vals if v.get("gust") is not None]

        # Soltimer: tell timer i dagtid (06-22) som er "sun" eller "partly".
        # Lenger frem gir Yr én rad per seks timer. Hver rad teller da for alle
        # dagtimene den dekker, ellers ble det bare 0,5-1,5 soltimer per dag.
        sol_timer = 0
        vate_timer = 0  # dagtimer med minst 0,2 mm, styrer om dagen får regnsymbol
        sky_kategorier = {"sun": 0, "partly": 0, "cloudy": 0, "rain": 0}
        for v in vals:
            t_local = pd.to_datetime(v["time"], utc=True).tz_convert(OSLO)
            varighet = int(v.get("block_hours") or 1)
            if (v.get("rain") or 0.0) / varighet >= 0.2:
                vate_timer += sum(1 for k in range(varighet) if 6 <= (t_local.hour + k) % 24 <= 21)
            if v.get("sun_s") is not None:
                # Open-Meteo: faktisk beregnet solskinnstid, uavhengig av klokkeslett.
                sol_timer += min(3600.0, max(0.0, v["sun_s"])) / 3600.0
                if 6 <= t_local.hour <= 21:
                    sky_kategorier[_sol_kategori(v.get("symbol", ""), v.get("rain") or 0.0)] += 1
                continue
            dagtimer = sum(1 for k in range(varighet) if 6 <= (t_local.hour + k) % 24 <= 21)
            if not dagtimer:
                continue
            kat = _sol_kategori(v.get("symbol", ""), (v.get("rain") or 0.0) / varighet)
            sky_kategorier[kat] += dagtimer
            if kat == "sun":
                sol_timer += 1.0 * dagtimer
            elif kat == "partly":
                sol_timer += 0.5 * dagtimer  # delvis skyet regnes som halv soltime

        # Bygg hourly-detaljer for denne dagen (brukes i expand-panel)
        day_hours = []
        for v in vals:
            t_local = pd.to_datetime(v["time"], utc=True).tz_convert(OSLO)
            day_hours.append({
                "time": t_local.isoformat(),
                "temp": round(float(v["temp"]), 1) if v["temp"] is not None else None,
                "rain": round(float(v["rain"]), 1) if v.get("rain") is not None else None,
                "rain_prob": int(round(v["rain_prob"])) if v["rain_prob"] is not None else None,
                "wind": round(float(v["wind"]), 1) if v.get("wind") is not None else None,
                "gust": round(float(v["gust"]), 1) if v.get("gust") is not None else None,
                "wind_deg": float(v["wind_deg"]) if v.get("wind_deg") is not None else None,
                "wind_dir": _vindretning_txt_general(v.get("wind_deg")),
                "cloud": round(float(v["cloud"]), 0) if v.get("cloud") is not None else None,
                "activity": _til_aktivitetstype(
                    v.get("temp") or 0.0,
                    v.get("rain") or 0.0,
                    v.get("wind") or 0.0,
                    v.get("gust") or 0.0,
                    t_local.hour,
                ),
                "symbol": v.get("symbol", ""),
            })

        daily_out.append(
            {
                "date": d,
                "temp_min": round(min(temps), 1) if temps else None,
                "temp_max": round(max(temps), 1) if temps else None,
                "rain_total": round(sum(rains), 1),
                "wind_max": round(max(winds), 1) if winds else None,
                "gust_max": round(max(gusts), 1) if gusts else None,
                "sun_hours": round(sol_timer, 1),
                "wet_hours": vate_timer,
                "sky_mix": sky_kategorier,
                "hours": day_hours,
                "best_6h": _beste_6t_blokk(day_hours),
            }
        )

    nedbor_trend = _lag_nedbortrend(hourly)

    return jsonify(
        {
            "sted": sted,
            "coords": {"lat": lat, "lon": lon},
            "kilde": kilde,
            "quality": quality,
            "precip_trend": nedbor_trend,
            "obs_station": obs_stasjon,
            "summary": {
                "temp_now": round(temp_now, 1),
                "temp_min_24h": round(float(df_day["temp"].min()), 1),
                "temp_max_24h": round(float(df_day["temp"].max()), 1),
                "rain_24h": round(rain_day, 1),
                "max_wind_24h": round(max_wind, 1),
                "max_gust_24h": round(max_gust, 1),
            },
            "hourly": hourly,
            "daily": daily_out[:8],
            "fine_windows": windows,
            "hentet": datetime.now().isoformat(timespec="seconds"),
        }
    )


@ver.get("/aktivt-varsel")
def aktivt_varsel() -> Response:
    return Response(_AKTIVT_VARSEL_HTML, mimetype="text/html; charset=utf-8")


_AKTIVT_VARSEL_HTML = r"""<!DOCTYPE html>
<html lang="no">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Værvarsel for aktiviteter – prisanalyse.no</title>
<script src="/static/js/mine_steder.js"></script>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<style>
:root{
  --bg:#f6f7f9;
  --surface:#ffffff;
  --border:#e5e7eb;
  --border-strong:#d1d5db;
  --text:#111827;
  --text-2:#4b5563;
  --text-3:#9ca3af;
  --accent:#2563eb;
  --accent-dark:#1e40af;
  --good:#16a34a;
  --good-bg:#dcfce7;
  --good-bg-light:#f0fdf4;
  --warn:#d97706;
  --warn-bg:#fef3c7;
  --bad:#dc2626;
  --bad-bg:#fee2e2;
  --night:#64748b;
  --night-bg:#e2e8f0;
  --temp:#ea580c;
  --rain:#2563eb;
  --rain-light:#93c5fd;
  --rain-exp:#7c3aed;
  --wn3:#0d9488;
  --wn3-light:#99f6e4;
}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Inter,Roboto,sans-serif;line-height:1.5;font-size:14px}
.wrap{max-width:1100px;margin:0 auto;padding:20px 16px 48px}

/* ---------- SØKEKORT ---------- */
.ai-box{background:#eef5fd;border:1px solid #cfe2f8;border-radius:12px;padding:14px 18px;margin-bottom:14px;color:var(--text)}
.ai-box p{margin:0;font-size:16px;line-height:1.5}
.ai-box p.ai-frem{margin-top:8px;font-size:15px}
.ai-kilde{font-size:12px;color:#5f6f80;margin-top:8px}
.ai-kilde a{color:inherit}
@media (prefers-color-scheme: dark){.ai-box{background:#1b2c3e;border-color:#24415f}.ai-kilde{color:#9aa8b6}}
.search-card{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:16px 18px;margin-bottom:16px}
.search-card h1{font-size:20px;font-weight:600;margin:0 0 4px;display:flex;align-items:center;gap:8px}
.search-card .sub{color:var(--text-2);margin:0 0 14px;font-size:13px}
.search-row{display:flex;flex-wrap:wrap;gap:8px;align-items:center}
.search-row input{flex:1;min-width:220px;padding:9px 12px;border:1px solid var(--border-strong);border-radius:8px;font-size:14px;background:var(--surface);color:var(--text)}
.search-row input:focus{outline:none;border-color:var(--accent);box-shadow:0 0 0 3px rgba(37,99,235,.15)}
.btn{padding:9px 14px;border-radius:8px;border:none;cursor:pointer;font-weight:500;font-size:14px;transition:opacity .15s}
.btn-primary{background:var(--accent);color:#fff}
.btn-primary:hover{opacity:.9}
.btn-secondary{background:var(--text);color:#fff}
.btn-secondary:hover{opacity:.9}
#status{margin-top:10px;font-size:13px;color:var(--text-2)}
.chips{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}
.chip{background:#eff6ff;color:var(--accent-dark);padding:6px 10px;border-radius:6px;font-size:12px;border:1px solid #dbeafe;cursor:pointer}
.chip:hover{background:#dbeafe}

/* ---------- RESULTAT-SEKSJON ---------- */
#results{display:none}

/* Header */
.result-header{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:16px 18px;margin-bottom:14px;display:flex;justify-content:space-between;align-items:flex-start;gap:16px;flex-wrap:wrap}
.result-header .place-label{font-size:11px;color:var(--text-3);text-transform:uppercase;letter-spacing:.05em;font-weight:600}
.result-header .place-name{font-size:22px;font-weight:600;margin-top:2px}
.result-header .place-coords{font-size:12px;color:var(--text-2);margin-top:2px}
.result-header .updated{font-size:11px;color:var(--text-3);margin-top:6px}
.verdict-banner{padding:10px 16px;border-radius:10px;display:flex;align-items:center;gap:10px;min-width:220px}
.verdict-banner.good{background:var(--good-bg);color:var(--good)}
.verdict-banner.warn{background:var(--warn-bg);color:var(--warn)}
.verdict-banner.bad{background:var(--bad-bg);color:var(--bad)}
.verdict-banner .verdict-icon{font-size:24px}
.verdict-banner .verdict-label{font-size:10px;text-transform:uppercase;letter-spacing:.05em;opacity:.7;font-weight:600}
.verdict-banner .verdict-text{font-size:15px;font-weight:600}

/* Kvalitet-badge */
.quality{font-size:12px;color:var(--text-2);margin-bottom:14px;display:flex;align-items:center;gap:8px}
.quality-chip{background:#f3f4f6;color:var(--text);padding:3px 9px;border-radius:6px;font-weight:500;border:1px solid var(--border)}
.trend-chip{padding:3px 9px;border-radius:6px;font-weight:500;border:1px solid var(--border);background:#f3f4f6;color:var(--text)}
.trend-chip.trend-over{background:var(--warn-bg);border-color:#fde68a;color:#92400e}
.trend-chip.trend-under{background:var(--good-bg);border-color:#bbf7d0;color:#166534}
.chart-note{font-size:11px;color:var(--text-3);margin:6px 0 0}

/* KPI-bånd */
.kpi-band{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:14px 18px;margin-bottom:14px;display:grid;grid-template-columns:repeat(5,1fr);gap:0}
.kpi-cell{padding:0 14px;border-right:1px solid var(--border)}
.kpi-cell:first-child{padding-left:0}
.kpi-cell:last-child{border-right:none;padding-right:0}
.kpi-lbl{font-size:10px;color:var(--text-2);text-transform:uppercase;letter-spacing:.06em;font-weight:600}
.kpi-val{font-size:22px;font-weight:600;margin-top:2px}
.kpi-val small{font-size:12px;color:var(--text-2);font-weight:400}

/* Graf-kort */
.chart-card{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:16px 18px;margin-bottom:14px}
.chart-header{display:flex;justify-content:space-between;align-items:baseline;margin-bottom:8px;flex-wrap:wrap;gap:8px}
.chart-header h3{margin:0;font-size:15px;font-weight:600}
.chart-legend{font-size:11px;color:var(--text-2);display:flex;gap:12px;flex-wrap:wrap}
.chart-legend span{display:inline-flex;align-items:center;gap:5px}
.chart-legend .sw{width:10px;height:10px;border-radius:2px;display:inline-block}

/* Verdict-bånd over grafen */
.verdict-strip{display:flex;height:16px;border-radius:4px;overflow:hidden;margin-bottom:2px}
.verdict-strip .seg{flex:1;position:relative}
.verdict-strip .seg.sun{background:#86efac}
.verdict-strip .seg.partly{background:#fde68a}
.verdict-strip .seg.cloudy{background:#cbd5e1}
.verdict-strip .seg.rain{background:#93c5fd}
.verdict-strip .seg.night{background:#e5e7eb}

.chart-box{position:relative;width:100%;height:260px}

/* Beste vinduer */
.windows-card{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:16px 18px;margin-bottom:14px}
.windows-card h3{margin:0 0 10px;font-size:15px;font-weight:600}
.window-row{display:grid;grid-template-columns:60px 130px 1fr 55px;gap:12px;align-items:center;padding:8px 0;border-bottom:1px solid var(--border);font-size:13px}
.window-row:last-child{border-bottom:none}
.window-row .w-day{font-weight:600;text-transform:capitalize}
.window-row .w-range{color:var(--text-2)}
.window-row .w-bar{background:var(--good-bg-light);height:8px;border-radius:4px;overflow:hidden;border:1px solid #bbf7d0}
.window-row .w-bar .w-fill{height:100%;background:var(--good)}
.window-row .w-hours{text-align:right;color:var(--text-2);font-size:12px}

/* 7-dagers strip */
.daily-card{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:16px 18px;margin-bottom:14px}
.daily-card h3{margin:0 0 10px;font-size:15px;font-weight:600}
.daily-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:8px}
.daily-cell{background:#f9fafb;border:1px solid var(--border);border-radius:8px;padding:10px 12px;cursor:pointer;transition:all .15s;position:relative}
.daily-cell:hover{border-color:var(--accent);background:#f3f4f6}
.daily-cell.active{border-color:var(--accent);background:#eff6ff;box-shadow:0 0 0 1px var(--accent)}
.daily-cell .d-day{font-size:12px;color:var(--text-2);text-transform:capitalize;font-weight:500}
.daily-cell .d-icon-temp{display:flex;align-items:center;gap:6px;margin:4px 0 2px}
.daily-cell .d-icon{font-size:20px}
.daily-cell .d-temp{font-size:18px;font-weight:600}
.daily-cell .d-meta{font-size:11px;color:var(--text-2);line-height:1.45}
.daily-cell.google-dag{background:#fff;border-style:dashed}
.daily-cell.google-dag .d-temp{color:var(--wn3)}
.daily-cell .d-kilde{font-size:10.5px;color:var(--text-3);margin-top:4px}
.daily-cell .d-sun{font-size:11px;color:var(--warn);font-weight:500;margin-top:3px;display:flex;align-items:center;gap:3px}
.daily-cell .d-arrow{position:absolute;top:10px;right:10px;font-size:10px;color:var(--text-3);transition:transform .2s}
.daily-cell.active .d-arrow{transform:rotate(180deg);color:var(--accent)}

/* Detalj-panel for valgt dag */
.day-detail{display:none;margin-top:12px;padding:16px;background:#f9fafb;border:1px solid var(--border);border-radius:10px}
.day-detail.show{display:block}
.day-detail-header{display:flex;justify-content:space-between;align-items:baseline;margin-bottom:10px;flex-wrap:wrap;gap:8px}
.day-detail-header h4{margin:0;font-size:15px;font-weight:600}
.day-detail-close{background:none;border:none;color:var(--text-2);font-size:13px;cursor:pointer;padding:2px 6px;border-radius:4px}
.day-detail-close:hover{background:#e5e7eb}
.day-stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px;margin-bottom:14px}
.day-stat{background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:10px 12px}
.day-stat .ds-lbl{font-size:10px;color:var(--text-2);text-transform:uppercase;letter-spacing:.05em;font-weight:600}
.day-stat .ds-val{font-size:17px;font-weight:600;margin-top:2px}
.day-stat .ds-val small{font-size:11px;color:var(--text-2);font-weight:400}
.best6-banner{background:#dcfce7;border:1px solid #86efac;color:#15803d;padding:10px 14px;border-radius:8px;margin-bottom:12px;font-size:13px;display:flex;align-items:center;gap:8px}
.best6-banner strong{font-weight:600}
.day-chart-box{position:relative;width:100%;height:220px;background:var(--surface);border:1px solid var(--border);border-radius:8px;padding:10px}

/* Timesoversikt-tabell (kompakt) */
.hourly-card{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:16px 18px;margin-bottom:14px}
.hourly-card h3{margin:0 0 10px;font-size:15px;font-weight:600}
.hourly-table{width:100%;border-collapse:collapse;font-size:12.5px}
.hourly-table th{text-align:left;padding:6px 8px;color:var(--text-2);font-weight:500;text-transform:uppercase;font-size:10.5px;letter-spacing:.04em;border-bottom:1px solid var(--border)}
.hourly-table td{padding:6px 8px;border-bottom:1px solid #f3f4f6}
.hourly-table tr:last-child td{border-bottom:none}
.hourly-table tr.row-good td{background:rgba(134,239,172,.12)}
.hourly-table tr.row-night td{background:rgba(203,213,225,.14)}
.hourly-table .time-cell{white-space:nowrap;font-weight:500}
.hourly-table .num{text-align:right;font-variant-numeric:tabular-nums}
.hourly-table .wn3-cell{color:var(--wn3);white-space:nowrap}
/* ---------- WEATHERNEXT ---------- */
.wn3-toggle{display:inline-flex;align-items:center;gap:6px;font-size:12px;color:var(--text-2);cursor:pointer;user-select:none}
.wn3-toggle input{accent-color:var(--wn3);margin:0}
.wn3-meta{font-size:12px;color:var(--text-2);margin:4px 0 10px;display:flex;flex-wrap:wrap;gap:6px 14px}
.wn3-meta b{color:var(--text);font-weight:600}
.wn3-box{position:relative;width:100%;height:300px}
.wn3-days{width:100%;border-collapse:collapse;font-size:12.5px;margin-top:14px}
.wn3-days th{text-align:left;padding:6px 8px;color:var(--text-2);font-weight:500;text-transform:uppercase;font-size:10.5px;letter-spacing:.04em;border-bottom:1px solid var(--border)}
.wn3-days td{padding:6px 8px;border-bottom:1px solid #f3f4f6;font-variant-numeric:tabular-nums;white-space:nowrap}
.wn3-days td.num,.wn3-days th.num{text-align:right}
.wn3-bar{display:inline-block;height:6px;border-radius:3px;background:var(--wn3-light);vertical-align:middle;margin-left:6px}
.wn3-foot{font-size:11px;color:var(--text-3);margin:10px 0 0}
/* ---------- YR + GOOGLE SAMMEN ---------- */
.enighet{display:none;align-items:flex-start;gap:10px;padding:10px 14px;border-radius:10px;margin:0 0 14px;font-size:13px;border:1px solid var(--border);background:var(--surface)}
.enighet.enig{border-color:#bbf7d0;background:var(--good-bg-light);color:#166534}
.enighet.uenig{border-color:#fde68a;background:#fffbeb;color:#92400e}
.enighet .ik{font-size:16px;line-height:1.2}
.enighet ul{margin:4px 0 0;padding-left:18px}
.enighet .kilde{font-size:11px;color:var(--text-3);margin-top:4px}
.d-enig{font-size:11px;margin-top:4px;color:var(--good)}
.d-enig.uenig{color:#b45309}
.d-enig.google{color:#0d9488}
.hourly-table .uenig-cell{color:#b45309;white-space:nowrap}
.hourly-table .enig-cell{color:var(--good)}
#wn3Card summary{cursor:pointer;list-style:none;display:flex;align-items:center;gap:8px}
#wn3Card summary::-webkit-details-marker{display:none}
#wn3Card summary h3{margin:0;font-size:15px;font-weight:600}
#wn3Card summary .pil{color:var(--text-3);font-size:12px;transition:transform .15s}
#wn3Card details[open] summary .pil{transform:rotate(90deg)}

/* Kollapsbar oversikts-seksjon */
.overview-card{background:var(--surface);border:1px solid var(--border);border-radius:12px;padding:0;margin-bottom:14px;overflow:hidden}
.overview-summary{padding:12px 18px;cursor:pointer;display:flex;justify-content:space-between;align-items:center;font-size:13px;color:var(--text-2);user-select:none}
.overview-summary:hover{background:#f9fafb}
.overview-summary .arrow{transition:transform .2s}
.overview-card[open] .overview-summary .arrow{transform:rotate(90deg)}
.overview-body{padding:0 18px 16px}
.overview-table{width:100%;border-collapse:collapse;font-size:13px}
.overview-table th,.overview-table td{padding:8px 6px;border-bottom:1px solid var(--border);text-align:left}
.overview-table th{color:var(--text-2);font-weight:500;font-size:11px;text-transform:uppercase;letter-spacing:.04em}
.overview-table td.temp{text-align:right;white-space:nowrap;font-weight:600}
.overview-table td.day{text-align:center;white-space:nowrap}
.risk{padding:3px 8px;border-radius:6px;font-size:11px;font-weight:600;display:inline-flex;align-items:center;gap:4px}
.risk.ok{background:var(--good-bg);color:var(--good)}
.risk.mid{background:var(--warn-bg);color:var(--warn)}
.risk.high{background:var(--bad-bg);color:var(--bad)}
.muted{color:var(--text-3)}

@media(max-width:700px){
  .kpi-band{grid-template-columns:repeat(2,1fr);gap:10px}
  .kpi-cell{border-right:none;padding:0}
  .kpi-cell:nth-child(odd){border-right:1px solid var(--border);padding-right:10px}
  .kpi-cell:nth-child(even){padding-left:10px}
  .kpi-val{font-size:18px}
  .window-row{grid-template-columns:48px 1fr 40px;grid-template-rows:auto auto;gap:6px 10px}
  .window-row .w-range{grid-column:2;grid-row:1}
  .window-row .w-bar{grid-column:2;grid-row:2}
  .window-row .w-hours{grid-column:3;grid-row:1/3;align-self:center}
  .hourly-table th:nth-child(5),.hourly-table td:nth-child(5){display:none}
  .hourly-table th:nth-child(6),.hourly-table td:nth-child(6){display:none}
  .result-header{flex-direction:column}
  .verdict-banner{width:100%}
}
</style>
</head>
<body>
<div class="wrap">

  <!-- Søke-kort -->
  <div class="search-card">
    <h1>🌤️ Værvarsel for aktiviteter</h1>
    <p class="sub">Bruk posisjon eller søk sted. Grafen viser døgnet i dag (00:00–23:59), med historikk fram til nå og prognose videre i døgnet.</p>
    <div class="search-row">
      <button class="btn btn-primary" id="geoBtn">📍 Bruk min posisjon</button>
      <input id="placeInput" placeholder="Søk sted, f.eks. Bergen sentrum"/>
      <button class="btn btn-secondary" id="searchBtn">Søk</button>
    </div>
    <div id="status"></div>
    <div id="suggestions" class="chips"></div>
  </div>

  <!-- Resultater (skjult til data er lastet) -->
  <div id="results">

    <!-- AI-oppsummering: kort sikt og fremover (Yr i Norge, Open-Meteo ellers) -->
    <div class="ai-box" id="aiBox" hidden>
      <p id="aiKort"></p>
      <p class="ai-frem" id="aiFrem" hidden></p>
      <p class="ai-frem" id="aiKlaer" hidden></p>
      <div class="ai-kilde">Oppsummert av AI (Claude). <a id="fullLink" href="#">Se fullt varsel med dager fremover ›</a></div>
    </div>

    <!-- Header med verdict -->
    <div class="result-header">
      <div>
        <div class="place-label">Posisjon</div>
        <div class="place-name" id="placeName">—</div>
        <div class="place-coords" id="placeCoords"></div>
        <div class="updated" id="updated"></div>
        <div class="updated" id="kildeInfo"></div>
      </div>
      <div class="verdict-banner" id="verdictBanner">
        <div class="verdict-icon" id="verdictIcon">☀️</div>
        <div>
          <div class="verdict-label">Verdikt i dag</div>
          <div class="verdict-text" id="verdictText">—</div>
        </div>
      </div>
    </div>

    <div class="quality" id="quality"></div>

    <div class="enighet" id="enighet"></div>

    <p style="margin:12px 0 20px"><a href="/ver/sammenlign" style="color:inherit">🌦️ Sammenlign Yr og Google for Bergen og Kvamskogen →</a></p>

    <!-- Hovedgraf: 24 timer -->
    <div class="chart-card">
      <div class="chart-header">
        <h3>I dag: 00:00–23:59</h3>
        <div class="chart-legend">
          <span><span class="sw" style="background:#86efac"></span>Sol</span>
          <span><span class="sw" style="background:#fde68a"></span>Lettskyet</span>
          <span><span class="sw" style="background:#cbd5e1"></span>Overskyet</span>
          <span><span class="sw" style="background:#93c5fd"></span>Nedbør</span>
          <span><span class="sw" style="background:var(--temp)"></span>Temperatur</span>
          <span><span class="sw" style="background:var(--rain)"></span>Nedbør (mm)</span>
          <span><span class="sw" style="background:var(--rain-light)"></span>Usikkerhet (maks)</span>
          <span><span class="sw" style="background:var(--rain-exp);border-radius:50%"></span>Varslet i går</span>
          <span><span class="sw" style="background:#e5e7eb;border:1px dashed #64748b"></span>Vind (stiplet linje)</span>
          <span id="uenigLegend" style="display:none"><span class="sw" style="background:rgba(245,158,11,.35)"></span><span class="kilde-navn">Yr</span> og Google uenige</span>
        </div>
      </div>
      <p class="chart-note" id="chartNote">Før NÅ-linjen viser søylene hva som faktisk kom; den lilla linjen viser hva varselet sa i går for de samme timene. Etter NÅ-linjen er søylene prognose.</p>
      <div class="verdict-strip" id="verdictStrip" title="Værtype per time"></div>
      <div class="chart-box">
        <canvas id="mainChart" role="img" aria-label="Kombinert graf over temperatur, nedbør og vind for dagens døgn."></canvas>
      </div>
    </div>

    <!-- KPI-bånd -->
    <div class="kpi-band" id="kpiBand"></div>

    <!-- Beste vinduer -->
    <div class="windows-card" id="windowsCard" style="display:none">
      <h3>Beste vinduer med fint vær (2+ timer)</h3>
      <div id="windowsList"></div>
    </div>

    <!-- 7-dagers strip -->
    <div class="daily-card" id="dailyCard" style="display:none">
      <h3>Kommende dager</h3>
      <div class="daily-grid" id="dailyGrid"></div>
      <div class="day-detail" id="dayDetail">
        <div class="day-detail-header">
          <h4 id="dayDetailTitle">—</h4>
          <button class="day-detail-close" id="dayDetailClose">✕ Lukk</button>
        </div>
        <div class="best6-banner" id="best6Banner" style="display:none"></div>
        <div class="enighet" id="dagEnighet"></div>
        <div class="day-stats" id="dayStats"></div>
        <div class="chart-legend" id="dayLegend" style="display:none;margin:0 0 6px">
          <span class="yr-leg"><span class="sw" style="background:#ea580c"></span><span class="kilde-navn">Yr</span> temp</span>
          <span><span class="sw" style="background:#0d9488"></span>Google temp</span>
          <span><span class="sw" style="background:rgba(13,148,136,.2)"></span>Google 80 % sikker</span>
          <span class="yr-leg"><span class="sw" style="background:rgba(37,99,235,.75)"></span><span class="kilde-navn">Yr</span> regn</span>
          <span><span class="sw" style="background:rgba(13,148,136,.7)"></span>Google regn</span>
          <span class="yr-leg"><span class="sw" style="background:rgba(245,158,11,.85)"></span>Uenige</span>
        </div>
        <div class="day-chart-box">
          <canvas id="dayChart" role="img" aria-label="Timesdetaljer for valgt dag"></canvas>
        </div>
      </div>
    </div>

    <!-- Google WeatherNext 3: 15 døgn med usikkerhet -->
    <div class="chart-card" id="wn3Card" style="display:none">
     <details id="wn3Details">
      <summary><span class="pil">▶</span><h3>Google sitt varsel i detalj: 15 døgn med usikkerhet</h3></summary>
      <div class="chart-header" style="margin-top:10px">
        <div class="chart-legend">
          <span><span class="sw" style="background:var(--wn3)"></span>Temperatur (snitt)</span>
          <span><span class="sw" style="background:rgba(13,148,136,.35)"></span>50 % sikker (p25–p75)</span>
          <span><span class="sw" style="background:rgba(13,148,136,.14)"></span>80 % sikker (p10–p90)</span>
          <span><span class="sw" style="background:var(--rain)"></span>Nedbør (snitt)</span>
          <span><span class="sw" style="background:var(--rain-light)"></span>Nedbør p90</span>
          <span><span class="sw" style="background:#e5e7eb;border:1px dashed #64748b"></span>Vind</span>
        </div>
      </div>
      <div class="wn3-meta" id="wn3Meta"></div>
      <div class="wn3-box"><canvas id="wn3Chart" role="img" aria-label="WeatherNext 3: temperatur med usikkerhetsbånd, nedbør og vind for 15 døgn."></canvas></div>
      <div style="overflow:auto">
        <table class="wn3-days">
          <thead><tr>
            <th>Dag</th>
            <th class="num">Temp min–maks</th>
            <th class="num">Nedbør</th>
            <th class="num">Høyt anslag</th>
            <th class="num">Maks vind</th>
            <th class="num">Skydekke dag</th>
            <th class="num">Sol</th>
            <th class="num">Trykk</th>
          </tr></thead>
          <tbody id="wn3DaysBody"></tbody>
        </table>
      </div>
      <p class="wn3-foot" id="wn3Foot"></p>
     </details>
    </div>

    <!-- Detaljert timesoversikt (beholdt som tabell, mer kompakt) -->
    <div class="hourly-card" id="hourlyCard" style="display:none">
      <h3 id="hourlyTitle">Detaljert timesoversikt</h3>
      <div style="overflow:auto">
        <table class="hourly-table">
          <thead><tr>
            <th>Tid</th>
            <th class="num"><span class="yr-lbl"><span class="kilde-navn">Yr</span> </span>Temp</th>
            <th class="num"><span class="yr-lbl"><span class="kilde-navn">Yr</span> </span>Nedbør</th>
            <th class="num">Vind/kast</th>
            <th>Retning</th>
            <th>Vurdering</th>
            <th class="wn3-col" style="display:none">Google</th>
          </tr></thead>
          <tbody id="hourlyBody"></tbody>
        </table>
      </div>
    </div>

  </div>

  <!-- Rask oversikt (kollapsbar, nederst) -->
  <details class="overview-card">
    <summary class="overview-summary">
      <span>🗺️ Rask oversikt – 5 norske byer</span>
      <span class="arrow">▶</span>
    </summary>
    <div class="overview-body">
      <table class="overview-table">
        <thead>
          <tr>
            <th>Sted</th>
            <th>Nå</th>
            <th>I dag</th>
            <th>I morgen</th>
            <th>+2d</th>
            <th>+3d</th>
            <th>Vurdering</th>
          </tr>
        </thead>
        <tbody id="overviewBody">
          <tr><td colspan="7" class="muted">Laster oversikt …</td></tr>
        </tbody>
      </table>
    </div>
  </details>

</div>

<script>
// ============================================================
// Hjelpefunksjoner
// ============================================================
const statusEl=document.getElementById('status');
const suggestionsEl=document.getElementById('suggestions');
const placeInput=document.getElementById('placeInput');
const overviewBody=document.getElementById('overviewBody');
const overviewPlaces=[
  {name:'Bergen',lat:60.39299,lon:5.32415},
  {name:'Oslo',lat:59.91387,lon:10.75225},
  {name:'Trondheim',lat:63.4305,lon:10.3951},
  {name:'Kristiansand',lat:58.1467,lon:7.9956},
  {name:'Tromsø',lat:69.6492,lon:18.9553},
];

function fmtLocal(iso,opt={hour:'2-digit',minute:'2-digit'}){return new Date(iso).toLocaleString('no-NO',opt);}

function weatherEmoji(symbol){
  const s=String(symbol||'').toLowerCase();
  const isNight=s.includes('night') || s.includes('polartwilight');
  if(s.includes('thunder')) return '⛈️';
  if(s.includes('sleet')) return '🌨️';
  if(s.includes('snow')) return '❄️';
  if(!isNight && (s.startsWith('lightrainshowers')||s.startsWith('rainshowers'))) return '🌦️';
  if(s.includes('rainshowers')||s.includes('heavyrain')||s.includes('rain')) return '🌧️';
  if(s.includes('fog')) return '🌫️';
  if(s.includes('partlycloudy')) return isNight ? '🌙☁️' : '⛅';
  if(s.includes('cloudy')) return '☁️';
  if(s.includes('clearsky')||s.includes('fair')) return isNight ? '🌙' : '☀️';
  if(isNight) return '🌙';
  return '🌤️';
}

// Dagssymbol. Litt regn på en ellers solrik dag skal ikke se ut som en regnværsdag:
// regnsymbol først når det regner mye eller lenge, ellers sol med byger.
function dagIkon(x){
  const sun=x.sun_hours ?? 0;
  const regn=x.rain_total ?? 0;
  const vate=x.wet_hours ?? 0;
  if((x.gust_max??0)>=15) return '🌬️';
  if(regn>=5 || vate>=5 || (regn>=1 && sun<3)) return '🌧️';
  if(regn>=0.5) return sun>=3 ? '🌦️' : '🌧️';
  if(sun>=7) return '☀️';
  if(sun>=4) return '🌤️';
  if(sun>=2) return '⛅';
  return '☁️';
}

function windArrow(deg){
  if(deg==null || Number.isNaN(Number(deg))) return '•';
  const dirs=['↑','↗','→','↘','↓','↙','←','↖'];
  const idx=Math.round((Number(deg)%360)/45)%8;
  return dirs[idx];
}

function windStrengthIcon(speed){
  const s=Number(speed||0);
  if(s>=12) return '●';
  if(s>=7) return '◍';
  return '◌';
}

function setStatus(t){statusEl.textContent=t||'';}

function weatherStripBucket(hour){
  const h=new Date(hour.time).getHours();
  if(h<6 || h>=22) return 'night';
  const rain=Number(hour.rain||0);
  const s=String(hour.symbol||'').toLowerCase();
  if(rain>=0.2 || s.includes('rain') || s.includes('sleet') || s.includes('snow')) return 'rain';
  if(s.includes('clearsky') || s.includes('fair')) return 'sun';
  if(s.includes('partlycloudy')) return 'partly';
  return 'cloudy';
}

function weatherStripLabel(bucket){
  if(bucket==='sun') return 'Sol';
  if(bucket==='partly') return 'Lettskyet';
  if(bucket==='cloudy') return 'Overskyet';
  if(bucket==='rain') return 'Nedbør';
  return 'Natt';
}

// Kategoriser en enkelttimes "activity"-tekst til verdict-bøtte
function verdictBucket(activity, timeIso){
  const a=String(activity||'').toLowerCase();
  const h=new Date(timeIso).getHours();
  if(h<6 || h>=22) return 'night';
  if(a.includes('bra for')||a.includes('fint')||a.includes('flott')) return 'good';
  if(a.includes('krevende')||a.includes('storm')||a.includes('kraftig')||a.includes('unngå')) return 'bad';
  return 'ok';
}

function overallVerdict(hourly){
  // Bare prognose-timer (ikke historikk) og bare dagtimer (6-22)
  const day=hourly.filter(h=>{
    if(h.is_history) return false;
    const hr=new Date(h.time).getHours();
    return hr>=6 && hr<22;
  });
  const buckets={good:0,ok:0,bad:0};
  day.forEach(h=>{
    const b=verdictBucket(h.activity,h.time);
    if(b==='good') buckets.good++;
    else if(b==='bad') buckets.bad++;
    else if(b==='ok') buckets.ok++;
  });
  const total=buckets.good+buckets.ok+buckets.bad || 1;
  if(buckets.bad/total>0.3) return {cls:'bad',icon:'⚠️',text:'Krevende forhold – vurder inne'};
  if(buckets.good/total>0.4) return {cls:'good',icon:'☀️',text:'Bra for uteaktivitet'};
  return {cls:'warn',icon:'⛅',text:'Greit utevær – følg med'};
}

function dayCell(d){
  if(!d) return '–';
  const icon=(d.gust_max ?? 0) >= 15 ? '🌬️' : (d.rain_total ?? 0) >= 1.5 ? '🌧️' : '☀️';
  const maxTemp=d.temp_max ?? '–';
  return `${icon} ${maxTemp}°`;
}
function riskTag(d){
  const s=d.summary||{};
  if((s.max_gust_24h ?? 0) >= 16 || (s.rain_24h ?? 0) >= 12) return '<span class="risk high">🔴 Krevende</span>';
  if((s.max_gust_24h ?? 0) >= 11 || (s.rain_24h ?? 0) >= 5) return '<span class="risk mid">🟡 Følg med</span>';
  return '<span class="risk ok">🟢 Bra</span>';
}

// ============================================================
// Hovedrendering
// ============================================================
let mainChart=null;
let KILDE='Yr';

async function loadForecast(lat,lon,name){
  setStatus('Henter varsel …');
  try{
    const r=await fetch(`/ver/api/aktivt-varsel?lat=${lat}&lon=${lon}&sted=${encodeURIComponent(name||'Valgt sted')}`);
    const d=await r.json();
    if(!r.ok){setStatus(d.error||'Feil');return;}
    // Glem Google-varselet for forrige sted FØR nytt sted tegnes. Ellers ble
    // WeatherNext for Bergen sammenlignet med Yr for f.eks. Alicante time for time.
    wn3Req++; wn3=null; wn3ByHour=null;
    renderData(d);
    cachePlace(d.coords?.lat ?? lat, d.coords?.lon ?? lon, d.sted || name || 'Valgt sted');
    loadAI(d.coords?.lat ?? lat, d.coords?.lon ?? lon, d.sted || name || 'Valgt sted');
    setStatus('');
    loadWN3(d.coords?.lat ?? lat, d.coords?.lon ?? lon);
  }catch(e){
    setStatus('Kunne ikke hente varsel.');
  }
}

function renderData(d){
  lastData=d;
  yrDagAntall=null;
  document.getElementById('results').style.display='block';

  // Header
  document.getElementById('placeName').textContent=d.sted;
  KILDE=(d.kilde&&d.kilde.navn)||'Yr';
  document.querySelectorAll('.kilde-navn').forEach(e=>e.textContent=KILDE);
  const kEl=document.getElementById('kildeInfo');
  if(kEl) kEl.textContent=d.kilde?`Varsel: ${d.kilde.navn} (${d.kilde.modell})`:'';
  document.getElementById('placeCoords').textContent=`${d.coords.lat.toFixed(4)}° N, ${d.coords.lon.toFixed(4)}° Ø`;
  document.getElementById('updated').textContent=`Oppdatert ${new Date(d.hentet).toLocaleString('no-NO',{hour:'2-digit',minute:'2-digit',day:'2-digit',month:'2-digit'})}`;

  // Verdict-banner
  const v=overallVerdict(d.hourly||[]);
  const banner=document.getElementById('verdictBanner');
  banner.className='verdict-banner '+v.cls;
  document.getElementById('verdictIcon').textContent=v.icon;
  document.getElementById('verdictText').textContent=v.text;

  // Kvalitet
  const pt=d.precip_trend;
  let trendChip='';
  if(pt){
    const cls=pt.direction==='over'?'trend-over':(pt.direction==='under'?'trend-under':'');
    const pil=pt.direction==='over'?'▲':(pt.direction==='under'?'▼':'≈');
    const fortegn=pt.diff_mm>0?'+':'';
    trendChip=`<span class="trend-chip ${cls}" title="${pt.text}">${pil} ${pt.label}: ${pt.actual_mm} mm hittil i dag mot ${pt.expected_mm} mm varslet (${fortegn}${pt.diff_mm} mm)</span>`;
  }
  document.getElementById('quality').innerHTML=`<span class="quality-chip">Kvalitet ${d.quality.score}/5 · ${d.quality.label}</span>${trendChip}<span>${d.quality.reason||''}</span>`;

  // Si tydelig hvor «faktisk»-tallene kommer fra: målestasjon eller modell.
  const st=d.obs_station;
  const kilde=st
    ? `Før NÅ-linjen viser søylene <strong>målt</strong> nedbør fra ${st.navn} (${st.km} km unna). Den lilla linjen viser hva varselet sa i går for de samme timene. Etter NÅ-linjen er søylene prognose.`
    : 'Før NÅ-linjen viser søylene beregnet nedbør (ingen målestasjon i nærheten). Den lilla linjen viser hva varselet sa i går for de samme timene. Etter NÅ-linjen er søylene prognose.';
  document.getElementById('chartNote').innerHTML=kilde;

  // KPI-bånd
  const s=d.summary;
  document.getElementById('kpiBand').innerHTML=`
    <div class="kpi-cell"><div class="kpi-lbl">Nåtemp</div><div class="kpi-val">${s.temp_now}°</div></div>
    <div class="kpi-cell"><div class="kpi-lbl">Min/maks 24t</div><div class="kpi-val">${s.temp_min_24h}° / ${s.temp_max_24h}°</div></div>
    <div class="kpi-cell"><div class="kpi-lbl">Nedbør 24t</div><div class="kpi-val">${s.rain_24h}<small> mm</small></div></div>
    <div class="kpi-cell"><div class="kpi-lbl">Maks vind</div><div class="kpi-val">${s.max_wind_24h}<small> m/s</small></div></div>
    <div class="kpi-cell"><div class="kpi-lbl">Maks kast</div><div class="kpi-val">${s.max_gust_24h}<small> m/s</small></div></div>
  `;

  // hourly inneholder døgnet i dag (00-23) med historikk + prognose.
  const hourly=(d.hourly||[]);
  const hourlyForward=hourly.filter(h=>!h.is_history);
  const strip=document.getElementById('verdictStrip');
  strip.innerHTML=hourly.map(h=>{
    const b=weatherStripBucket(h);
    const label=`kl ${new Date(h.time).getHours()}:00 – ${weatherStripLabel(b)}`;
    return `<div class="seg ${b}" title="${label}"></div>`;
  }).join('');

  lastHourly=hourly;
  drawMainChart(hourly);

  // Beste vinduer (rangert liste)
  const win=d.fine_windows||[];
  const winCard=document.getElementById('windowsCard');
  if(win.length){
    winCard.style.display='block';
    const maxHours=Math.max(...win.map(w=>w.hours),1);
    document.getElementById('windowsList').innerHTML=win.map(w=>{
      const day=new Date(w.start).toLocaleDateString('no-NO',{weekday:'short'});
      const range=`${fmtLocal(w.start,{hour:'2-digit',minute:'2-digit'})}–${fmtLocal(w.end,{hour:'2-digit',minute:'2-digit'})}`;
      const pct=Math.round(w.hours/maxHours*100);
      return `<div class="window-row">
        <div class="w-day">${day}</div>
        <div class="w-range">${range}</div>
        <div class="w-bar"><div class="w-fill" style="width:${pct}%"></div></div>
        <div class="w-hours">${w.hours} t</div>
      </div>`;
    }).join('');
  }else{
    winCard.style.display='block';
    document.getElementById('windowsList').innerHTML='<div class="muted" style="padding:8px 0">Ingen tydelige finværsvinduer funnet enda.</div>';
  }

  // 7-dagers strip
  const daily=d.daily||[];
  document.getElementById('dailyCard').style.display='block';
  // Lukk evt. åpen detalj-panel ved ny data-lasting
  document.getElementById('dayDetail').classList.remove('show');
  document.querySelectorAll('.daily-cell.active').forEach(el=>el.classList.remove('active'));

  document.getElementById('dailyGrid').innerHTML=daily.map((x,idx)=>{
    const day=new Date(x.date).toLocaleDateString('no-NO',{weekday:'short',day:'numeric',month:'short'});
    const sun=x.sun_hours ?? 0;
    const icon=dagIkon(x);
    const sunStr=sun>0?`☀️ ${sun} soltimer`:`☁️ ingen sol`;
    return `<div class="daily-cell" data-day-idx="${idx}">
      <span class="d-arrow">▼</span>
      <div class="d-day">${day}</div>
      <div class="d-icon-temp"><span class="d-icon">${icon}</span><span class="d-temp">${x.temp_max??'–'}°</span></div>
      <div class="d-meta">${x.temp_min??'–'}° · ${x.rain_total} mm</div>
      <div class="d-sun">${sunStr}</div>
    </div>`;
  }).join('');

  renderDagEnighet();
  renderEnighet();

  // Klikk-handlere for daglig-celler
  document.querySelectorAll('.daily-cell').forEach(cell=>{
    cell.addEventListener('click',()=>{
      const idx=Number(cell.dataset.dayIdx);
      const wasActive=cell.classList.contains('active');
      document.querySelectorAll('.daily-cell.active').forEach(el=>el.classList.remove('active'));
      if(wasActive){
        document.getElementById('dayDetail').classList.remove('show');
        return;
      }
      cell.classList.add('active');
      showDayDetail(daily[idx]);
      const dayLabel=new Date(daily[idx].date).toLocaleDateString('no-NO',{weekday:'long',day:'numeric',month:'short'});
      renderHourlyTable(daily[idx].hours||[], dayLabel);
    });
  });

  // Timesoversikt (kompakt tabell, beholdt for de som vil ha detaljer)
  document.getElementById('hourlyCard').style.display='block';
  const defaultDay=daily[0];
  if(defaultDay){
    const label=new Date(defaultDay.date).toLocaleDateString('no-NO',{weekday:'long',day:'numeric',month:'short'});
    renderHourlyTable(defaultDay.hours||[], label);
  }else{
    renderHourlyTable(hourlyForward, 'neste døgn');
  }
}

function renderHourlyTable(hours,titleLabel){
  lastTable={hours,titleLabel};
  const futureHours=(hours||[]).filter(h=>!h.is_history);
  const kunGoogle=futureHours.length>0 && futureHours.every(h=>h.kilde==='google');
  const visWn3=!!wn3ByHour && !kunGoogle;
  document.querySelectorAll('.wn3-col').forEach(el=>el.style.display=visWn3?'':'none');
  document.querySelectorAll('.yr-lbl').forEach(el=>el.style.display=visWn3?'':'none');
  document.getElementById('hourlyTitle').textContent=`Detaljert timesoversikt – ${titleLabel}`;
  document.getElementById('hourlyBody').innerHTML=futureHours.map(h=>{
    const b=verdictBucket(h.activity,h.time);
    const rowClass=b==='good'?'row-good':(b==='night'?'row-night':'');
    const rainRange=(h.rain_min!=null&&h.rain_max!=null)?` <span class="muted">(${h.rain_min}–${h.rain_max})</span>`:'';
    const rainProb=(h.rain_prob!=null && h.rain_prob>0)?` <span class="muted">(${h.rain_prob}%)</span>`:'';
    const windBadge=`${windStrengthIcon(h.wind)} ${h.wind} m/s`+(h.gust!=null?` <span class="muted">(kast ${h.gust})</span>`:'');
    return `<tr class="${rowClass}">
      <td class="time-cell">${weatherEmoji(h.symbol)} kl. ${fmtLocal(h.time,{hour:'2-digit',minute:'2-digit'})}</td>
      <td class="num">${h.temp??'–'}°</td>
      <td class="num">${h.rain ?? 0} mm${rainProb}${rainRange}</td>
      <td class="num">${windBadge}</td>
      <td>${windArrow(h.wind_deg)} ${h.wind_dir||'–'}</td>
      <td>${h.activity||''}</td>
      ${visWn3?enighetCell(h):''}
    </tr>`;
  }).join('');
}

// ============================================================
// Dag-detaljer (expand-panel)
// ============================================================
let dayChart=null;

function showDayDetail(day){
  const panel=document.getElementById('dayDetail');
  const title=new Date(day.date).toLocaleDateString('no-NO',{weekday:'long',day:'numeric',month:'long'});
  document.getElementById('dayDetailTitle').textContent=title;

  // Statistikk-kort. Med Google: samme snitt som grafen, med Yr og Google under.
  let tempTxt=`${day.temp_min}° – ${day.temp_max}°`, regnTxt=`${day.rain_total}<small> mm</small>`, tempKilde='', regnKilde='';
  const hs=(day.hours||[]);
  const sm=hs.map(h=>({h,s:sammenlign(h)}));
  if(sm.some(x=>x.s)){
    const temps=sm.map(x=>x.s?x.s.komb.temp:x.h.temp).filter(v=>v!=null);
    const regn=sm.reduce((a,x)=>a+(x.s?x.s.komb.regn:(x.h.rain??0)),0);
    const yrR=sm.reduce((a,x)=>a+(x.s?x.s.yr.regn:0),0), gR=sm.reduce((a,x)=>a+(x.s?(x.s.g.regn??0):0),0);
    const yrT=sm.filter(x=>x.s).map(x=>x.s.yr.temp), gT=sm.filter(x=>x.s).map(x=>x.s.g.temp);
    tempTxt=`${f1(Math.min(...temps))}° – ${f1(Math.max(...temps))}°`;
    regnTxt=`${f1(regn)}<small> mm</small>`;
    tempKilde=`<div class="muted" style="font-size:11px">${KILDE} maks ${f1(Math.max(...yrT))}° · Google ${f1(Math.max(...gT))}°</div>`;
    regnKilde=`<div class="muted" style="font-size:11px">${KILDE} ${f1(yrR)} · Google ${f1(gR)} mm</div>`;
  }
  document.getElementById('dayStats').innerHTML=`
    <div class="day-stat"><div class="ds-lbl">Temperatur</div><div class="ds-val">${tempTxt}</div>${tempKilde}</div>
    <div class="day-stat"><div class="ds-lbl">Nedbør totalt</div><div class="ds-val">${regnTxt}</div>${regnKilde}</div>
    <div class="day-stat"><div class="ds-lbl">Soltimer</div><div class="ds-val">${day.sun_hours ?? '–'}<small> t</small></div></div>
    <div class="day-stat"><div class="ds-lbl">Maks vind</div><div class="ds-val">${day.wind_max ?? '–'}<small> m/s</small></div></div>
    <div class="day-stat"><div class="ds-lbl">Maks kast</div><div class="ds-val">${day.gust_max ?? '–'}<small> m/s</small></div></div>
  `;

  // Beste 6-timers blokk
  const b6=day.best_6h;
  const banner=document.getElementById('best6Banner');
  if(b6){
    const sh=String(b6.start_hour).padStart(2,'0');
    const eh=String(b6.end_hour).padStart(2,'0');
    banner.innerHTML=`🎯 <strong>Beste 6-timers vindu:</strong> kl. ${sh}:00–${eh}:00 · snitt ${b6.avg_temp}°, ${b6.total_rain} mm nedbør, vind opp til ${b6.max_wind} m/s`;
    banner.style.display='flex';
  }else{
    banner.style.display='none';
  }

  // Timesgraf for dagen
  lastDay=day;
  renderDagDetaljEnighet();
  drawDayChart(day.hours||[], b6);

  panel.classList.add('show');
  panel.scrollIntoView({behavior:'smooth',block:'nearest'});
}

function drawDayChart(hours,b6){
  const labels=hours.map(h=>String(new Date(h.time).getHours()).padStart(2,'0'));
  // På en enkelt dag vises Yr og Google side om side time for time: avstanden
  // mellom dem, og Googles eget usikkerhetsbånd, sier noe om hvor sikkert varselet er.
  const samm=hours.map(h=>sammenlign(h));
  const kunGoogle=hours.length>0 && hours.every(h=>h.kilde==='google');
  const gw=hours.map(h=>{const t=new Date(h.time).getTime(); return t>=Date.now()-3600000?wn3At(h.time):null;});
  const medGoogle=samm.some(Boolean) || kunGoogle;
  const temp=hours.map(h=>kunGoogle?null:h.temp);
  const rain=hours.map(h=>kunGoogle?null:(h.rain ?? 0));
  const wind=hours.map(h=>h.wind ?? 0);
  const gTemp=gw.map(w=>w?.temp?.mean ?? null);
  const gP10=gw.map(w=>w?.temp?.p10 ?? null);
  const gP90=gw.map(w=>w?.temp?.p90 ?? null);
  const gRain=gw.map(w=>w?.regn ? w.regn.mean : null);
  document.getElementById('dayLegend').style.display=medGoogle?'flex':'none';
  document.querySelectorAll('#dayLegend .yr-leg').forEach(el=>el.style.display=kunGoogle?'none':'');

  // Custom plugin: marker beste 6t-blokk med grønn bakgrunn
  let startIdx=-1;
  if(b6){
    startIdx=hours.findIndex(h=>new Date(h.time).getHours()===b6.start_hour);
  }
  const symbolPlugin={
    id:'weatherSymbols',
    afterDraw(chart){
      const xScale=chart.scales.x;
      const yArea=chart.chartArea;
      const ctx=chart.ctx;
      ctx.save();
      ctx.textAlign='center';
      ctx.textBaseline='middle';
      ctx.font='16px -apple-system, "Segoe UI Emoji", "Apple Color Emoji", sans-serif';
      hours.forEach((h,idx)=>{
        const x=xScale.getPixelForValue(idx);
        ctx.fillText(weatherEmoji(h.symbol), x, yArea.top-12);
      });
      ctx.restore();
    }
  };
  const best6Plugin={
    id:'best6Box',
    beforeDatasetsDraw(chart){
      const xScale=chart.scales.x;
      const yArea=chart.chartArea;
      const bredde=(xScale.getPixelForValue(1)-xScale.getPixelForValue(0));
      const ctx=chart.ctx;
      ctx.save();
      if(startIdx>=0){
        const x1=xScale.getPixelForValue(startIdx)-bredde/2;
        const x2=xScale.getPixelForValue(startIdx+5)+bredde/2;
        ctx.fillStyle='rgba(134,239,172,0.25)';
        ctx.fillRect(x1, yArea.top, x2-x1, yArea.bottom-yArea.top);
      }
      // Timer der Yr og Google er uenige: gul stripe nederst i grafen.
      samm.forEach((sm,i)=>{
        if(!sm||!sm.uenig) return;
        ctx.fillStyle='rgba(245,158,11,0.85)';
        ctx.fillRect(xScale.getPixelForValue(i)-bredde/2+1, yArea.bottom-4, bredde-2, 4);
        ctx.fillStyle='rgba(245,158,11,0.10)';
        ctx.fillRect(xScale.getPixelForValue(i)-bredde/2, yArea.top, bredde, yArea.bottom-yArea.top-4);
      });
      ctx.restore();
    }
  };

  const ctx=document.getElementById('dayChart').getContext('2d');
  if(dayChart) dayChart.destroy();

  const googleSett=medGoogle?[
    {type:'line',label:'Google p10',data:gP10,borderWidth:0,pointRadius:0,pointHoverRadius:0,fill:false,tension:0.35,yAxisID:'yTemp',order:1,spanGaps:false},
    {type:'line',label:'Google p90',data:gP90,borderWidth:0,pointRadius:0,pointHoverRadius:0,fill:'-1',backgroundColor:'rgba(13,148,136,0.13)',tension:0.35,yAxisID:'yTemp',order:1,spanGaps:false},
    {type:'line',label:'Google temp',data:gTemp,borderColor:'rgba(13,148,136,1)',borderWidth:2,pointRadius:0,pointHoverRadius:3,fill:false,tension:0.35,yAxisID:'yTemp',order:1,spanGaps:false},
    {type:'bar',label:'Google regn',data:gRain,backgroundColor:'rgba(13,148,136,0.7)',yAxisID:'yRain',order:2,barPercentage:0.9,categoryPercentage:0.8}
  ]:[];

  dayChart=new Chart(ctx,{
    plugins:[best6Plugin,symbolPlugin],
    data:{
      labels:labels,
      datasets:[
        {
          type:'bar',
          label:'Nedbør',
          data:rain,
          backgroundColor:'rgba(37,99,235,0.75)',
          yAxisID:'yRain',
          order:2,
          barPercentage:0.9,
          categoryPercentage:medGoogle?0.8:0.9
        },
        ...googleSett.filter(d=>d.type==='bar'),
        {
          type:'line',
          label:'Temperatur',
          data:temp,
          borderColor:'rgba(234,88,12,1)',
          backgroundColor:'rgba(234,88,12,0.08)',
          borderWidth:2,
          tension:0.35,
          fill:!medGoogle,
          pointRadius:0,
          pointHoverRadius:3,
          yAxisID:'yTemp',
          order:1
        },
        {
          type:'line',
          label:'Vind',
          data:wind,
          borderColor:'rgba(100,116,139,0.8)',
          borderDash:[3,3],
          borderWidth:1.5,
          tension:0.25,
          fill:false,
          pointRadius:0,
          pointHoverRadius:3,
          yAxisID:'yWind',
          order:0
        },
        ...googleSett.filter(d=>d.type==='line')
      ]
    },
    options:{
      responsive:true,
      maintainAspectRatio:false,
      interaction:{mode:'index',intersect:false},
      layout:{padding:{top:24}},
      plugins:{
        legend:{display:false},
        tooltip:{
          filter:(item)=>['Temperatur','Nedbør','Vind'].includes(item.dataset.label),
          callbacks:{
            title:(items)=>{
              const sm=samm[items[0].dataIndex];
              return `kl. ${items[0].label}:00`+(sm&&sm.uenig?'  ⚠ uenige':'');
            },
            label:(ctx)=>{
              const i=ctx.dataIndex, w=gw[i];
              if(ctx.dataset.label==='Temperatur'){
                const yr=temp[i]!=null?`${KILDE} ${temp[i].toFixed(1)}°`:`${KILDE} –`;
                const g=w?.temp?`, Google ${w.temp.mean.toFixed(1)}° (80 %: ${w.temp.p10.toFixed(1)} til ${w.temp.p90.toFixed(1)})`:'';
                return `Temp: ${yr}${g}`;
              }
              if(ctx.dataset.label==='Nedbør'){
                const g=w?.regn?`, Google ${w.regn.mean.toFixed(1)} mm (opptil ${(w.regn.p90??w.regn.mean).toFixed(1)})`:'';
                return `Regn: ${KILDE} ${(rain[i]??0).toFixed(1)} mm${g}`;
              }
              if(ctx.dataset.label==='Vind') return `Vind: ${ctx.parsed.y?.toFixed(1)} m/s`+(w?.vind?`, Google ${w.vind.mean.toFixed(1)}`:'');
              return '';
            }
          }
        }
      },
      scales:{
        x:{grid:{display:false},ticks:{maxRotation:0,autoSkip:true,maxTicksLimit:12,font:{size:10}}},
        yTemp:{position:'left',grid:{color:'rgba(0,0,0,0.05)'},ticks:{font:{size:10},callback:(v)=>v+'°'}},
        yRain:{position:'right',offset:true,grid:{display:false},min:0,suggestedMax:2,ticks:{font:{size:10}}},
        yWind:{position:'right',grid:{display:false},min:0,suggestedMax:12,ticks:{font:{size:10},callback:(v)=>v+' m/s'}}
      }
    }
  });
}

document.getElementById('dayDetailClose').addEventListener('click',()=>{
  document.getElementById('dayDetail').classList.remove('show');
  document.querySelectorAll('.daily-cell.active').forEach(el=>el.classList.remove('active'));
});

// ============================================================
// Google WeatherNext 3
// ============================================================
let lastHourly=null, lastTable=null, lastData=null;
let wn3=null, wn3ByHour=null, wn3Req=0, wn3Chart=null;

function wn3At(iso){
  if(!wn3ByHour || !iso) return null;
  return wn3ByHour.get(new Date(iso).getTime()) || null;
}
function wn3Show(){ return !!wn3ByHour; }

// ---------- Yr + Google til ett varsel ----------
// Yr (MET Nordic, 1 km) er best de første døgnene i norsk terreng, så Yr veier
// tyngst der. Lenger ut veier de likt. Vektene kan justeres når treffsikkerhets-
// loggen har nok data til å si hvem som faktisk treffer best per ledetid.
const GRENSE={temp:1.5, regn:1.0, vått:0.3, tørt:0.1};
function yrVekt(iso){
  const t=(new Date(iso).getTime()-Date.now())/3600000;
  return t<48 ? 0.65 : 0.5;
}
function sammenlign(h){
  if(!h || h.is_history || h.temp==null || h.kilde==='google') return null;
  // Timer som har vært, viser målt vær, ikke varsel.
  if(new Date(h.time).getTime() < Date.now()-3600000) return null;
  const w=wn3At(h.time);
  if(!w || !w.temp) return null;
  const yr={temp:h.temp, regn:h.rain??0};
  const g={temp:w.temp.mean, regn:w.regn?w.regn.mean:null};
  const a=yrVekt(h.time);
  const komb={
    temp:a*yr.temp+(1-a)*g.temp,
    regn:g.regn==null ? yr.regn : a*yr.regn+(1-a)*g.regn
  };
  const uenigTemp=Math.abs(yr.temp-g.temp)>GRENSE.temp;
  const uenigRegn=g.regn!=null && (
    Math.abs(yr.regn-g.regn)>GRENSE.regn ||
    (yr.regn>=GRENSE.vått && g.regn<GRENSE.tørt) ||
    (g.regn>=GRENSE.vått && yr.regn<GRENSE.tørt)
  );
  return {yr,g,komb,uenigTemp,uenigRegn,uenig:uenigTemp||uenigRegn};
}
const f1=v=>v.toFixed(1).replace('.',',');

function enighetCell(h){
  const s=sammenlign(h);
  const w=s?wn3At(h.time):null;
  if(!s||!w) return '<td class="muted">–</td>';
  const band=(w.temp.p10!=null&&w.temp.p90!=null)?` <span class="muted">(${Math.round(w.temp.p10)}–${Math.round(w.temp.p90)})</span>`:'';
  const regn=s.g.regn!=null?` · ${f1(s.g.regn)} mm`:'';
  const tekst=`${f1(s.g.temp)}°${band}${regn}`;
  if(!s.uenig) return `<td class="enig-cell">✔ ${tekst}</td>`;
  return `<td class="uenig-cell" title="${KILDE} og Google er uenige denne timen">⚠ ${tekst}</td>`;
}

function fyllEnighet(el, hours, periodeTekst, visOppsummering, fotnote){
  const timer=[];
  const sett=new Set();
  for(const h of hours){
    const t=new Date(h.time).getTime();
    if(sett.has(t)) continue;
    sett.add(t);
    const s=sammenlign(h);
    if(s) timer.push({t,h,s});
  }
  timer.sort((a,b)=>a.t-b.t);
  if(timer.length<4){ el.style.display='none'; return; }

  // Slå sammen påfølgende uenige timer til perioder.
  const perioder=[];
  let cur=null;
  for(const x of timer){
    if(x.s.uenig){
      if(cur && x.t-cur.slutt<=3600000){ cur.slutt=x.t; cur.timer.push(x); }
      else { cur={start:x.t,slutt:x.t,timer:[x]}; perioder.push(cur); }
    }else cur=null;
  }
  const kl=t=>new Date(t).toLocaleTimeString('no-NO',{hour:'2-digit',minute:'2-digit'});
  const dag=t=>new Date(t).toLocaleDateString('no-NO',{weekday:'long'});
  const iDag=new Date().toDateString();
  const flereDager=new Set(timer.map(x=>new Date(x.t).toDateString())).size>1;
  const når=p=>{
    const d=(flereDager && new Date(p.start).toDateString()!==iDag)?`${dag(p.start)} `:'';
    return `${d}kl. ${kl(p.start)}–${kl(p.slutt+3600000)}`;
  };
  const kombRegn=timer.reduce((s,x)=>s+x.s.komb.regn,0);
  const tmin=Math.min(...timer.map(x=>x.s.komb.temp)), tmax=Math.max(...timer.map(x=>x.s.komb.temp));
  const oppsummering=visOppsummering?` ${periodeTekst[0].toUpperCase()+periodeTekst.slice(1)}: ${f1(tmin)}° til ${f1(tmax)}°, ${kombRegn<0.2?'opphold':f1(kombRegn)+' mm nedbør'}.`:'';

  // Bare perioder som betyr noe for folk: minst 2 timer, eller uenighet om regn.
  const viktige=perioder
    .filter(p=>p.timer.length>=2 || p.timer.some(x=>x.s.uenigRegn))
    .map(p=>{
      const yrR=p.timer.reduce((s,x)=>s+x.s.yr.regn,0);
      const gR=p.timer.reduce((s,x)=>s+(x.s.g.regn??0),0);
      const dT=p.timer.reduce((s,x)=>s+(x.s.g.temp-x.s.yr.temp),0)/p.timer.length;
      const regnUenig=p.timer.some(x=>x.s.uenigRegn);
      let tekst;
      if(regnUenig){
        const hvem=yrR>gR ? `${KILDE} venter ${f1(yrR)} mm, Google bare ${f1(gR)} mm` : `Google venter ${f1(gR)} mm, ${KILDE} bare ${f1(yrR)} mm`;
        tekst=`${når(p)}: uenige om regn. ${hvem}.`;
      }else{
        tekst=`${når(p)}: Google er ${f1(Math.abs(dT))}° ${dT>0?'varmere':'kaldere'} enn ${KILDE}.`;
      }
      return {tekst,start:p.start,vekt:Math.abs(yrR-gR)+Math.abs(dT)};
    })
    .sort((a,b)=>b.vekt-a.vekt).slice(0,3)
    .sort((a,b)=>a.start-b.start);

  el.style.display='flex';
  if(!viktige.length){
    el.className='enighet enig';
    el.innerHTML=`<span class="ik">✔</span><div><strong>${KILDE} og Google er enige ${periodeTekst}.</strong>${oppsummering}
      <div class="kilde">${fotnote.enig}</div></div>`;
  }else{
    el.className='enighet uenig';
    el.innerHTML=`<span class="ik">⚠</span><div><strong>${KILDE} og Google er uenige ${periodeTekst}.</strong>${oppsummering}
      <ul>${viktige.map(v=>`<li>${v.tekst}</li>`).join('')}</ul>
      <div class="kilde">${fotnote.uenig}</div></div>`;
  }
}

function renderEnighet(){
  const el=document.getElementById('enighet');
  if(!wn3ByHour || !lastData){ el.style.display='none'; return; }
  const nå=Date.now(), slutt=nå+24*3600000;
  const hours=[];
  for(const d of (lastData.daily||[])) for(const h of (d.hours||[])){
    const t=new Date(h.time).getTime();
    if(t>=nå-3600000 && t<slutt) hours.push(h);
  }
  fyllEnighet(el, hours, 'det neste døgnet', true, {
    enig:'Tallene i grafen er et snitt av de to varslene.',
    uenig:'Grafen viser snittet. Der de er uenige, er området mellom dem gult.'});
}

let lastDay=null;
function renderDagDetaljEnighet(){
  const el=document.getElementById('dagEnighet');
  if(!wn3ByHour || !lastDay){ el.style.display='none'; return; }
  const iDag=new Date(lastDay.date+'T12:00:00').toDateString()===new Date().toDateString();
  fyllEnighet(el, lastDay.hours||[], iDag?'resten av dagen':'denne dagen', false, {
    enig:`Grafen og tabellen under viser ${KILDE} og Google time for time.`,
    uenig:`Grafen og tabellen under viser ${KILDE} og Google time for time. Uenige timer er merket gult.`});
}

// Dagene etter at Yr slutter: bare Google, tydelig merket som usikre.
let yrDagAntall=null;
function renderGoogleDager(){
  if(!wn3 || !lastData) return;
  const grid=document.getElementById('dailyGrid');
  grid.querySelectorAll('.google-dag').forEach(el=>el.remove());
  const daily=lastData.daily||[];
  if(yrDagAntall==null || daily.length<yrDagAntall) yrDagAntall=daily.filter(d=>!d.kunGoogle).length;
  daily.length=yrDagAntall;
  const sisteYr=daily.length?daily[daily.length-1].date:'';

  const dager=new Map();
  for(const h of wn3.timer){
    const key=new Date(h.t).toLocaleDateString('sv-SE',{timeZone:'Europe/Oslo'});
    if(key<=sisteYr) continue;
    if(!dager.has(key)) dager.set(key,[]);
    dager.get(key).push(h);
  }
  const osloTime=iso=>Number(new Date(iso).toLocaleString('en-GB',{timeZone:'Europe/Oslo',hour:'2-digit',hour12:false}));
  for(const [key,hrs] of dager){
    if(hrs.length<12) continue;  // siste, halve døgn tas ikke med
    const tm=hrs.map(h=>h.temp?.mean).filter(v=>v!=null);
    const p10=hrs.map(h=>h.temp?.p10).filter(v=>v!=null);
    const p90=hrs.map(h=>h.temp?.p90).filter(v=>v!=null);
    const regn=hrs.reduce((a,h)=>a+(h.regn?.mean??0),0);
    const dag=hrs.filter(h=>{const t=osloTime(h.t); return t>=8&&t<=20;});
    const sky=dag.map(h=>h.sky?.mean).filter(v=>v!=null);
    const skySnitt=sky.length?sky.reduce((a,b)=>a+b,0)/sky.length:70;
    const vind=hrs.map(h=>h.vind?.mean).filter(v=>v!=null);
    const timer=hrs.map(h=>({
      time:h.t, kilde:'google',
      temp:h.temp?Math.round(h.temp.mean*10)/10:null,
      rain:h.regn?Math.round(h.regn.mean*10)/10:0,
      wind:h.vind?Math.round(h.vind.mean*10)/10:null,
      gust:null,
      wind_deg:h.vindretning??null,
      wind_dir:h.vindretning!=null?['N','NØ','Ø','SØ','S','SV','V','NV'][Math.round(h.vindretning/45)%8]:'',
      cloud:h.sky?.mean??null,
      activity:'',
      symbol:(h.regn&&h.regn.mean>=0.3)?'rain':(h.sky&&h.sky.mean<40?'clearsky_day':(h.sky&&h.sky.mean<70?'partlycloudy_day':'cloudy'))
    }));
    daily.push({
      date:key, kunGoogle:true,
      temp_min:tm.length?Math.round(Math.min(...tm)*10)/10:null,
      temp_max:tm.length?Math.round(Math.max(...tm)*10)/10:null,
      rain_total:Math.round(regn*10)/10,
      wind_max:vind.length?Math.round(Math.max(...vind)*10)/10:null,
      gust_max:null, sun_hours:null, best_6h:null, hours:timer,
      _spenn:[p10.length?Math.min(...p10):null, p90.length?Math.max(...p90):null],
      _sky:skySnitt
    });
  }

  daily.forEach((x,idx)=>{
    if(!x.kunGoogle) return;
    const dato=new Date(x.date+'T12:00:00').toLocaleDateString('no-NO',{weekday:'short',day:'numeric',month:'short'});
    const icon=x.rain_total>=1.5?'🌧️':(x._sky<40?'☀️':(x._sky<70?'⛅':'☁️'));
    const [lo,hi]=x._spenn;
    const cell=document.createElement('div');
    cell.className='daily-cell google-dag';
    cell.dataset.dayIdx=idx;
    cell.title=`${KILDE} varsler ikke så langt frem. Tallene er fra Google WeatherNext, og usikkerheten er stor så langt ut.`;
    cell.innerHTML=`<span class="d-arrow">▼</span>
      <div class="d-day">${dato}</div>
      <div class="d-icon-temp"><span class="d-icon">${icon}</span><span class="d-temp">${Math.round(x.temp_max)}°</span></div>
      <div class="d-meta">${Math.round(x.temp_min)}° · ${f1(x.rain_total)} mm</div>
      ${lo!=null&&hi!=null?`<div class="d-meta">80 %: ${Math.round(lo)}–${Math.round(hi)}°</div>`:''}
      <div class="d-kilde">Bare Google · usikkert</div>`;
    cell.addEventListener('click',()=>{
      const wasActive=cell.classList.contains('active');
      document.querySelectorAll('.daily-cell.active').forEach(el=>el.classList.remove('active'));
      if(wasActive){ document.getElementById('dayDetail').classList.remove('show'); return; }
      cell.classList.add('active');
      showDayDetail(x);
      const dayLabel=new Date(x.date+'T12:00:00').toLocaleDateString('no-NO',{weekday:'long',day:'numeric',month:'short'});
      renderHourlyTable(x.hours, dayLabel+' (bare Google)');
    });
    grid.appendChild(cell);
  });
}

function renderDagEnighet(){
  if(!wn3ByHour || !lastData) return;
  const daily=lastData.daily||[];
  document.querySelectorAll('.daily-cell').forEach(cell=>{
    const d=daily[Number(cell.dataset.dayIdx)];
    cell.querySelector('.d-enig')?.remove();
    if(!d) return;
    const sm=(d.hours||[]).map(h=>({h,s:sammenlign(h)}));
    const med=sm.filter(x=>x.s);
    if(med.length<4){
      // Lenger frem enn Googles timesvarsel: vis Googles dagsvarsel hvis det finnes.
      const gd=(wn3?.dager||[]).find(g=>g.date===String(d.date).slice(0,10));
      if(!gd || gd.tmax==null) return;
      const mm=(gd.day_rain??0)+(gd.night_rain??0);
      const div=document.createElement('div');
      div.className='d-enig google';
      div.title=`Googles dagsvarsel: dag (07-19) ${f1(gd.day_rain??0)} mm, natt (19-07) ${f1(gd.night_rain??0)} mm${gd.day_text?'. '+gd.day_text:''}`;
      div.textContent=`Google: ${Math.round(gd.tmax)}°/${Math.round(gd.tmin)}° · ${f1(mm)} mm`;
      cell.appendChild(div);
      return;
    }
    // Kortet viser samme snitt som grafen: Google der den finnes, ellers Yr.
    const temps=sm.map(x=>x.s?x.s.komb.temp:x.h.temp).filter(v=>v!=null);
    const regn=sm.reduce((a,x)=>a+(x.s?x.s.komb.regn:(x.h.rain??0)),0);
    const tEl=cell.querySelector('.d-temp'), mEl=cell.querySelector('.d-meta');
    if(tEl && temps.length) tEl.textContent=`${Math.round(Math.max(...temps))}°`;
    if(mEl && temps.length) mEl.textContent=`${Math.round(Math.min(...temps))}° · ${f1(regn)} mm`;

    const yrR=med.reduce((a,x)=>a+x.s.yr.regn,0), gR=med.reduce((a,x)=>a+(x.s.g.regn??0),0);
    const yrT=Math.max(...med.map(x=>x.s.yr.temp)), gT=Math.max(...med.map(x=>x.s.g.temp));
    const regnUenig=Math.abs(yrR-gR)>2 && Math.max(yrR,gR)>=1;
    const tempUenig=Math.abs(yrT-gT)>2;
    const div=document.createElement('div');
    div.title=`${KILDE}: ${f1(yrR)} mm, maks ${f1(yrT)}°. Google: ${f1(gR)} mm, maks ${f1(gT)}°.`;
    if(regnUenig||tempUenig){
      div.className='d-enig uenig';
      const deler=[];
      if(regnUenig) deler.push(`${KILDE} ${f1(yrR)} / Google ${f1(gR)} mm`);
      if(tempUenig) deler.push(`${KILDE} ${Math.round(yrT)}° / Google ${Math.round(gT)}°`);
      div.innerHTML=`⚠ Uenige<br>${deler.join('<br>')}`;
    }else{
      div.className='d-enig';
      div.textContent=`✔ ${KILDE} og Google enige`;
    }
    cell.appendChild(div);
  });
}
function wn3Cell(iso){
  const w=wn3At(iso);
  if(!w || !w.temp) return '–';
  const regn=w.regn?`${w.regn.mean.toFixed(1)} mm`:'– mm';
  const vind=w.vind?`${w.vind.mean.toFixed(1)} m/s`:'';
  return `${w.temp.mean.toFixed(1)}° · ${regn}${vind?' · '+vind:''}`;
}

async function loadWN3(lat,lon){
  const req=++wn3Req;
  wn3=null; wn3ByHour=null;
  document.getElementById('wn3Card').style.display='none';
  document.getElementById('uenigLegend').style.display='none';
  document.getElementById('enighet').style.display='none';
  try{
    let r=await fetch(`/ver/api/weathernext?lat=${lat}&lon=${lon}`);
    // WeatherNext finnes bare for de faste stedene. Ellers: Googles vær-API for
    // akkurat dette stedet (48 timer, begrenset antall oppslag per døgn).
    if(!r.ok) r=await fetch(`/ver/api/google-punkt?lat=${lat}&lon=${lon}`);
    if(!r.ok) return;  // ikke tilgjengelig: siden viser bare Yr
    const d=await r.json();
    if(req!==wn3Req || !d.timer || !d.timer.length) return;
    wn3=d;
    wn3ByHour=new Map(d.timer.map(h=>[new Date(h.t).getTime(),h]));
  }catch(e){ return; }
  document.getElementById('uenigLegend').style.display='';
  if(lastHourly) drawMainChart(lastHourly);
  renderEnighet();
  renderDagEnighet();
  renderGoogleDager();
  if(lastDay && document.getElementById('dayDetail').classList.contains('show')) showDayDetail(lastDay);
  if(lastTable) renderHourlyTable(lastTable.hours,lastTable.titleLabel);
  renderWN3Card();
}

document.getElementById('wn3Details').addEventListener('toggle',(e)=>{
  if(e.target.open && wn3) drawWN3Chart(wn3.timer);
});

function wn3MainDatasets(hourly){
  if(!wn3Show()) return [];
  // Skravert område mellom Yr og Google der de er uenige om temperaturen.
  const lav=[], hoy=[];
  hourly.forEach((h,i)=>{
    const s=sammenlign(h);
    const nabo=[hourly[i-1],hourly[i+1]].map(sammenlign).some(x=>x&&x.uenigTemp);
    if(s && (s.uenigTemp || (nabo && s))){ lav.push(Math.min(s.yr.temp,s.g.temp)); hoy.push(Math.max(s.yr.temp,s.g.temp)); }
    else { lav.push(null); hoy.push(null); }
  });
  return [
    {type:'line',label:'Uenig lav',data:lav,borderWidth:0,pointRadius:0,pointHoverRadius:0,fill:false,tension:0.35,yAxisID:'yTemp',order:0,spanGaps:false},
    {type:'line',label:'Uenig høy',data:hoy,borderWidth:0,pointRadius:0,pointHoverRadius:0,fill:'-1',backgroundColor:'rgba(245,158,11,0.28)',tension:0.35,yAxisID:'yTemp',order:0,spanGaps:false}
  ];
}

function fmtInit(iso){
  if(!iso) return '–';
  return new Date(iso).toLocaleString('no-NO',{weekday:'short',day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit'});
}

function renderWN3Card(){
  if(!wn3) return;
  const card=document.getElementById('wn3Card');
  if(wn3.kilde==='google-api'){ card.style.display='none'; return; }  // WeatherNext-detaljer gjelder ikke
  card.style.display='block';
  const nå=Date.now();
  const timer=wn3.timer;
  const siste=timer[timer.length-1];
  const horisont=Math.round((new Date(siste.t).getTime()-nå)/86400000*10)/10;
  const modus={fast:'lagret varsel, oppdateres hver time',cache:'hentet nylig',live:'hentet nå'}[wn3.modus]||'';
  const alderT=wn3.init_lang?Math.round((nå-new Date(wn3.init_lang).getTime())/3600000):null;
  document.getElementById('wn3Meta').innerHTML=[
    `<span>Modellkjøring 15 døgn: <b>${fmtInit(wn3.init_lang)}</b>${alderT!=null?` (${alderT} t gammel)`:''}</span>`,
    wn3.init_kort?`<span>Nyeste timeskjøring: <b>${fmtInit(wn3.init_kort)}</b></span>`:'',
    `<span>Rutenett: <b>${wn3.celle.lat.toFixed(1)}° N, ${wn3.celle.lon.toFixed(1)}° Ø</b> (ca. 11 km)</span>`,
    `<span>Rekker til: <b>${horisont} døgn</b> frem</span>`,
    modus?`<span class="muted">${modus}</span>`:''
  ].join('');
  if(document.getElementById('wn3Details').open) drawWN3Chart(timer);
  renderWN3Days(timer);
  document.getElementById('wn3Foot').textContent=
    `Kilde: ${wn3.kilde}. ${wn3.attribusjon} Tallene er snittet av 64 ensemble-medlemmer. ` +
    `«Høyt anslag» er summen av timenes p90 og er et øvre anslag, ikke p90 for hele døgnet. ` +
    `Timesummer (nedbør, sol) gjelder timen som starter på klokkeslettet.`;
}

function renderWN3Days(timer){
  const dager=new Map();
  for(const h of timer){
    const d=new Date(h.t);
    const key=d.toLocaleDateString('sv-SE',{timeZone:'Europe/Oslo'});
    const hour=Number(d.toLocaleString('en-GB',{timeZone:'Europe/Oslo',hour:'2-digit',hour12:false}));
    if(!dager.has(key)) dager.set(key,[]);
    dager.get(key).push({...h,_hour:hour});
  }
  const rows=[];
  let maksRegn=0;
  for(const [key,hrs] of dager){
    const tm=hrs.map(h=>h.temp?.mean).filter(v=>v!=null);
    const regn=hrs.reduce((s,h)=>s+(h.regn?.mean??0),0);
    const regnHoy=hrs.reduce((s,h)=>s+(h.regn?.p90??h.regn?.mean??0),0);
    const vind=hrs.map(h=>h.vind?.mean).filter(v=>v!=null);
    const dag=hrs.filter(h=>h._hour>=8&&h._hour<=20);
    const sky=dag.map(h=>h.sky?.mean).filter(v=>v!=null);
    const sol=hrs.reduce((s,h)=>s+(h.sol?.mean??0),0)/1000;
    const trykk=hrs.map(h=>h.trykk?.mean).filter(v=>v!=null);
    maksRegn=Math.max(maksRegn,regn);
    rows.push({key,n:hrs.length,tmin:tm.length?Math.min(...tm):null,tmax:tm.length?Math.max(...tm):null,regn,regnHoy,
      vind:vind.length?Math.max(...vind):null,sky:sky.length?sky.reduce((a,b)=>a+b,0)/sky.length:null,sol,
      trykk:trykk.length?trykk.reduce((a,b)=>a+b,0)/trykk.length:null});
  }
  const f=(v,d=1)=>v==null?'–':v.toFixed(d);
  document.getElementById('wn3DaysBody').innerHTML=rows.map(r=>{
    const dato=new Date(r.key+'T12:00:00').toLocaleDateString('no-NO',{weekday:'short',day:'numeric',month:'short'});
    const delvis=r.n<20?` <span class="muted">(${r.n} t)</span>`:'';
    const bar=maksRegn>0?`<span class="wn3-bar" style="width:${Math.round(r.regn/maksRegn*40)}px"></span>`:'';
    return `<tr>
      <td>${dato}${delvis}</td>
      <td class="num">${f(r.tmin)}° – ${f(r.tmax)}°</td>
      <td class="num">${f(r.regn)} mm${bar}</td>
      <td class="num muted">${f(r.regnHoy)} mm</td>
      <td class="num">${f(r.vind)} m/s</td>
      <td class="num">${f(r.sky,0)} %</td>
      <td class="num">${f(r.sol,1)} kWh/m²</td>
      <td class="num">${f(r.trykk,0)} hPa</td>
    </tr>`;
  }).join('');
}

function drawWN3Chart(timer){
  const osloHour=(iso)=>Number(new Date(iso).toLocaleString('en-GB',{timeZone:'Europe/Oslo',hour:'2-digit',hour12:false}));
  const labels=timer.map(h=>h.t);
  const g=(f)=>timer.map(h=>{const v=f(h); return v==null?null:v;});
  const regnMean=g(h=>h.regn?.mean ?? 0);
  const regnTopp=timer.map(h=>Math.max(0,(h.regn?.p90??0)-(h.regn?.mean??0)));
  const nå=Date.now();
  let nowIdx=timer.findIndex(h=>new Date(h.t).getTime()>nå);
  const nightPlugin={
    id:'wn3Night',
    beforeDatasetsDraw(chart){
      const x=chart.scales.x, a=chart.chartArea, c=chart.ctx;
      const w=(x.getPixelForValue(1)-x.getPixelForValue(0));
      c.save(); c.fillStyle='rgba(100,116,139,0.06)';
      timer.forEach((h,i)=>{const hr=osloHour(h.t); if(hr<6||hr>=22){c.fillRect(x.getPixelForValue(i)-w/2,a.top,w,a.bottom-a.top);}});
      if(nowIdx>0){
        const px=x.getPixelForValue(nowIdx)-w/2;
        c.strokeStyle='rgba(220,38,38,0.65)'; c.lineWidth=1.5; c.setLineDash([4,3]);
        c.beginPath(); c.moveTo(px,a.top); c.lineTo(px,a.bottom); c.stroke();
        c.setLineDash([]); c.fillStyle='rgba(220,38,38,0.85)'; c.font='600 10px -apple-system, sans-serif'; c.textAlign='center';
        c.fillText('NÅ',px,a.top+10);
      }
      c.restore();
    }
  };
  const smal=window.innerWidth<600;
  const ctx=document.getElementById('wn3Chart').getContext('2d');
  if(wn3Chart) wn3Chart.destroy();
  wn3Chart=new Chart(ctx,{
    plugins:[nightPlugin],
    data:{labels,datasets:[
      {type:'line',label:'p10',data:g(h=>h.temp?.p10),borderWidth:0,pointRadius:0,fill:false,tension:0.3,yAxisID:'yTemp',order:1},
      {type:'line',label:'p90',data:g(h=>h.temp?.p90),borderWidth:0,pointRadius:0,fill:'-1',backgroundColor:'rgba(13,148,136,0.14)',tension:0.3,yAxisID:'yTemp',order:1},
      {type:'line',label:'p25',data:g(h=>h.temp?.p25),borderWidth:0,pointRadius:0,fill:false,tension:0.3,yAxisID:'yTemp',order:1},
      {type:'line',label:'p75',data:g(h=>h.temp?.p75),borderWidth:0,pointRadius:0,fill:'-1',backgroundColor:'rgba(13,148,136,0.30)',tension:0.3,yAxisID:'yTemp',order:1},
      {type:'line',label:'Temperatur',data:g(h=>h.temp?.mean),borderColor:'rgba(13,148,136,1)',borderWidth:2,pointRadius:0,pointHoverRadius:4,fill:false,tension:0.3,yAxisID:'yTemp',order:0},
      {type:'line',label:'Vind',data:g(h=>h.vind?.mean),borderColor:'rgba(100,116,139,0.8)',borderDash:[3,3],borderWidth:1.3,pointRadius:0,pointHoverRadius:3,fill:false,tension:0.3,yAxisID:'yWind',order:0},
      {type:'bar',label:'Nedbør',data:regnMean,backgroundColor:'rgba(37,99,235,0.85)',yAxisID:'yRain',stack:'r',order:2,barPercentage:1.0,categoryPercentage:1.0},
      {type:'bar',label:'Nedbør p90',data:regnTopp,backgroundColor:'rgba(147,197,253,0.6)',yAxisID:'yRain',stack:'r',order:3,barPercentage:1.0,categoryPercentage:1.0}
    ]},
    options:{
      responsive:true,maintainAspectRatio:false,animation:false,
      interaction:{mode:'index',intersect:false},
      plugins:{
        legend:{display:false},
        tooltip:{
          filter:(item)=>['Temperatur','Vind','Nedbør'].includes(item.dataset.label),
          callbacks:{
            title:(items)=>new Date(items[0].label).toLocaleString('no-NO',{weekday:'short',day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'}),
            label:(ctx)=>{
              const h=timer[ctx.dataIndex];
              if(ctx.dataset.label==='Temperatur'&&h.temp) return `Temp: ${h.temp.mean.toFixed(1)}° (80 %: ${h.temp.p10?.toFixed(1)} til ${h.temp.p90?.toFixed(1)})`;
              if(ctx.dataset.label==='Nedbør'&&h.regn) return `Nedbør: ${h.regn.mean.toFixed(1)} mm (p90 ${(h.regn.p90??0).toFixed(1)})`;
              if(ctx.dataset.label==='Vind'&&h.vind) return `Vind: ${h.vind.mean.toFixed(1)} m/s${h.vindretning!=null?' fra '+Math.round(h.vindretning)+'°':''}${h.vind100?` (100 m: ${h.vind100.mean.toFixed(1)})`:''}`;
              return null;
            },
            afterBody:(items)=>{
              const h=timer[items[0].dataIndex];
              const l=[];
              if(h.sky) l.push(`Skydekke: ${Math.round(h.sky.mean)} %`+(h.sky_lav?` (lav ${Math.round(h.sky_lav.mean)}, mid ${Math.round(h.sky_mid?.mean??0)}, høy ${Math.round(h.sky_hoy?.mean??0)})`:''));
              if(h.sol && h.sol.mean>1) l.push(`Sol: ${Math.round(h.sol.mean)} W/m²`);
              if(h.trykk) l.push(`Trykk: ${Math.round(h.trykk.mean)} hPa`);
              if(h.fukt!=null) l.push(`Fuktighet: ${h.fukt} %`);
              l.push(`Kjøring: ${fmtInit(h.init)}, ledetid ${h.ledetid} t`);
              return l;
            }
          }
        }
      },
      scales:{
        x:{grid:{display:false},ticks:{autoSkip:false,maxRotation:0,font:{size:10},
          callback:function(v,i){
            const iso=labels[i];
            if(osloHour(iso)!==12) return null;
            // Smal skjerm: bare hver tredje dag, ellers renner etikettene sammen.
            if(smal && Math.round((new Date(iso).getTime()-new Date(labels[0]).getTime())/86400000)%3!==0) return null;
            return new Date(iso).toLocaleDateString('no-NO',smal?{day:'numeric',month:'numeric'}:{weekday:'short',day:'numeric'});
          }}},
        yTemp:{position:'left',grid:{color:'rgba(0,0,0,0.06)'},ticks:{font:{size:11},callback:(v)=>v+'°'}},
        yRain:{position:'right',grid:{display:false},min:0,suggestedMax:2,ticks:{font:{size:11},callback:(v)=>v+' mm'}},
        yWind:{position:'right',offset:true,display:!smal,grid:{display:false},min:0,suggestedMax:12,ticks:{font:{size:11},callback:(v)=>v+' m/s'}}
      }
    }
  });
}

// ============================================================
// Hovedgraf (dagens døgn)
// ============================================================
function drawMainChart(hourly){
  const labels=hourly.map(h=>{
    const dt=new Date(h.time);
    return dt.getHours().toString().padStart(2,'0');
  });
  // Finn indeks for "nå" – siste historiske time + 0.5 (eller første prognose)
  let nowIdx=-1;
  for(let i=0;i<hourly.length;i++){
    if(!hourly[i].is_history){ nowIdx=i; break; }
  }
  if(nowIdx<0) nowIdx=hourly.length;

  // Data-arrays: splitt temp i historikk vs prognose (to datasets for visuelt skille)
  const tempHist=hourly.map((h,i)=>h.is_history ? h.temp : null);
  // Med Google tilgjengelig er prognosen et vektet snitt av Yr og Google.
  const samm=hourly.map(h=>sammenlign(h));
  const tempFcst=hourly.map((h,i)=>{
    if(h.is_history) return null;
    return samm[i] ? samm[i].komb.temp : h.temp;
  });
  // Knytt linjene sammen: duplisér overgangs-punktet
  if(nowIdx>0 && nowIdx<hourly.length){
    tempHist[nowIdx]=hourly[nowIdx-1].temp;
  }

  const rainExp=hourly.map((h,i)=>samm[i] ? samm[i].komb.regn : (h.rain ?? 0));
  // Hva varselet sa i går for de timene som allerede har vært – null ellers,
  // slik at linjen kun tegnes på den historiske delen av døgnet.
  const rainForecastPrev=hourly.map(h=>(h.is_history && h.rain_expected!=null) ? h.rain_expected : null);
  const hasForecastPrev=rainForecastPrev.some(v=>v!=null);
  const rainUnc=hourly.map((h,i)=>{
    const exp=rainExp[i];
    // Uenige om regn: den lyse delen går opp til det høyeste av de to varslene.
    if(samm[i] && samm[i].uenigRegn) return Math.max(0, Math.max(samm[i].yr.regn, samm[i].g.regn) - exp);
    const mx=h.rain_max ?? h.rain ?? 0;
    return Math.max(0, mx - exp);
  });
  // null (ikke 0) for ukjent vind – ellers tegner grafen en falsk 0 m/s
  const wind=hourly.map(h=>h.wind ?? null);

  // Custom plugin: tegn vertikal "nå"-linje
  const nowLinePlugin={
    id:'nowLine',
    afterDraw(chart){
      if(nowIdx<=0 || nowIdx>=hourly.length) return;
      const xScale=chart.scales.x;
      const yArea=chart.chartArea;
      // Plasser linjen mellom nowIdx-1 og nowIdx (dvs. ved grensen)
      const x=xScale.getPixelForValue(nowIdx)-((xScale.getPixelForValue(nowIdx)-xScale.getPixelForValue(nowIdx-1))/2);
      const ctx=chart.ctx;
      ctx.save();
      ctx.strokeStyle='rgba(220,38,38,0.65)';
      ctx.lineWidth=1.5;
      ctx.setLineDash([4,3]);
      ctx.beginPath();
      ctx.moveTo(x,yArea.top);
      ctx.lineTo(x,yArea.bottom);
      ctx.stroke();
      // "NÅ"-label
      ctx.setLineDash([]);
      ctx.fillStyle='rgba(220,38,38,0.85)';
      ctx.font='600 10px -apple-system, sans-serif';
      ctx.textAlign='center';
      ctx.fillText('NÅ', x, yArea.top+10);
      ctx.restore();
    }
  };

  const ctx=document.getElementById('mainChart').getContext('2d');
  if(mainChart) mainChart.destroy();

  mainChart=new Chart(ctx,{
    plugins:[nowLinePlugin],
    data:{
      labels:labels,
      datasets:[
        {
          type:'bar',
          label:'Usikkerhet (maks)',
          data:rainUnc,
          backgroundColor:(ctx)=>ctx.dataIndex<nowIdx?'rgba(147,197,253,0.3)':(samm[ctx.dataIndex]?.uenigRegn?'rgba(245,158,11,0.45)':'rgba(147,197,253,0.6)'),
          yAxisID:'yRain',
          stack:'precip',
          order:3,
          barPercentage:1.0,
          categoryPercentage:0.85
        },
        {
          type:'bar',
          label:'Nedbør',
          data:rainExp,
          backgroundColor:(ctx)=>ctx.dataIndex<nowIdx?'rgba(37,99,235,0.45)':'rgba(37,99,235,0.85)',
          yAxisID:'yRain',
          stack:'precip',
          order:2,
          barPercentage:1.0,
          categoryPercentage:0.85
        },
        {
          type:'line',
          label:'Varslet i går',
          data:rainForecastPrev,
          hidden:!hasForecastPrev,
          borderColor:'rgba(124,58,237,0.9)',
          borderWidth:1.8,
          borderDash:[5,3],
          stepped:'middle',
          pointRadius:2.5,
          pointHoverRadius:4,
          pointBackgroundColor:'rgba(124,58,237,0.9)',
          pointBorderWidth:0,
          fill:false,
          tension:0,
          yAxisID:'yRain',
          order:1,
          spanGaps:false
        },
        {
          type:'line',
          label:'Vind (m/s)',
          data:wind,
          borderColor:'rgba(100,116,139,0.8)',
          borderDash:[3,3],
          borderWidth:1.5,
          pointRadius:0,
          pointHoverRadius:3,
          tension:0.3,
          fill:false,
          yAxisID:'yWind',
          order:1,
          spanGaps:false
        },
        {
          type:'line',
          label:'Temperatur (historikk)',
          data:tempHist,
          borderColor:'rgba(234,88,12,0.45)',
          backgroundColor:'rgba(234,88,12,0.04)',
          borderWidth:2,
          borderDash:[2,3],
          tension:0.35,
          fill:true,
          pointRadius:0,
          pointHoverRadius:4,
          yAxisID:'yTemp',
          order:0,
          spanGaps:false
        },
        {
          type:'line',
          label:'Temperatur',
          data:tempFcst,
          borderColor:'rgba(234,88,12,1)',
          backgroundColor:'rgba(234,88,12,0.08)',
          borderWidth:2.5,
          tension:0.35,
          fill:true,
          pointRadius:0,
          pointHoverRadius:4,
          yAxisID:'yTemp',
          order:0,
          spanGaps:false
        },
        ...wn3MainDatasets(hourly)
      ]
    },
    options:{
      responsive:true,
      maintainAspectRatio:false,
      interaction:{mode:'index',intersect:false},
      plugins:{
        legend:{display:false},
        tooltip:{
          filter:(item)=>!(['Temperatur (historikk)','Varslet i går','Vind (m/s)'].includes(item.dataset.label) && item.raw==null) && !['Uenig lav','Uenig høy'].includes(item.dataset.label),
          callbacks:{
            title:(items)=>{
              const i=items[0].dataIndex;
              const prefix=i<nowIdx?'(tidligere) ':'';
              return `${prefix}kl. ${items[0].label}:00`;
            },
            label:(ctx)=>{
              if(ctx.dataset.label==='Temperatur'||ctx.dataset.label==='Temperatur (historikk)'){
                if(ctx.parsed.y==null) return null;
                const tExp=hourly[ctx.dataIndex]?.temp_expected;
                const varslet=(ctx.dataIndex<nowIdx && tExp!=null)?` (varslet i går: ${tExp.toFixed(1)}°)`:'';
                const sm=samm[ctx.dataIndex];
                const kilder=sm?` (${KILDE} ${sm.yr.temp.toFixed(1)}°, Google ${sm.g.temp.toFixed(1)}°${sm.uenigTemp?', uenige':''})`:'';
                return `Temp: ${ctx.parsed.y?.toFixed(1)}°${varslet}${kilder}`;
              }
              if(ctx.dataset.label==='Nedbør'){
                const h=hourly[ctx.dataIndex];
                if(ctx.dataIndex>=nowIdx){
                  const sm=samm[ctx.dataIndex];
                  const kilder=(sm&&sm.g.regn!=null)?` (${KILDE} ${sm.yr.regn.toFixed(1)}, Google ${sm.g.regn.toFixed(1)}${sm.uenigRegn?', uenige':''})`:'';
                  return `Varslet regn: ${ctx.parsed.y?.toFixed(1)} mm${kilder}`;
                }
                const merke=(h?.rain_source==='obs')?'Målt regn':'Beregnet regn';
                return `${merke}: ${ctx.parsed.y?.toFixed(1)} mm`;
              }
              if(ctx.dataset.label==='Varslet i går'){
                if(ctx.parsed.y==null) return null;
                const faktisk=hourly[ctx.dataIndex]?.rain;
                const diff=(faktisk!=null)?(faktisk-ctx.parsed.y):null;
                const merket=(hourly[ctx.dataIndex]?.rain_source==='obs')?'målt':'beregnet';
                const avvik=(diff==null)?'':` (${diff>=0?'+':''}${diff.toFixed(1)} mm mot ${merket})`;
                return `Varslet i går: ${ctx.parsed.y.toFixed(1)} mm${avvik}`;
              }
              if(ctx.dataset.label==='Usikkerhet (maks)'){
                if(!ctx.parsed.y) return null;
                const tot=ctx.parsed.y+(ctx.chart.data.datasets.find(ds=>ds.label==='Nedbør')?.data[ctx.dataIndex]||0);
                return samm[ctx.dataIndex]?.uenigRegn ? `Høyeste varsel: ${tot.toFixed(1)} mm` : `Maks regn: ${tot.toFixed(1)} mm`;
              }
              if(ctx.dataset.label==='Vind (m/s)'){
                if(ctx.parsed.y==null) return null;
                return `Vind: ${ctx.parsed.y.toFixed(1)} m/s`;
              }
              return null;
            }
          }
        }
      },
      scales:{
        x:{
          grid:{display:false},
          ticks:{maxRotation:0,autoSkip:true,maxTicksLimit:12,font:{size:11}}
        },
        yTemp:{
          position:'left',
          grid:{color:'rgba(0,0,0,0.06)'},
          ticks:{font:{size:11},callback:(v)=>v+'°'}
        },
        yRain:{
          position:'right',
          grid:{display:false},
          min:0,
          suggestedMax:2,
          ticks:{font:{size:11}}
        },
        yWind:{
          position:'right',
          offset:true,
          grid:{display:false},
          min:0,
          suggestedMax:12,
          ticks:{font:{size:11}}
        }
      }
    }
  });
}

// ============================================================
// Kollapsbar "Rask oversikt" – laster først når man åpner
// ============================================================
let overviewLoaded=false;
document.querySelector('.overview-card').addEventListener('toggle',(e)=>{
  if(e.target.open && !overviewLoaded){
    overviewLoaded=true;
    loadOverview();
  }
});

async function loadOverview(){
  overviewBody.innerHTML='<tr><td colspan="7" class="muted">Laster oversikt …</td></tr>';
  const rows=await Promise.all(overviewPlaces.map(async(p)=>{
    try{
      const r=await fetch(`/ver/api/aktivt-varsel?lat=${p.lat}&lon=${p.lon}&sted=${encodeURIComponent(p.name)}`);
      const d=await r.json();
      if(!r.ok) throw new Error(d.error||'Feil');
      return {ok:true,p,d};
    }catch(_){
      return {ok:false,p};
    }
  }));
  overviewBody.innerHTML=rows.map(x=>{
    if(!x.ok){
      return `<tr><td>${x.p.name}</td><td colspan="5" class="muted">Kunne ikke hente varsel</td><td><span class="risk mid">⚪ Ukjent</span></td></tr>`;
    }
    const d=x.d;
    const daily=d.daily||[];
    return `<tr>
      <td><strong>${d.sted}</strong></td>
      <td class="temp">${d.summary.temp_now}°C</td>
      <td class="day">${dayCell(daily[0])}</td>
      <td class="day">${dayCell(daily[1])}</td>
      <td class="day">${dayCell(daily[2])}</td>
      <td class="day">${dayCell(daily[3])}</td>
      <td>${riskTag(d)}</td>
    </tr>`;
  }).join('');
}

// ============================================================
// Søk + geolokasjon
// ============================================================
const PLACE_CACHE_KEY='aktivt_varsel_last_place_v1';
const BERGEN_DEFAULT={name:'Bergen, Norge',lat:60.39299,lon:5.32415};

let aiReq=0;
async function loadAI(lat,lon,name){
  const box=document.getElementById('aiBox'), req=++aiReq;
  box.hidden=true;
  const id=`p${Number(lat).toFixed(3)}_${Number(lon).toFixed(3)}`, q='?navn='+encodeURIComponent(name);
  document.getElementById('fullLink').href=`/ver/varsel/${id}${q}`;
  try{
    const r=await fetch(`/ver/api/ai-varsel/${id}${q}`);
    const d=await r.json();
    if(req!==aiReq || !d.available) return;
    document.getElementById('aiKort').textContent=d.kort||'';
    const f=document.getElementById('aiFrem');
    f.textContent='';
    if(d.overblikk){const b=document.createElement('b');b.textContent='Fremover: ';f.append(b,d.overblikk);f.hidden=false}else{f.hidden=true}
    const k=document.getElementById('aiKlaer');
    k.textContent='';
    [['Gåtur: ',d.gaa],['Løpetur: ',d.lop]].forEach(([l,v])=>{if(v){const b=document.createElement('b');b.textContent=l;k.append(b,v,document.createElement('br'))}});
    k.hidden=!d.gaa&&!d.lop;
    box.hidden=!d.kort && !d.overblikk;
  }catch(_){}
}

function cachePlace(lat,lon,name){
  try{
    localStorage.setItem(PLACE_CACHE_KEY,JSON.stringify({lat:Number(lat),lon:Number(lon),name:String(name||'Valgt sted')}));
  }catch(_){}
  // Samme sted havner også i "Mine steder" på forsiden.
  try{ window.MineSteder && MineSteder.add({name:name,lat:lat,lon:lon}); }catch(_){}
}

function loadCachedPlace(){
  try{
    const raw=localStorage.getItem(PLACE_CACHE_KEY);
    if(!raw) return null;
    const p=JSON.parse(raw);
    if(typeof p?.lat!=='number' || typeof p?.lon!=='number') return null;
    return {lat:p.lat,lon:p.lon,name:p.name||'Valgt sted'};
  }catch(_){
    return null;
  }
}

function loadPlaceFromUrl(){
  try{
    const u=new URL(window.location.href);
    const latRaw=u.searchParams.get('lat');
    const lonRaw=u.searchParams.get('lon');
    if(latRaw==null || lonRaw==null) return null;
    const lat=Number(latRaw);
    const lon=Number(lonRaw);
    if(!Number.isFinite(lat) || !Number.isFinite(lon)) return null;
    const name=(u.searchParams.get('sted')||u.searchParams.get('name')||'Valgt sted').trim() || 'Valgt sted';
    return {lat,lon,name};
  }catch(_){
    return null;
  }
}

async function searchPlace(){
  const q=placeInput.value.trim();
  if(q.length<2){setStatus('Skriv minst 2 tegn for stedsøk.');return;}
  setStatus('Søker sted …');
  try{
    const r=await fetch(`/ver/api/sted-sok?q=${encodeURIComponent(q)}`);
    const d=await r.json();
    if(!r.ok){throw new Error(d.error||'Stedsøk feilet');}
    const items=d.items||[];
    suggestionsEl.innerHTML=items.map(it=>`<button class="chip" data-lat="${it.lat}" data-lon="${it.lon}" data-name="${it.name.replace(/"/g,'&quot;')}">${it.name}</button>`).join('');
    if(!items.length){setStatus('Fant ingen treff.');}
    else{
      setStatus('');
      // Velg første treff automatisk når det kun er ett resultat.
      if(items.length===1){
        const it=items[0];
        suggestionsEl.innerHTML='';
        loadForecast(Number(it.lat),Number(it.lon),it.name);
      }
    }
  }catch(_){
    setStatus('Kunne ikke søke opp sted akkurat nå.');
  }
}

document.getElementById('searchBtn').addEventListener('click',searchPlace);
placeInput.addEventListener('keydown',(e)=>{if(e.key==='Enter') searchPlace();});
suggestionsEl.addEventListener('click',(e)=>{
  const b=e.target.closest('button[data-lat]'); if(!b) return;
  suggestionsEl.innerHTML='';
  loadForecast(Number(b.dataset.lat),Number(b.dataset.lon),b.dataset.name);
});
document.getElementById('geoBtn').addEventListener('click',()=>{
  if(!navigator.geolocation){setStatus('Nettleseren støtter ikke posisjon.'); return;}
  setStatus('Henter posisjon …');
  navigator.geolocation.getCurrentPosition(
    (pos)=>loadForecast(pos.coords.latitude,pos.coords.longitude,'Min posisjon'),
    ()=>setStatus('Kunne ikke hente posisjon.')
  );
});

// Auto-hent posisjon ved sidelast
window.addEventListener('load',()=>{
  const fromUrl=loadPlaceFromUrl();
  if(fromUrl){
    loadForecast(fromUrl.lat,fromUrl.lon,fromUrl.name);
    return;
  }
  const cached=loadCachedPlace();
  if(cached){
    loadForecast(cached.lat,cached.lon,cached.name);
    return;
  }
  loadForecast(BERGEN_DEFAULT.lat,BERGEN_DEFAULT.lon,BERGEN_DEFAULT.name);
});
</script>
</body>
</html>"""


# =========================
# FERIEPLANLEGGER (korttid)
# =========================
def _bool_arg(name: str, default: bool = False) -> bool:
    raw = (request.args.get(name) or "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on", "ja"}


def _float_arg(name: str, default: float) -> float:
    try:
        return float(request.args.get(name, default))
    except (TypeError, ValueError):
        return default


def _int_arg(name: str, default: int) -> int:
    try:
        return int(request.args.get(name, default))
    except (TypeError, ValueError):
        return default


@ver.route("/ferieplanlegger")
def ferieplanlegger_index():
    return render_template(
        "ver/ferieplanlegger.html",
        tags=alle_tags(),
        antall_destinasjoner=len(DESTINASJONER),
    )


@ver.route("/ferieplanlegger/korttid")
def ferieplanlegger_korttid():
    """JSON-endepunkt som rangerer destinasjoner ut fra prognosen neste 7 dager."""
    tags_param = (request.args.get("tags") or "").strip()
    tags = [t for t in (s.strip() for s in tags_param.split(",")) if t]

    kriterier = Kriterier(
        min_temp=_float_arg("min_temp", 20.0),
        maks_nedbor_mm=_float_arg("maks_nedbor", 3.0),
        maks_sky_pct=_float_arg("maks_sky", 60.0),
        min_treff_dager=max(1, min(7, _int_arg("min_dager", 3))),
        kun_norge=_bool_arg("kun_norge", False),
        tags=tags,
    )

    try:
        resultater = planlegg_korttid(kriterier)
        payload = {
            "ok": True,
            "antall": len(resultater),
            "kriterier": {
                "min_temp": kriterier.min_temp,
                "maks_nedbor_mm": kriterier.maks_nedbor_mm,
                "maks_sky_pct": kriterier.maks_sky_pct,
                "min_treff_dager": kriterier.min_treff_dager,
                "kun_norge": kriterier.kun_norge,
                "tags": kriterier.tags,
            },
            "treff": [resultat_til_dict(r) for r in resultater],
        }
        return jsonify(payload)
    except Exception as e:
        traceback.print_exc()
        return jsonify({"ok": False, "feil": str(e)}), 500


@ver.route("/ferieplanlegger/langtid")
def ferieplanlegger_langtid():
    """JSON-endepunkt som rangerer destinasjoner etter klimanormaler (1991-2020)."""
    tags_param = (request.args.get("tags") or "").strip()
    tags = [t for t in (s.strip() for s in tags_param.split(",")) if t]

    måned = max(1, min(12, _int_arg("maaned", _date.today().month)))

    kriterier = LangtidKriterier(
        måned=måned,
        min_temp_max=_float_arg("min_temp", 22.0),
        min_sol=_float_arg("min_sol", 3.0),
        maks_nedbor_mm=_float_arg("maks_nedbor", 80.0),
        kun_norge=_bool_arg("kun_norge", False),
        tags=tags,
    )

    try:
        treff = planlegg_langtid(kriterier)
        return jsonify({
            "ok": True,
            "antall": len(treff),
            "kriterier": {
                "maaned": kriterier.måned,
                "min_temp_max": kriterier.min_temp_max,
                "min_sol": kriterier.min_sol,
                "maks_nedbor_mm": kriterier.maks_nedbor_mm,
                "kun_norge": kriterier.kun_norge,
                "tags": kriterier.tags,
            },
            "treff": treff,
        })
    except FileNotFoundError as e:
        return jsonify({"ok": False, "feil": str(e)}), 503
    except Exception as e:
        traceback.print_exc()
        return jsonify({"ok": False, "feil": str(e)}), 500


# ─── BYVÆR ────────────────────────────────────────────────────────────────────

_BV_YR = "https://api.met.no/weatherapi/locationforecast/2.0/complete"
_BV_OM = "https://api.open-meteo.com/v1/forecast"
_BV_UA = "prisanalyse.no/1.0 (kontakt@prisanalyse.no)"

BYVAER_BYER: list[dict] = [
    # Europa
    {"id": "london",     "navn": "London",       "land": "GB", "flag": "🇬🇧", "lat": 51.5074, "lon":  -0.1278},
    {"id": "paris",      "navn": "Paris",         "land": "FR", "flag": "🇫🇷", "lat": 48.8566, "lon":   2.3522},
    {"id": "roma",       "navn": "Roma",           "land": "IT", "flag": "🇮🇹", "lat": 41.9028, "lon":  12.4964},
    {"id": "barcelona",  "navn": "Barcelona",     "land": "ES", "flag": "🇪🇸", "lat": 41.3851, "lon":   2.1734},
    {"id": "madrid",     "navn": "Madrid",        "land": "ES", "flag": "🇪🇸", "lat": 40.4168, "lon":  -3.7038},
    {"id": "amsterdam",  "navn": "Amsterdam",     "land": "NL", "flag": "🇳🇱", "lat": 52.3676, "lon":   4.9041},
    {"id": "berlin",     "navn": "Berlin",        "land": "DE", "flag": "🇩🇪", "lat": 52.5200, "lon":  13.4050},
    {"id": "wien",       "navn": "Wien",          "land": "AT", "flag": "🇦🇹", "lat": 48.2082, "lon":  16.3738},
    {"id": "praha",      "navn": "Praha",         "land": "CZ", "flag": "🇨🇿", "lat": 50.0755, "lon":  14.4378},
    {"id": "stockholm",  "navn": "Stockholm",     "land": "SE", "flag": "🇸🇪", "lat": 59.3293, "lon":  18.0686},
    {"id": "kobenhavn",  "navn": "København",     "land": "DK", "flag": "🇩🇰", "lat": 55.6761, "lon":  12.5683},
    {"id": "istanbul",   "navn": "Istanbul",      "land": "TR", "flag": "🇹🇷", "lat": 41.0082, "lon":  28.9784},
    {"id": "lisboa",     "navn": "Lisboa",        "land": "PT", "flag": "🇵🇹", "lat": 38.7223, "lon":  -9.1393},
    # Strand og sol
    {"id": "nice",        "navn": "Nice",         "land": "FR", "flag": "🇫🇷", "lat": 43.7102, "lon":   7.2620},
    {"id": "palma",       "navn": "Palma",        "land": "ES", "flag": "🇪🇸", "lat": 39.5696, "lon":   2.6502},
    {"id": "dubrovnik",   "navn": "Dubrovnik",    "land": "HR", "flag": "🇭🇷", "lat": 42.6507, "lon":  18.0944},
    {"id": "athen",       "navn": "Athen",        "land": "GR", "flag": "🇬🇷", "lat": 37.9838, "lon":  23.7275},
    {"id": "tenerife",    "navn": "Tenerife",     "land": "ES", "flag": "🇪🇸", "lat": 28.2916, "lon": -16.6291},
    {"id": "gran_canaria","navn": "Gran Canaria", "land": "ES", "flag": "🇪🇸", "lat": 28.1235, "lon": -15.4363},
    {"id": "antalya",     "navn": "Antalya",      "land": "TR", "flag": "🇹🇷", "lat": 36.8969, "lon":  30.7133},
    {"id": "hurghada",    "navn": "Hurghada",     "land": "EG", "flag": "🇪🇬", "lat": 27.2579, "lon":  33.8116},
    {"id": "dubai",       "navn": "Dubai",        "land": "AE", "flag": "🇦🇪", "lat": 25.2048, "lon":  55.2708},
]

_BV_YR_EMOJI_BASE: dict[str, str] = {
    "clearsky": "☀️", "fair": "🌤️", "partlycloudy": "⛅", "cloudy": "☁️", "fog": "🌫️",
    "lightrain": "🌦️", "rain": "🌧️", "heavyrain": "🌧️",
    "lightrainshowers": "🌦️", "rainshowers": "🌧️", "heavyrainshowers": "🌧️",
    "lightsnow": "🌨️", "snow": "❄️", "heavysnow": "❄️",
    "lightsleet": "🌨️", "sleet": "🌨️", "heavysleet": "🌧️",
    "lightrainandthunder": "⛈️", "thunder": "⛈️", "rainandthunder": "⛈️",
}

_BV_WMO_EMOJI: dict[int, str] = {
    0: "☀️", 1: "🌤️", 2: "⛅", 3: "☁️",
    45: "🌫️", 48: "🌫️",
    51: "🌦️", 53: "🌦️", 55: "🌧️",
    61: "🌦️", 63: "🌧️", 65: "🌧️",
    71: "🌨️", 73: "❄️", 75: "❄️", 77: "🌨️",
    80: "🌦️", 81: "🌧️", 82: "🌧️",
    85: "🌨️", 86: "❄️",
    95: "⛈️", 96: "⛈️", 99: "⛈️",
}


def _bv_yr_emoji(symbol: str) -> str:
    base = symbol.split("_")[0] if symbol else ""
    return _BV_YR_EMOJI_BASE.get(base, "🌤️")


def _bv_yr_fetch(lat: float, lon: float) -> Optional[list]:
    try:
        r = requests.get(
            _BV_YR,
            params={"lat": round(lat, 4), "lon": round(lon, 4)},
            headers={"User-Agent": _BV_UA},
            timeout=14,
        )
        if r.status_code == 200:
            return r.json().get("properties", {}).get("timeseries", []) or []
    except Exception:
        pass
    return None


def _bv_aggreger(ts: list) -> dict:
    from datetime import timedelta as _td
    today = datetime.now(timezone.utc).date()
    now_utc = datetime.now(timezone.utc)
    cutoff = now_utc + _td(hours=49)

    per_dag: dict = {}
    timer: list = []

    for item in ts:
        try:
            t = datetime.fromisoformat(item["time"].replace("Z", "+00:00"))
        except (ValueError, KeyError):
            continue
        d = t.date()
        if d < today:
            continue

        det = (item.get("data") or {}).get("instant", {}).get("details", {})
        temp = det.get("air_temperature")
        cloud = det.get("cloud_area_fraction")
        wind = det.get("wind_speed")
        wdir = det.get("wind_from_direction")

        bucket = per_dag.setdefault(d, {"t": [], "c": [], "sym": [], "prec": {}})
        if temp is not None:
            bucket["t"].append(float(temp))
        if cloud is not None:
            bucket["c"].append(float(cloud))

        sym, precip = "", 0.0
        for key, hrs in (("next_1_hours", 1), ("next_6_hours", 6)):
            blk = (item.get("data") or {}).get(key) or {}
            if not blk:
                continue
            sym = (blk.get("summary") or {}).get("symbol_code", "")
            p = (blk.get("details") or {}).get("precipitation_amount") or 0.0
            precip = float(p)
            if sym and 6 <= t.hour <= 21:
                bucket["sym"].append(sym)
            for k in range(hrs):
                slot = (t + _td(hours=k)).isoformat()
                if slot not in bucket["prec"]:
                    bucket["prec"][slot] = precip / hrs
            break

        if now_utc <= t <= cutoff:
            timer.append({
                "time": item["time"],
                "temp": round(float(temp), 1) if temp is not None else None,
                "cloud": round(float(cloud)) if cloud is not None else None,
                "wind": round(float(wind), 1) if wind is not None else None,
                "wdir": round(float(wdir)) if wdir is not None else None,
                "precip_1h": round(precip, 1),
                "symbol": sym,
                "emoji": _bv_yr_emoji(sym),
            })

    dager = []
    for i in range(10):
        d = today + _td(days=i)
        b = per_dag.get(d)
        if not b:
            continue
        temps, clouds, syms = b["t"], b["c"], b["sym"]
        p_tot = sum(b["prec"].values())
        dom_sym = max(set(syms), key=syms.count) if syms else ""
        dager.append({
            "dato": d.isoformat(),
            "temp_max": round(max(temps), 1) if temps else None,
            "temp_min": round(min(temps), 1) if temps else None,
            "sky_pct": round(sum(clouds) / len(clouds)) if clouds else None,
            "nedbor_mm": round(p_tot, 1),
            "symbol": dom_sym,
            "emoji": _bv_yr_emoji(dom_sym),
        })

    return {"dager": dager, "timer": timer}


def _bv_openmeteo_historikk(lat: float, lon: float) -> Optional[list]:
    try:
        r = requests.get(
            _BV_OM,
            params={
                "latitude": round(lat, 4),
                "longitude": round(lon, 4),
                "past_days": 7,
                "forecast_days": 1,
                "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,sunshine_duration,weathercode",
                "timezone": "auto",
            },
            headers={"User-Agent": _BV_UA},
            timeout=10,
        )
        if r.status_code != 200:
            return None
        daily = r.json().get("daily", {})
        dates = daily.get("time", [])
        if not dates:
            return None
        today_s = datetime.now(timezone.utc).date().isoformat()
        result = []
        n = len(dates)
        for i, d in enumerate(dates):
            if d >= today_s:
                continue
            code = (daily.get("weathercode") or [None] * n)[i]
            sun = (daily.get("sunshine_duration") or [None] * n)[i]
            result.append({
                "dato": d,
                "temp_max": (daily.get("temperature_2m_max") or [None] * n)[i],
                "temp_min": (daily.get("temperature_2m_min") or [None] * n)[i],
                "nedbor_mm": (daily.get("precipitation_sum") or [None] * n)[i],
                "sol_timer": round(sun / 3600, 1) if sun is not None else None,
                "emoji": _BV_WMO_EMOJI.get(code, "🌤️") if code is not None else "🌤️",
            })
        return result or None
    except Exception:
        return None


def _country_flag(code: str) -> str:
    """Konverterer to-bokstavs landkode til flagg-emoji."""
    try:
        return "".join(chr(0x1F1E6 + ord(c.upper()) - ord("A")) for c in code[:2])
    except Exception:
        return "🌍"


@ver.route("/byvarsel")
def byvarsel_search():
    q = (request.args.get("q") or "").strip()
    if not q:
        return redirect("/ver/")

    try:
        r = requests.get(
            "https://nominatim.openstreetmap.org/search",
            params={"q": q, "format": "jsonv2", "addressdetails": 1, "limit": 1},
            headers={"User-Agent": "prisanalyse.no/1.0 kontakt@prisanalyse.no"},
            timeout=8,
        )
        r.raise_for_status()
        items = r.json() or []
    except Exception:
        items = []

    if not items:
        feil_html = f"""<!DOCTYPE html><html lang="no"><head><meta charset="utf-8"/><title>Fant ikke stedet</title>
<style>*{{box-sizing:border-box;margin:0;padding:0;}}body{{background:#0a0f1e;color:#e2e8f0;font-family:system-ui,sans-serif;display:flex;align-items:center;justify-content:center;min-height:100vh;}}.boks{{text-align:center;padding:40px 24px;}}.boks h2{{font-size:22px;margin-bottom:10px;}}a{{color:#3b82f6;text-decoration:none;}}</style></head>
<body><div class="boks"><h2>Fant ikke «{q}»</h2><p style="color:#64748b;margin:12px 0 20px;">Prøv et annet stedsnavn eller sjekk stavingen.</p><a href="/ver/">&larr; Tilbake</a></div></body></html>"""
        return feil_html, 404

    item = items[0]
    addr = item.get("address") or {}
    by_ = {
        "id": "search",
        "navn": item["display_name"].split(",")[0].strip(),
        "lat": float(item["lat"]),
        "lon": float(item["lon"]),
        "land": addr.get("country", ""),
        "flag": _country_flag(addr.get("country_code", "")),
    }
    return render_template("ver/byvarsel.html", by=by_)


@ver.route("/byvarsel/<by_id>")
def byvarsel_by(by_id: str):
    by_ = next((b for b in BYVAER_BYER if b["id"] == by_id), None)
    if by_ is None:
        return redirect("/ver/")
    return render_template("ver/byvarsel.html", by=by_)


@ver.route("/api/byvarsel-data")
def byvarsel_data():
    try:
        lat = float(request.args["lat"])
        lon = float(request.args["lon"])
    except (KeyError, ValueError, TypeError):
        return jsonify({"ok": False, "feil": "Mangler eller ugyldig lat/lon"}), 400

    try:
        ts, kilde = _hent_prognose(lat, lon)
    except Exception:
        ts, kilde = _bv_yr_fetch(lat, lon), {"id": "yr", "navn": "Yr"}
    if not ts:
        return jsonify({"ok": False, "feil": "Kunne ikke hente prognose"}), 503

    prognose = _bv_aggreger(ts)
    historikk = _bv_openmeteo_historikk(lat, lon)

    return jsonify({"ok": True, "prognose": prognose, "historikk": historikk, "kilde": kilde})
