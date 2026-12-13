#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote_plus
from dataclasses import dataclass
from datetime import date as _date
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Optional, Literal

import pandas as pd
from ver_station_db import stations_in_county
from yr_forecast import FORECAST_MODES, TEMP_TITLES, fetch_temp_forecast
import requests
from dotenv import load_dotenv

try:
    from scripts.station_metrics_cache import load_metric as _load_station_metric
except ImportError:  # pragma: no cover - fallback when running as a script
    _load_station_metric = None  # type: ignore[assignment]

import folium
from folium.plugins import HeatMap, MarkerCluster


# --- .env loading -------------------------------------------------------
load_dotenv(dotenv_path=Path(__file__).with_name(".env"))
load_dotenv()

FROST_BASE = "https://frost.met.no"
DEFAULT_TIMEOUT = 20
UNIT_C = "°C"

TempType = Literal["min", "max", "mean"]
Period = Literal["last", "day", "month", "year", "next24h", "next48h", "next7d"]

# En pragmatisk fylkeliste (etter 2024-endringene).
NORWAY_COUNTIES: list[str] = [
    "Oslo",
    "Akershus",
    "Østfold",
    "Buskerud",
    "Innlandet",
    "Vestfold",
    "Telemark",
    "Agder",
    "Rogaland",
    "Vestland",
    "Møre og Romsdal",
    "Trøndelag",
    "Nordland",
    "Troms",
    "Finnmark",
]

# Temperaturtyper
TEMP_TYPES: dict[TempType, dict[str, str]] = {
    "min": {"label": "Minimumstemperatur", "fn": "min"},
    "max": {"label": "Maksimumstemperatur", "fn": "max"},
    "mean": {"label": "Middeltemperatur", "fn": "mean"},
}


# ======================================================================
# Auth / Frost helpers
# ======================================================================

@dataclass(frozen=True)
class FrostAuth:
    client_id: str
    client_secret: str = ""


def _env_auth() -> FrostAuth:
    cid = os.getenv("FROST_CLIENT_ID")
    if not cid:
        raise RuntimeError("Sett miljøvariabelen FROST_CLIENT_ID (evt. via .env).")
    return FrostAuth(client_id=cid, client_secret=os.getenv("FROST_CLIENT_SECRET", ""))


def frost_get_json(
    session: requests.Session,
    path: str,
    params: Optional[dict[str, str | int]] = None,
    *,
    auth: FrostAuth,
    retries: int = 6,
    timeout: int = DEFAULT_TIMEOUT,
) -> dict[str, Any]:
    """GET med retries (429/5xx). Returnerer JSON (inkl. ErrorResponse ved 404/412)."""
    url = f"{FROST_BASE}{path}"
    backoff = 1.0

    for _attempt in range(1, retries + 1):
        r = session.get(
            url,
            params=params or None,
            auth=(auth.client_id, auth.client_secret),
            headers={"Accept": "application/json"},
            timeout=timeout,
        )

        if r.status_code == 200:
            return r.json()

        # 404 og 412 returneres som ErrorResponse (ikke kast)
        if r.status_code in (404, 412):
            return r.json()

        if r.status_code == 429 or 500 <= r.status_code < 600:
            time.sleep(backoff)
            backoff *= 2
            continue

        try:
            detail = r.json()
        except Exception:
            detail = r.text[:500]
        raise RuntimeError(f"Frost-feil {r.status_code} for {url}: {detail}")

    raise RuntimeError(f"Frost: ga opp etter {retries} forsøk for {url}")


def iter_pages(
    session: requests.Session,
    path: str,
    params: dict[str, str | int],
    *,
    auth: FrostAuth,
    timeout: int,
) -> Iterator[dict[str, Any]]:
    """Paginering via offset/itemsPerPage/totalItemCount."""
    p = params.copy()
    first = frost_get_json(session, path, p, auth=auth, timeout=timeout)
    yield first

    if first.get("@type") == "ErrorResponse":
        return

    try:
        total = int(first.get("totalItemCount", 0))
        offset = int(first.get("offset", 0))
        per_page = int(first.get("itemsPerPage", 0))
    except Exception:
        return

    if total <= 0 or per_page <= 0:
        return

    next_offset = offset + per_page
    while next_offset < total:
        p2 = params.copy()
        p2["offset"] = next_offset
        page = frost_get_json(session, path, p2, auth=auth, timeout=timeout)
        yield page

        if page.get("@type") == "ErrorResponse":
            return

        try:
            offset = int(page.get("offset", next_offset))
            per_page = int(page.get("itemsPerPage", per_page))
            total = int(page.get("totalItemCount", total))
        except Exception:
            return

        next_offset = offset + per_page


def chunked(xs: list[str], n: int) -> Iterator[list[str]]:
    for i in range(0, len(xs), n):
        yield xs[i : i + n]


def base_source_id(source_id: str) -> str:
    return source_id.split(":")[0]


# ======================================================================
# Observasjoner
# ======================================================================

def fetch_observations_interval(
    session: requests.Session,
    *,
    auth: FrostAuth,
    sources: list[str],
    referencetime: str,
    elements: str,
    timeout: int,
    batch_size: int,
    limit: int = 1000,
    qualities: str = "0,1,2,3,4",
) -> pd.DataFrame:
    """Hent observasjoner i et intervall for mange stasjoner. Returnerer lang DF."""
    path = "/observations/v0.jsonld"
    rows: list[dict[str, Any]] = []

    for batch in chunked(sources, batch_size):
        params: dict[str, str | int] = {
            "sources": ",".join(batch),
            "referencetime": referencetime,
            "elements": elements,
            "timeoffsets": "default",
            "levels": "default",
            "limit": limit,
        }
        if qualities:
            params["qualities"] = qualities

        for page in iter_pages(session, path, params, auth=auth, timeout=timeout):
            if page.get("@type") == "ErrorResponse":
                continue

            for item in page.get("data", []):
                sid = item.get("sourceId")
                item_rt = item.get("referenceTime")
                for obs in item.get("observations", []):
                    rows.append(
                        {
                            "sourceId": sid,
                            "referenceTime": obs.get("referenceTime") or item_rt,
                            "elementId": obs.get("elementId"),
                            "value": obs.get("value"),
                            "unit": obs.get("unit"),
                            "qualityCode": obs.get("qualityCode"),
                        }
                    )

    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["referenceTime"] = pd.to_datetime(df["referenceTime"], errors="coerce", utc=True)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df["qualityCode"] = pd.to_numeric(df.get("qualityCode"), errors="coerce")
    return df.dropna(subset=["referenceTime", "value"])


def pick_latest_value_per_station(df: pd.DataFrame) -> pd.DataFrame:
    """Velg nyeste observasjon per stasjon."""
    if df.empty:
        return df
    return (
        df.sort_values(["sourceId", "referenceTime"], ascending=[True, False])
        .groupby("sourceId", as_index=False)
        .head(1)
        .reset_index(drop=True)
    )


def pick_value_in_day(df: pd.DataFrame, *, day: _date) -> pd.DataFrame:
    """Velg verdien som hører til valgt kalenderdøgn (UTC)."""
    if df.empty:
        return df
    start = pd.Timestamp(datetime(day.year, day.month, day.day, tzinfo=timezone.utc))
    end = start + pd.Timedelta(days=1)
    d = df[(df["referenceTime"] >= start) & (df["referenceTime"] < end)].copy()
    if d.empty:
        return d
    return pick_latest_value_per_station(d)


def aggregate_ytd_temp_per_station(df: pd.DataFrame, temp: TempType) -> pd.DataFrame:
    """
    Aggreger daglige (P1D) temperaturer i en periode til en verdi per stasjon.
    Brukes for period=year (hittil i år / hele året).
    """
    if df.empty:
        return df

    d = df.dropna(subset=["sourceId", "referenceTime", "value"]).copy()
    d["value"] = pd.to_numeric(d["value"], errors="coerce")
    d["qualityCode"] = pd.to_numeric(d.get("qualityCode"), errors="coerce")
    d = d.dropna(subset=["value"])
    d = d.sort_values(["sourceId", "referenceTime"])

    if temp == "min":
        out = d.groupby("sourceId", as_index=False).agg(
            referenceTime=("referenceTime", "max"),
            value=("value", "min"),
            qualityCode=("qualityCode", "min"),
        )
    elif temp == "max":
        out = d.groupby("sourceId", as_index=False).agg(
            referenceTime=("referenceTime", "max"),
            value=("value", "max"),
            qualityCode=("qualityCode", "min"),
        )
    else:  # mean
        out = d.groupby("sourceId", as_index=False).agg(
            referenceTime=("referenceTime", "max"),
            value=("value", "mean"),
            qualityCode=("qualityCode", "min"),
        )

    return out.reset_index(drop=True)


# ======================================================================
# Period helpers (UTC)
# ======================================================================

def _month_bounds_utc(ym: str) -> tuple[datetime, datetime]:
    y, m = map(int, ym.split("-"))
    start = datetime(y, m, 1, tzinfo=timezone.utc)
    if m == 12:
        end = datetime(y + 1, 1, 1, tzinfo=timezone.utc)
    else:
        end = datetime(y, m + 1, 1, tzinfo=timezone.utc)
    return start, end


def _elements_for(temp: TempType, period: Period) -> list[str]:
    """Returnerer element-kandidater (best_estimate først) for valgt temp og periode."""
    fn = TEMP_TYPES[temp]["fn"]
    suffix = {"last": "P1D", "day": "P1D", "month": "P1M", "year": "P1Y"}[period]
    return [
        f"best_estimate_{fn}(air_temperature {suffix})",
        f"{fn}(air_temperature {suffix})",
    ]


# ======================================================================
# UI helpers
# ======================================================================

# Pedagogisk fast skala: temperatur (°C) -> farge. Brukes for både markører
# og fargestolpe-legenden, slik at samme blåfarge alltid betyr samme grad.
_TEMP_COLOR_STOPS: list[tuple[float, tuple[int, int, int]]] = [
    (-30.0, (30, 58, 138)),    # mørk blå
    (-15.0, (37, 99, 235)),    # blå
    (-5.0,  (96, 165, 250)),   # lys blå
    (0.0,   (103, 232, 249)),  # cyan
    (8.0,   (74, 222, 128)),   # grønn
    (15.0,  (250, 204, 21)),   # gul
    (22.0,  (249, 115, 22)),   # oransje
    (30.0,  (185, 28, 28)),    # rød
    (38.0,  (127, 29, 29)),    # mørk rød
]


def _rgb_to_hex(rgb: tuple[int, int, int]) -> str:
    return "#{:02x}{:02x}{:02x}".format(*rgb)


def color_for_temp(tc: float) -> str:
    """Lineær interpolasjon i RGB mellom faste temperaturstopp."""
    if tc <= _TEMP_COLOR_STOPS[0][0]:
        return _rgb_to_hex(_TEMP_COLOR_STOPS[0][1])
    if tc >= _TEMP_COLOR_STOPS[-1][0]:
        return _rgb_to_hex(_TEMP_COLOR_STOPS[-1][1])
    for (t1, c1), (t2, c2) in zip(_TEMP_COLOR_STOPS, _TEMP_COLOR_STOPS[1:]):
        if t1 <= tc <= t2:
            f = 0.0 if t2 == t1 else (tc - t1) / (t2 - t1)
            r = int(round(c1[0] + (c2[0] - c1[0]) * f))
            g = int(round(c1[1] + (c2[1] - c1[1]) * f))
            b = int(round(c1[2] + (c2[2] - c1[2]) * f))
            return _rgb_to_hex((r, g, b))
    return _rgb_to_hex(_TEMP_COLOR_STOPS[-1][1])


def _temp_color_js() -> str:
    """Eksponer samme fargeskala (stops + interpolasjon) til JS slik at
    cluster-ikonene kan farges identisk med markørene."""
    stops_js = json.dumps(
        [{"t": t, "rgb": list(rgb)} for t, rgb in _TEMP_COLOR_STOPS]
    )
    return f"""
<script>
  window._tempColorStops = {stops_js};
  window._rgbToHex = function(rgb) {{
    return '#' + rgb.map(function(x) {{
      var v = Math.max(0, Math.min(255, Math.round(x)));
      var h = v.toString(16);
      return h.length === 1 ? '0' + h : h;
    }}).join('');
  }};
  window._colorForTemp = function(tc) {{
    var s = window._tempColorStops;
    if (tc <= s[0].t) return window._rgbToHex(s[0].rgb);
    if (tc >= s[s.length - 1].t) return window._rgbToHex(s[s.length - 1].rgb);
    for (var i = 0; i < s.length - 1; i++) {{
      var a = s[i], b = s[i + 1];
      if (a.t <= tc && tc <= b.t) {{
        var f = (b.t === a.t) ? 0 : (tc - a.t) / (b.t - a.t);
        return window._rgbToHex([
          a.rgb[0] + (b.rgb[0] - a.rgb[0]) * f,
          a.rgb[1] + (b.rgb[1] - a.rgb[1]) * f,
          a.rgb[2] + (b.rgb[2] - a.rgb[2]) * f
        ]);
      }}
    }}
    return window._rgbToHex(s[s.length - 1].rgb);
  }};
</script>
"""


def _temp_legend_html() -> str:
    """Horisontal fargestolpe-legende (CSS-gradient) plassert nede til høyre."""
    stops = ", ".join(
        f"{_rgb_to_hex(rgb)} {((t - _TEMP_COLOR_STOPS[0][0]) / (_TEMP_COLOR_STOPS[-1][0] - _TEMP_COLOR_STOPS[0][0])) * 100:.1f}%"
        for t, rgb in _TEMP_COLOR_STOPS
    )
    ticks = [-30, -20, -10, 0, 10, 20, 30]
    tick_html = "".join(
        f'<span style="position:absolute; left:{((t - _TEMP_COLOR_STOPS[0][0]) / (_TEMP_COLOR_STOPS[-1][0] - _TEMP_COLOR_STOPS[0][0])) * 100:.1f}%; transform:translateX(-50%); top:14px; font-size:11px; color:#334155;">{t:+d}°</span>'
        for t in ticks
    )
    return f"""
    <div style="
      position: fixed; bottom: 12px; right: 12px; z-index: 9998;
      background: rgba(255,255,255,.97); padding: 10px 14px 22px 14px;
      border-radius: 12px; box-shadow: 0 10px 30px rgba(15,23,42,.18);
      font-family: system-ui, -apple-system, 'Segoe UI', sans-serif;
      width: 280px;
    ">
      <div style="font-size:12px; font-weight:700; color:#0f172a; margin-bottom:6px;">
        Temperaturskala
      </div>
      <div style="position:relative; height:12px; border-radius:6px;
        background: linear-gradient(to right, {stops});
        box-shadow: inset 0 0 0 1px rgba(15,23,42,.1);">
        {tick_html}
      </div>
    </div>
    """


def _loading_overlay_js() -> str:
    return """
<div id="loadingOverlay" style="
  display:none;
  position: fixed; inset: 0; z-index: 10000;
  background: rgba(15, 23, 42, 0.55);
  backdrop-filter: blur(2px);
  font-family: system-ui, -apple-system, 'Segoe UI', sans-serif;
">
  <div style="
    position: absolute; top: 50%; left: 50%; transform: translate(-50%,-50%);
    background: rgba(255,255,255,0.97); border-radius: 16px;
    padding: 16px 18px; min-width: 280px;
    box-shadow: 0 18px 45px rgba(15,23,42,.25);
  ">
    <div style="font-weight:900; margin-bottom:6px;">Henter data…</div>
    <div style="color:#334155; font-size:13px;">
      Dette går fortere når du velger fylke først.
    </div>
    <div style="margin-top:10px; font-size:14px;">
      Tid: <b><span id="loadingSeconds">0</span>s</b>
    </div>
  </div>
</div>

<script>
  window._loadingTimer = null;
  window.showLoading = function() {
    const ov = document.getElementById('loadingOverlay');
    const s = document.getElementById('loadingSeconds');
    if (!ov || !s) return;
    ov.style.display = 'block';
    let t = 0;
    s.textContent = '0';
    if (window._loadingTimer) clearInterval(window._loadingTimer);
    window._loadingTimer = setInterval(function() {
      t += 1;
      s.textContent = String(t);
    }, 1000);
  }
</script>
"""


_COLLAPSIBLE_PANEL_BREAKPOINT_PX = 768


def _collapsible_panel_assets() -> str:
    """CSS + JS som gjør #ctrlPanel kollapsbart, og som starter kollapset på mobil."""
    return f"""
<style>
  #ctrlPanel .ctrl-panel-header {{
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 8px;
  }}
  #ctrlPanel .ctrl-panel-toggle {{
    flex: 0 0 auto;
    border: none;
    background: transparent;
    font-size: 18px;
    line-height: 1;
    cursor: pointer;
    color: #0f172a;
    padding: 2px 8px;
    border-radius: 8px;
  }}
  #ctrlPanel .ctrl-panel-toggle:hover {{ background: rgba(15,23,42,.08); }}
  #ctrlPanel.collapsed .ctrl-panel-body {{ display: none !important; }}
  @media (max-width: {_COLLAPSIBLE_PANEL_BREAKPOINT_PX}px) {{
    #ctrlPanel {{
      max-width: calc(100vw - 24px) !important;
      left: 12px;
    }}
  }}
</style>
<script>
  (function() {{
    function init() {{
      var p = document.getElementById('ctrlPanel');
      var btn = document.getElementById('ctrlPanelToggle');
      if (!p || !btn) return;
      if (window.innerWidth <= {_COLLAPSIBLE_PANEL_BREAKPOINT_PX}) {{
        p.classList.add('collapsed');
      }}
      function sync() {{
        var col = p.classList.contains('collapsed');
        btn.textContent = col ? '▾' : '▴';
        btn.setAttribute('aria-label', col ? 'Vis filtre' : 'Skjul filtre');
      }}
      sync();
      btn.addEventListener('click', function() {{
        p.classList.toggle('collapsed');
        sync();
      }});
    }}
    if (document.readyState === 'loading') {{
      document.addEventListener('DOMContentLoaded', init);
    }} else {{
      init();
    }}
  }})();
</script>
"""


def make_empty_map_with_dropdown(
    *,
    selected_county: str = "",
    selected_temp: TempType = "min",
    selected_period: Period = "last",
    selected_top_n: int = 100,
) -> str:
    """Tomt kart med fylke + temperaturtype + periode. Ingen API-kall før 'Hent'."""
    m = folium.Map(location=[64.5, 11.0], zoom_start=5, tiles="OpenStreetMap")

    county_opts = "\n".join(
        [
            f'<option value="ALL" {"selected" if selected_county == "ALL" else ""}>Hele landet</option>',
            *[
                f'<option value="{c}" {"selected" if c == selected_county else ""}>{c}</option>'
                for c in NORWAY_COUNTIES
            ],
        ]
    )

    temp_opts = "\n".join(
        f'<label style="display:flex;align-items:center;gap:3px;padding:8px 4px;cursor:pointer;background:#eef5fc;border-radius:8px;font-size:13px">'
        f'<input type="radio" name="tempSel" value="{k}" {"checked" if selected_temp == k else ""}>{label}</label>'
        for k, label in [("mean", "Gjennomsnitt"), ("min", "Min"), ("max", "Maks")]
    )

    period_opts: dict[Period, str] = {
        "last": "Siste døgn",
        "day": "Valgt døgn",
        "month": "Valgt måned",
        "year": "Valgt år (hittil nå hvis inneværende år)",
        "next24h": "Forventet neste 24 timer (Yr)",
        "next48h": "Forventet neste 48 timer (Yr)",
        "next7d": "Forventet neste 7 dager (Yr)",
    }
    period_html = "\n".join(
        f'<option value="{k}" {"selected" if k == selected_period else ""}>{v}</option>'
        for k, v in period_opts.items()
    )

    ui = f"""
    {_loading_overlay_js()}
    {_collapsible_panel_assets()}

    <div id="ctrlPanel" style="
      position: fixed; top: 12px; right: 12px; z-index: 9999;
      background: rgba(255,255,255,.95); padding: 12px 12px;
      border-radius: 12px; box-shadow: 0 10px 30px rgba(15,23,42,.18);
      font-family: system-ui, -apple-system, 'Segoe UI', sans-serif;
      max-width: 380px;
    ">
      <div class="ctrl-panel-header">
        <div style="font-weight:900;">Temperatur</div>
        <button id="ctrlPanelToggle" type="button" class="ctrl-panel-toggle" aria-label="Skjul filtre">▴</button>
      </div>
      <div class="ctrl-panel-body">
      <div style="font-size:13px; color:#334155; margin: 8px 0 10px;">
        Velg fylke, temperaturtype og periode.
      </div>

      <label style="font-size:12px; color:#64748b;">Fylke</label>
      <select id="countySel" style="
        width:100%; margin-top:4px; margin-bottom:10px;
        padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        background:white;
      ">
        <option value="">– Velg –</option>
        {county_opts}
      </select>

      <label style="font-size:12px; color:#64748b;">Temperatur</label>
      <div role="group" aria-label="Temperaturmål" style="display:flex;gap:4px;margin:5px 0 12px">
        {temp_opts}
      </div>

      <label style="font-size:12px; color:#64748b;">Periode</label>
      <select id="periodSel" style="
        width:100%; margin-top:4px;
        padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        background:white;
      ">
        {period_html}
      </select>

      <label style="font-size:12px; color:#64748b; margin-top:10px;">Vis topp</label>
      <select id="topSel" style="
        width:100%; margin-top:4px;
        padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        background:white;
      ">
        <option value="20" {"selected" if selected_top_n == 20 else ""}>20</option>
        <option value="50" {"selected" if selected_top_n == 50 else ""}>50</option>
        <option value="100" {"selected" if selected_top_n == 100 else ""}>100</option>
        <option value="200" {"selected" if selected_top_n == 200 else ""}>200</option>
        <option value="500" {"selected" if selected_top_n == 500 else ""}>500</option>
        <option value="0" {"selected" if selected_top_n == 0 else ""}>Alle (kun «Hele landet»)</option>
      </select>

      <div id="dayBox" style="margin-top:8px; display:none;">
        <label style="font-size:12px; color:#64748b;">Dato</label>
        <input id="dayInput" type="date" value="{_date.today().isoformat()}" style="
          width:100%; margin-top:4px;
          padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        ">
      </div>

      <div id="monthBox" style="margin-top:8px; display:none;">
        <label style="font-size:12px; color:#64748b;">Måned</label>
        <input id="monthInput" type="month" value="{datetime.now(timezone.utc).strftime("%Y-%m")}" style="
          width:100%; margin-top:4px;
          padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        ">
      </div>

      <div id="yearBox" style="margin-top:8px; display:none;">
        <label style="font-size:12px; color:#64748b;">År</label>
        <input id="yearInput" type="number" min="1900" max="2100" value="{datetime.now(timezone.utc).strftime("%Y")}" style="
          width:100%; margin-top:4px;
          padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        ">
      </div>

      <button id="fetchBtn" style="
        margin-top:10px; width:100%;
        padding:9px 12px; border:none; border-radius:999px;
        background:#0f172a; color:white; cursor:pointer; font-weight:800;
      ">Hent</button>
      </div>
    </div>

    <script>
      const periodSel = document.getElementById("periodSel");
      const dayBox = document.getElementById("dayBox");
      const monthBox = document.getElementById("monthBox");
      const yearBox = document.getElementById("yearBox");

      function syncPeriodUI() {{
        const p = periodSel.value || "last";
        const isForecast = ["next24h", "next48h", "next7d"].includes(p);
        dayBox.style.display = (!isForecast && p === "day") ? "block" : "none";
        monthBox.style.display = (!isForecast && p === "month") ? "block" : "none";
        yearBox.style.display = (!isForecast && p === "year") ? "block" : "none";
      }}
      periodSel.addEventListener("change", syncPeriodUI);
      syncPeriodUI();

      function go() {{
        const c = document.getElementById('countySel').value;
        if (!c) {{
          alert('Velg fylke først.');
          return;
        }}
        const t = document.querySelector('input[name=tempSel]:checked')?.value || 'mean';
        const p = document.getElementById('periodSel').value || 'last';

        const qs = new URLSearchParams();
        qs.set('county', c);
        qs.set('temp', t);
        qs.set('period', p);
        const topN = parseInt(document.getElementById('topSel').value || '100', 10);
        qs.set('top', String(topN));

        if (p === "day") {{
          const d = document.getElementById("dayInput").value;
          if (!d) {{ alert("Velg dato"); return; }}
          qs.set("date", d);
        }} else if (p === "month") {{
          const m = document.getElementById("monthInput").value;
          if (!m) {{ alert("Velg måned"); return; }}
          qs.set("month", m);
        }} else if (p === "year") {{
          const y = document.getElementById("yearInput").value;
          if (!y) {{ alert("Velg år"); return; }}
          qs.set("year", y);
        }}

        if (window.showLoading) window.showLoading();
        window.location.href = '/ver/min-temp-kart?' + qs.toString();
      }}
      document.getElementById('fetchBtn').addEventListener('click', go);
    </script>
    """
    folium.Element(ui).add_to(m.get_root().html)
    return m.get_root().render()


# ======================================================================
# Kart med data
# ======================================================================

def make_temp_map(
    df: pd.DataFrame,
    *,
    title: str,
    selected_county: str,
    selected_temp: TempType,
    selected_period: Period,
    selected_date: str,
    selected_month: str,
    selected_year: str,
    selected_top_n: int = 100,
    element_used: str,
    cluster: bool = True,
    heatmap_show: bool = True,
    heat_radius: int = 25,
    heat_blur: int = 18,
    heat_clip_cold: float = -25.0,
    top_n: int = 10,
) -> str:
    if df.empty:
        raise RuntimeError("Ingen data å plotte (df er tom).")

    d = df.dropna(subset=["lat", "lon", "value"]).copy()
    d["lat"] = pd.to_numeric(d["lat"], errors="coerce")
    d["lon"] = pd.to_numeric(d["lon"], errors="coerce")
    d["value"] = pd.to_numeric(d["value"], errors="coerce")
    d["qualityCode"] = pd.to_numeric(d.get("qualityCode"), errors="coerce")
    d = d.dropna(subset=["lat", "lon", "value"])
    if d.empty:
        raise RuntimeError("Har data, men ingen rader med både koordinater og verdi.")

    vals = d["value"].astype(float)

    def color_for(tc: float) -> str:
        return color_for_temp(tc)

    def radius_for(tc: float) -> float:
        # Med fast fargeskala bærer fargen all info — hold radius lik for
        # ryddig kart, men la outliere være litt større.
        med = float(vals.median())
        strength = abs(tc - med)
        return float(max(7.0, min(7.0 + 0.5 * math.sqrt(max(strength, 0.0)), 11.0)))

    center_lat = float(d["lat"].mean())
    center_lon = float(d["lon"].mean())
    m = folium.Map(location=[center_lat, center_lon], zoom_start=6, tiles="OpenStreetMap")
    folium.Element(_loading_overlay_js()).add_to(m.get_root().html)
    folium.Element(_temp_color_js()).add_to(m.get_root().html)
    folium.Element(_temp_legend_html()).add_to(m.get_root().html)
    map_var = m.get_name()

    # Header: fylke + temp + periode + inputs
    county_opts = "\n".join(
        [
            f'<option value="ALL" {"selected" if selected_county == "ALL" else ""}>Hele landet</option>',
            *[
                f'<option value="{c}" {"selected" if c == selected_county else ""}>{c}</option>'
                for c in NORWAY_COUNTIES
            ],
        ]
    )
    temp_opts = "\n".join(
        f'<label style="display:flex;align-items:center;gap:3px;padding:8px 4px;cursor:pointer;background:#eef5fc;border-radius:8px;font-size:13px">'
        f'<input type="radio" name="tempSel" value="{k}" {"checked" if selected_temp == k else ""}>{label}</label>'
        for k, label in [("mean", "Gjennomsnitt"), ("min", "Min"), ("max", "Maks")]
    )
    period_opts: dict[Period, str] = {
        "last": "Siste døgn",
        "day": "Valgt døgn",
        "month": "Valgt måned",
        "year": "Valgt år (hittil nå hvis inneværende år)",
        "next24h": "Forventet neste 24 timer (Yr)",
        "next48h": "Forventet neste 48 timer (Yr)",
        "next7d": "Forventet neste 7 dager (Yr)",
    }
    period_html = "\n".join(
        f'<option value="{k}" {"selected" if k == selected_period else ""}>{v}</option>'
        for k, v in period_opts.items()
    )

    header = f"""
    {_collapsible_panel_assets()}
    <div id="ctrlPanel" style="
      position: fixed; top: 12px; right: 12px; z-index: 9999;
      background: rgba(255,255,255,.95); padding: 12px 12px;
      border-radius: 12px; box-shadow: 0 10px 30px rgba(15,23,42,.18);
      font-family: system-ui, -apple-system, 'Segoe UI', sans-serif;
      max-width: 430px;
    ">
      <div class="ctrl-panel-header">
        <div style="font-weight:900;">{title}</div>
        <button id="ctrlPanelToggle" type="button" class="ctrl-panel-toggle" aria-label="Skjul filtre">▴</button>
      </div>
      <div class="ctrl-panel-body">
      <div style="font-size:12px; color:#64748b; margin: 8px 0 10px;">
        Element: <code style="font-size:11px;">{element_used}</code>
      </div>

      <label style="font-size:12px; color:#64748b;">Fylke</label>
      <select id="countySel" style="
        width:100%; margin-top:4px; margin-bottom:10px;
        padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        background:white;
      ">
        <option value="">– Velg –</option>
        {county_opts}
      </select>

      <label style="font-size:12px; color:#64748b;">Temperatur</label>
      <div role="group" aria-label="Temperaturmål" style="display:flex;gap:4px;margin:5px 0 12px">
        {temp_opts}
      </div>

      <label style="font-size:12px; color:#64748b;">Periode</label>
      <select id="periodSel" style="
        width:100%; margin-top:4px;
        padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        background:white;
      ">
        {period_html}
      </select>

      <label style="font-size:12px; color:#64748b; margin-top:10px;">Vis topp</label>
      <select id="topSel" style="
        width:100%; margin-top:4px;
        padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        background:white;
      ">
        <option value="20" {"selected" if selected_top_n == 20 else ""}>20</option>
        <option value="50" {"selected" if selected_top_n == 50 else ""}>50</option>
        <option value="100" {"selected" if selected_top_n == 100 else ""}>100</option>
        <option value="200" {"selected" if selected_top_n == 200 else ""}>200</option>
        <option value="500" {"selected" if selected_top_n == 500 else ""}>500</option>
        <option value="0" {"selected" if selected_top_n == 0 else ""}>Alle (kun «Hele landet»)</option>
      </select>

      <div id="dayBox" style="margin-top:8px; display:none;">
        <label style="font-size:12px; color:#64748b;">Dato</label>
        <input id="dayInput" type="date" value="{selected_date}" style="
          width:100%; margin-top:4px;
          padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        ">
      </div>

      <div id="monthBox" style="margin-top:8px; display:none;">
        <label style="font-size:12px; color:#64748b;">Måned</label>
        <input id="monthInput" type="month" value="{selected_month}" style="
          width:100%; margin-top:4px;
          padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        ">
      </div>

      <div id="yearBox" style="margin-top:8px; display:none;">
        <label style="font-size:12px; color:#64748b;">År</label>
        <input id="yearInput" type="number" min="1900" max="2100" value="{selected_year}" style="
          width:100%; margin-top:4px;
          padding:8px 10px; border:1px solid #e2e8f0; border-radius:10px;
        ">
      </div>

      <button id="refreshBtn" style="
        margin-top:10px; width:100%;
        padding:9px 12px; border:none; border-radius:999px;
        background:#0f172a; color:white; cursor:pointer; font-weight:800;
      ">Oppdater</button>
      </div>
    </div>

    <script>
      const periodSel = document.getElementById("periodSel");
      const dayBox = document.getElementById("dayBox");
      const monthBox = document.getElementById("monthBox");
      const yearBox = document.getElementById("yearBox");

      function syncPeriodUI() {{
        const p = periodSel.value || "last";
        const isForecast = ["next24h", "next48h", "next7d"].includes(p);
        dayBox.style.display = (!isForecast && p === "day") ? "block" : "none";
        monthBox.style.display = (!isForecast && p === "month") ? "block" : "none";
        yearBox.style.display = (!isForecast && p === "year") ? "block" : "none";
      }}
      periodSel.addEventListener("change", syncPeriodUI);
      syncPeriodUI();

      function go() {{
        const c = document.getElementById('countySel').value;
        if (!c) {{
          alert('Velg fylke først.');
          return;
        }}
        const t = document.querySelector('input[name=tempSel]:checked')?.value || 'mean';
        const p = document.getElementById('periodSel').value || 'last';

        const qs = new URLSearchParams();
        qs.set('county', c);
        qs.set('temp', t);
        qs.set('period', p);
        const topN = parseInt(document.getElementById('topSel').value || '100', 10);
        qs.set('top', String(topN));

        if (p === "day") {{
          const d = document.getElementById("dayInput").value;
          if (!d) {{ alert("Velg dato"); return; }}
          qs.set("date", d);
        }} else if (p === "month") {{
          const m = document.getElementById("monthInput").value;
          if (!m) {{ alert("Velg måned"); return; }}
          qs.set("month", m);
        }} else if (p === "year") {{
          const y = document.getElementById("yearInput").value;
          if (!y) {{ alert("Velg år"); return; }}
          qs.set("year", y);
        }}

        if (window.showLoading) window.showLoading();
        window.location.href = '/ver/min-temp-kart?' + qs.toString();
      }}

      document.getElementById('refreshBtn').addEventListener('click', go);
    </script>
    """
    folium.Element(header).add_to(m.get_root().html)

    # Heatmap-vekting: "ekstremt" i valgt retning
    v = d["value"].astype(float)
    if selected_temp == "min":
        clipped = v.clip(lower=heat_clip_cold, upper=10.0)
        weights = (10.0 - clipped) / (10.0 - heat_clip_cold)
    elif selected_temp == "max":
        clipped = v.clip(lower=-10.0, upper=30.0)
        weights = (clipped - (-10.0)) / (30.0 - (-10.0))
    else:
        med = float(v.median())
        dev = (v - med).abs()
        maxd = float(dev.max()) if float(dev.max()) > 0 else 1.0
        weights = (dev / maxd).clip(lower=0.0, upper=1.0)

    heat_data = [[float(lat), float(lon), float(wt)] for lat, lon, wt in zip(d["lat"], d["lon"], weights)]
    heat_layer = folium.FeatureGroup(name="Heatmap", show=heatmap_show)
    HeatMap(heat_data, radius=heat_radius, blur=heat_blur, min_opacity=0.25, max_zoom=10).add_to(heat_layer)
    heat_layer.add_to(m)

    points_layer = folium.FeatureGroup(name="Stasjoner", show=True)
    points_layer.add_to(m)

    # Cluster-bobler viser temperatur (min/max/snitt – avhenger av valgt
    # temperaturtype) og fargelegges med samme skala som markørene.
    # Antall stasjoner vises som "n=<N>" under temperaturen.
    cluster_icon_fn = """
function(cluster) {
  var children = cluster.getAllChildMarkers();
  var lookup = window._tempLookup || {};
  var temps = [];
  for (var i = 0; i < children.length; i++) {
    var ll = children[i].getLatLng();
    var k = ll.lat.toFixed(6) + ',' + ll.lng.toFixed(6);
    var v = lookup[k];
    if (typeof v === 'number' && !isNaN(v)) temps.push(v);
  }
  var n = cluster.getChildCount();
  var label, color;
  if (temps.length === 0) {
    label = String(n);
    color = '#94a3b8';
  } else {
    var mode = window._tempMode || 'max';
    var v;
    if (mode === 'min') {
      v = Math.min.apply(null, temps);
    } else if (mode === 'mean') {
      v = temps.reduce(function(a, b) { return a + b; }, 0) / temps.length;
    } else {
      v = Math.max.apply(null, temps);
    }
    label = (v >= 0 ? '+' : '') + v.toFixed(1) + '°';
    color = window._colorForTemp ? window._colorForTemp(v) : '#94a3b8';
  }
  var size = Math.min(58, Math.max(38, 34 + Math.log2(n + 1) * 3));
  var html =
    '<div style="' +
      'background:' + color + ';' +
      'border:2px solid rgba(15,23,42,.85);' +
      'border-radius:50%;' +
      'width:' + size + 'px;height:' + size + 'px;' +
      'display:flex;flex-direction:column;align-items:center;justify-content:center;' +
      'box-shadow:0 4px 12px rgba(0,0,0,.25);' +
    '">' +
      '<span style="font-size:13px;font-weight:800;line-height:1;color:#0f172a;' +
        'text-shadow:0 0 4px rgba(255,255,255,.85);">' + label + '</span>' +
      '<span style="font-size:9px;line-height:1;margin-top:2px;color:#0f172a;opacity:.7;">' +
        'n=' + n + '</span>' +
    '</div>';
  return L.divIcon({
    html: html,
    className: 'temp-cluster-icon',
    iconSize: L.point(size, size)
  });
}
"""
    layer_for_markers = (
        MarkerCluster(icon_create_function=cluster_icon_fn).add_to(points_layer)
        if cluster
        else points_layer
    )

    points_js: list[dict[str, Any]] = []

    for _, r in d.iterrows():
        tc = float(r["value"])
        name = (r.get("name") or r.get("shortName") or r["sourceId"])
        unit = r.get("unit") or UNIT_C
        t = r.get("referenceTime")
        t_str = pd.to_datetime(t).strftime("%Y-%m-%d %H:%M UTC") if pd.notna(t) else "ukjent tid"
        qc = r.get("qualityCode")
        qc_str = f"{int(qc)}" if pd.notna(qc) else "ukjent"

        aktivt_url = (
            "/ver/aktivt-varsel"
            f"?lat={float(r['lat']):.6f}"
            f"&lon={float(r['lon']):.6f}"
            f"&sted={quote_plus(str(name))}"
        )
        html = (
            f"{name}<br>"
            f"Temperatur: <b>{tc:.1f} {unit}</b><br>"
            f"Tid: {t_str}<br>"
            f"Kvalitet: {qc_str}<br>"
            f'<a href="{aktivt_url}" style="display:inline-block;margin-top:6px;'
            f'padding:5px 9px;border-radius:8px;background:#0f172a;color:#fff;'
            f'text-decoration:none;font-size:12px;font-weight:700;">'
            f"Åpne aktivitetsvarsel</a>"
        )
        point_label = f"{tc:+.1f}°"
        place_label = str(name)
        if len(place_label) > 16:
            place_label = place_label[:15] + "…"

        col = color_for(tc)
        folium.CircleMarker(
            location=[float(r["lat"]), float(r["lon"])],
            radius=radius_for(tc),
            color="#0f172a",
            weight=1,
            fill=True,
            fill_color=col,
            fill_opacity=0.95,
            opacity=0.6,
            tooltip=folium.Tooltip(
                point_label,
                sticky=False,
                permanent=True,
                direction="center",
                opacity=0.92,
                style=(
                    "background:rgba(255,255,255,.92);"
                    "border:1px solid rgba(15,23,42,.45);"
                    "border-radius:999px;"
                    "padding:1px 6px;"
                    "font-weight:800;"
                    "font-size:12px;"
                    "color:#0f172a;"
                    "box-shadow:0 1px 4px rgba(15,23,42,.18);"
                ),
            ),
            popup=folium.Popup(html, max_width=360),
        ).add_to(layer_for_markers)

        folium.Marker(
            location=[float(r["lat"]), float(r["lon"])],
            icon=folium.DivIcon(
                html=(
                    '<a class="temp-point-label" '
                    f'href="{aktivt_url}" '
                    'style="transform:translate(-50%,-34px);'
                    'display:inline-flex;flex-direction:column;gap:1px;'
                    'padding:2px 7px;'
                    f'background:{col};'
                    'border:1px solid rgba(15,23,42,.55);'
                    'border-radius:10px;'
                    'font-size:12px;font-weight:800;line-height:1.1;'
                    'color:#0f172a;text-decoration:none;white-space:nowrap;'
                    'box-shadow:0 2px 6px rgba(15,23,42,.25);">'
                    f'<span>{point_label}</span>'
                    f'<span style="font-size:10px;font-weight:700;opacity:.9;">{place_label}</span>'
                    '</a>'
                )
            ),
            z_index_offset=1000,
        ).add_to(layer_for_markers)

        points_js.append(
            {
                "sid": str(r["sourceId"]),
                "name": str(name),
                "lat": float(r["lat"]),
                "lon": float(r["lon"]),
                "value": float(tc),
            }
        )

    folium.LayerControl().add_to(m)

    points_json = json.dumps(points_js, ensure_ascii=False)
    default_sort = "warm" if selected_temp == "max" else "cold"

    panel_id = f"toplistPanel_{map_var}"
    body_id = f"toplistBody_{map_var}"
    title_id = f"topTitle_{map_var}"
    sort_id = f"topSortSel_{map_var}"
    tbody_id = f"toplistTbody_{map_var}"

    topbox_html = f"""
    <style>
      #{panel_id} {{
        position: fixed;
        bottom: 12px;
        left: 12px;
        z-index: 9999;
      }}
      @media (min-width: 1024px) {{
        #{panel_id} {{
          left: auto;
          right: 12px;
        }}
      }}
    </style>
    <div id="{panel_id}" style="
      background: rgba(255,255,255,.97); padding: 10px 12px;
      border-radius: 12px; box-shadow: 0 10px 30px rgba(15,23,42,.18);
      font-family: system-ui, -apple-system, 'Segoe UI', sans-serif;
      max-width: 520px;
    ">
      <div style="display:flex; align-items:center; justify-content:space-between; gap:10px;">
        <div style="font-weight:900;">
          <span id="{title_id}">Oppdaterer…</span>
        </div>

        <div style="display:flex; gap:8px; align-items:center;">
          <select id="{sort_id}" style="
            padding:6px 10px; border-radius:999px; border:1px solid #e2e8f0;
            background:white; font-weight:700; font-size:13px; color:#0f172a;
          ">
            <option value="cold" {"selected" if default_sort=="cold" else ""}>Kaldest først</option>
            <option value="warm" {"selected" if default_sort=="warm" else ""}>Varmest først</option>
          </select>

          <button onclick="toggleToplist_{map_var}()" style="border:none;background:#e2e8f0;border-radius:999px;padding:6px 10px;cursor:pointer;">
            Vis/skjul
          </button>
        </div>
      </div>

      <div id="{body_id}" style="margin-top:8px; max-height: 240px; overflow:auto;">
        <table style="border-collapse:collapse; width:100%;">
          <thead>
            <tr>
              <th style="text-align:left; padding:6px 8px; color:#64748b; font-size:12px;">#</th>
              <th style="text-align:left; padding:6px 8px; color:#64748b; font-size:12px;">Stasjon</th>
              <th style="text-align:right; padding:6px 8px; color:#64748b; font-size:12px;">°C</th>
            </tr>
          </thead>
          <tbody id="{tbody_id}">
            <tr><td colspan="3" style="padding:8px; color:#64748b;">Oppdaterer…</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <script>
      function toggleToplist_{map_var}() {{
        const el = document.getElementById("{body_id}");
        if (!el) return;
        el.style.display = (el.style.display === "none") ? "block" : "none";
      }}

      function getMap() {{
        try {{
          if (typeof {map_var} !== "undefined") return {map_var};
        }} catch (e) {{}}
        return null;
      }}

      window._tempPoints = {points_json};
      window._tempMode = "{selected_temp}";
      window._tempLookup = {{}};
      (function() {{
        var pts = window._tempPoints || [];
        for (var i = 0; i < pts.length; i++) {{
          var p = pts[i];
          var k = p.lat.toFixed(6) + ',' + p.lon.toFixed(6);
          window._tempLookup[k] = p.value;
        }}
      }})();

      function updateToplist(map) {{
        const b = map.getBounds();
        const inView = window._tempPoints.filter(p => b.contains([p.lat, p.lon]));

        const sel = document.getElementById("{sort_id}");
        const mode = sel ? (sel.value || "cold") : "cold";
        const desc = (mode === "warm");  // warm => høyeste først

        inView.sort((a,b) => desc ? (b.value - a.value) : (a.value - b.value));

        const TOPN = {int(top_n)};
        const showAll = TOPN === 0;
        const limit = showAll ? Math.min(inView.length, 200) : TOPN;
        const top = inView.slice(0, limit);
        const tb = document.getElementById("{tbody_id}");
        const tt = document.getElementById("{title_id}");
        if (!tb) return;

        if (tt) {{
          const prefix = desc ? "Varmest" : "Kaldest";
          if (showAll) {{
            const shownTxt = inView.length > 200 ? " (viser første 200)" : "";
            tt.textContent = prefix + " · " + inView.length + " stasjoner i utsnittet" + shownTxt;
          }} else {{
            tt.textContent = prefix + " " + TOPN + " i utsnittet (" + inView.length + " stasjoner)";
          }}
        }}

        if (top.length === 0) {{
          tb.innerHTML = '<tr><td colspan="3" style="padding:8px; color:#64748b;">Ingen punkter i utsnittet.</td></tr>';
          return;
        }}

        tb.innerHTML = top.map((p, i) => `
          <tr class="toplist-row" style="cursor:pointer;" data-lat="${{p.lat}}" data-lon="${{p.lon}}" data-name="${{String(p.name||'').replace(/"/g,'&quot;')}}">
            <td style="padding:6px 8px; color:#64748b;">${{i+1}}</td>
            <td style="padding:6px 8px;">
              ${{p.name}}
              <div style="font-size:12px;color:#64748b;">${{p.sid}}</div>
            </td>
            <td style="padding:6px 8px; text-align:right; font-weight:900;">${{p.value.toFixed(1)}} °C</td>
          </tr>
        `).join("");
      }}

      function ensureToplistClickHandler() {{
        const tb = document.getElementById("{tbody_id}");
        if (!tb || tb.dataset.clickBound === "1") return;
        tb.dataset.clickBound = "1";
        tb.addEventListener("click", (ev) => {{
          const row = ev.target.closest(".toplist-row");
          if (!row) return;
          const lat = row.dataset.lat;
          const lon = row.dataset.lon;
          const name = row.dataset.name || "Valgt stasjon";
          if (!lat || !lon) return;
          const target = "/ver/aktivt-varsel?lat=" + encodeURIComponent(lat) +
            "&lon=" + encodeURIComponent(lon) +
            "&sted=" + encodeURIComponent(name);
          window.location.href = target;
        }});
      }}

      (function attachToplistUpdater() {{
        let tries = 0;
        function tick() {{
          const map = getMap();
          if (!map) {{
            tries += 1;
            if (tries < 60) setTimeout(tick, 150);
            return;
          }}

          const sel = document.getElementById("{sort_id}");
          if (sel) sel.addEventListener("change", () => updateToplist(map));

          map.on("moveend", () => updateToplist(map));
          map.on("zoomend", () => updateToplist(map));
          ensureToplistClickHandler();
          updateToplist(map);
        }}
        if (document.readyState === "loading") {{
          document.addEventListener("DOMContentLoaded", tick);
        }} else {{
          tick();
        }}
      }})();
    </script>
    """
    folium.Element(topbox_html).add_to(m.get_root().html)

    label_zoom_js = """
    <style>
      .temp-point-label.hidden-by-zoom { display: none !important; }
    </style>
    <script>
      (function() {
        var mapObj = window.%s;
        if (!mapObj) return;
        function syncTempLabels() {
          var hide = mapObj.getZoom() < 9;
          var labels = document.querySelectorAll('.temp-point-label');
          labels.forEach(function(el){
            if (hide) el.classList.add('hidden-by-zoom');
            else el.classList.remove('hidden-by-zoom');
          });
        }
        mapObj.on('zoomend moveend layeradd', syncTempLabels);
        setTimeout(syncTempLabels, 50);
      })();
    </script>
    """ % map_var
    folium.Element(label_zoom_js).add_to(m.get_root().html)

    return m.get_root().render()


# ======================================================================
# Hoved: bygg HTML
# ======================================================================

def build_min_temp_map_html(
    *,
    county: Optional[str] = None,
    temp: TempType = "max",
    period: Period = "next7d",
    date_str: Optional[str] = None,   # YYYY-MM-DD for day
    month_str: Optional[str] = None,  # YYYY-MM for month
    year_str: Optional[str] = None,   # YYYY for year
    top_n: int = 0,
    timeout: int = DEFAULT_TIMEOUT,
    batch_size: int = 80,
    limit: int = 1000,
    qualities: str = "0,1,2,3,4",
) -> str:
    if not county:
        return make_empty_map_with_dropdown(selected_temp=temp, selected_period=period, selected_top_n=top_n)

    if temp not in TEMP_TYPES:
        temp = "max"
    if period not in {"last", "day", "month", "year", "next24h", "next48h", "next7d"}:
        period = "next7d"

    try:
        top_n = int(top_n)
    except Exception:
        top_n = 0
    # 0 = vis alle stasjoner (kun meningsfullt ved county_is_all)
    top_n = max(0, min(top_n, 5000))

    now = datetime.now(timezone.utc)

    # UI defaults
    ui_date = date_str or _date.today().isoformat()
    ui_month = month_str or now.strftime("%Y-%m")
    ui_year = year_str or now.strftime("%Y")


    county_is_all = (county == "ALL")
    if county_is_all:
        frames = [stations_in_county(c) for c in NORWAY_COUNTIES]
        frames = [df for df in frames if df is not None and not df.empty]
        src_meta = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    else:
        src_meta = stations_in_county(county)

    if src_meta.empty:
        return make_empty_map_with_dropdown(
            selected_county=county,
            selected_temp=temp,
            selected_period=period,
            selected_top_n=top_n,
        )

    # ---- Forsøk å lese fra precomputed station-metrics-cache. -----------
    # Cachen dekker {last, next24h, next48h, next7d}. Andre perioder
    # (day/month/year) faller fortsatt tilbake til live API under.
    if _load_station_metric is not None and period in {"last", "next24h", "next48h", "next7d"}:
        metric_name = {"min": "temp_min", "max": "temp_max", "mean": "temp_mean"}[temp]
        wanted_counties = NORWAY_COUNTIES if county_is_all else [county]
        try:
            cached = _load_station_metric(metric_name, period, counties=wanted_counties)
        except Exception:
            cached = pd.DataFrame()
        if not cached.empty:
            cached = cached.dropna(subset=["lat", "lon", "value"]).copy()
            if county_is_all and top_n > 0:
                if temp == "min":
                    cached = cached.nsmallest(top_n, "value")
                else:
                    cached = cached.nlargest(top_n, "value")
            if not cached.empty:
                updated = now.strftime("%Y-%m-%d %H:%M UTC")
                if period in FORECAST_MODES:
                    title = (
                        f"{TEMP_TITLES[temp][period]} – {county}"
                        f"<br><small>Oppdatert ca. {updated}</small>"
                    )
                    element_used_label = "YR locationforecast (cache)"
                else:
                    title = (
                        f'{TEMP_TYPES[temp]["label"]} – siste døgn ({county})'
                        f"<br><small>Oppdatert ca. {updated}</small>"
                    )
                    element_used_label = (
                        f'{TEMP_TYPES[temp]["fn"]}(air_temperature P1D) (cache)'
                    )
                return make_temp_map(
                    cached,
                    title=title,
                    selected_county=county,
                    selected_temp=temp,
                    selected_period=period,
                    selected_date=ui_date,
                    selected_month=ui_month,
                    selected_year=ui_year,
                    selected_top_n=top_n,
                    element_used=element_used_label,
                    cluster=True,
                    heatmap_show=True,
                    heat_radius=25,
                    heat_blur=18,
                    top_n=top_n,
                )
        # Cache-miss → faller tilbake til live API under.

    if period in FORECAST_MODES:
        merged = fetch_temp_forecast(src_meta, mode=period, temp_kind=temp, timeout=timeout)
        if merged.empty:
            return make_empty_map_with_dropdown(
                selected_county=county,
                selected_temp=temp,
                selected_period=period,
                selected_top_n=top_n,
            )

        if county_is_all and top_n > 0:
            if temp == "min":
                merged = merged.nsmallest(top_n, "value")
            else:
                merged = merged.nlargest(top_n, "value")

        if merged.empty:
            return make_empty_map_with_dropdown(
                selected_county=county,
                selected_temp=temp,
                selected_period=period,
                selected_top_n=top_n,
            )

        updated = now.strftime("%Y-%m-%d %H:%M UTC")
        title = f"{TEMP_TITLES[temp][period]} – {county}<br><small>Oppdatert ca. {updated}</small>"

        return make_temp_map(
            merged,
            title=title,
            selected_county=county,
            selected_temp=temp,
            selected_period=period,
            selected_date=ui_date,
            selected_month=ui_month,
            selected_year=ui_year,
            selected_top_n=top_n,
            element_used="YR locationforecast",
            cluster=True,
            heatmap_show=True,
            heat_radius=25,
            heat_blur=18,
            top_n=top_n,
        )

    # referencetime + title
    if period == "day":
        day = _date.fromisoformat(ui_date)
        start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
        end = start + timedelta(days=1)
        referencetime = f"{start.isoformat()}/{end.isoformat()}"
        title_base = f'{TEMP_TYPES[temp]["label"]} – døgn ({ui_date}) – {county}'

    elif period == "month":
        start, end = _month_bounds_utc(ui_month)
        referencetime = f"{start.isoformat()}/{end.isoformat()}"
        title_base = f'{TEMP_TYPES[temp]["label"]} – måned ({ui_month}) – {county}'

    elif period == "year":
        # ✅ NYTT: "Valgt år" = hittil i år dersom inneværende år, ellers hele året.
        yy = int(ui_year)
        start = datetime(yy, 1, 1, tzinfo=timezone.utc)
        today = _date.today()
        if yy == today.year:
            # slutt eksklusiv => i morgen 00:00 UTC
            end = datetime(today.year, today.month, today.day, tzinfo=timezone.utc) + timedelta(days=1)
            title_base = f'{TEMP_TYPES[temp]["label"]} – hittil i år ({yy}) – {county}'
        else:
            end = datetime(yy + 1, 1, 1, tzinfo=timezone.utc)
            title_base = f'{TEMP_TYPES[temp]["label"]} – år ({yy}) – {county}'
        referencetime = f"{start.isoformat()}/{end.isoformat()}"

    else:
        # last: hent siste ~2 døgn og plukk nyeste P1D per stasjon
        start_dt = now - timedelta(days=2)
        referencetime = f"{start_dt.isoformat()}/{now.isoformat()}"
        title_base = f'{TEMP_TYPES[temp]["label"]} – siste døgn ({county})'

    # ✅ Element-kandidater:
    # - year: bruk P1D (ikke P1Y) og aggregér selv
    # - ellers: som før
    if period == "year":
        element_candidates = _elements_for(temp, "day")  # P1D
    else:
        element_candidates = _elements_for(temp, period)

    auth = _env_auth()

    with requests.Session() as sess:
        sources = src_meta["baseId"].astype(str).tolist()

        obs = pd.DataFrame()
        element_used: str | None = None
        for el in element_candidates:
            tmp = fetch_observations_interval(
                sess,
                auth=auth,
                sources=sources,
                referencetime=referencetime,
                elements=el,
                timeout=timeout,
                batch_size=batch_size,
                limit=limit,
                qualities=qualities,
            )
            if not tmp.empty:
                obs = tmp
                element_used = el
                break

    if obs.empty:
        m = folium.Map(location=[64.5, 11.0], zoom_start=5, tiles="OpenStreetMap")
        folium.Element(_loading_overlay_js()).add_to(m.get_root().html)
        msg = f"""
        <div style="
          position: fixed; top: 12px; right: 12px; z-index: 9999;
          background: rgba(255,255,255,.95); padding: 12px 12px;
          border-radius: 12px; box-shadow: 0 10px 30px rgba(15,23,42,.18);
          font-family: system-ui, -apple-system, 'Segoe UI', sans-serif;
          max-width: 420px;
        ">
          <div style="font-weight:900; margin-bottom:6px;">Ingen data</div>
          <div style="font-size:13px; color:#334155;">
            Fant ingen tidsserier for valgt kombinasjon i <b>{county}</b>.
            Prøv annen temperaturtype eller periode.
          </div>
        </div>
        """
        folium.Element(msg).add_to(m.get_root().html)
        return m.get_root().render()

    # plukk/agg per stasjon
    if period == "day":
        picked = pick_value_in_day(obs, day=_date.fromisoformat(ui_date))
    elif period == "year":
        picked = aggregate_ytd_temp_per_station(obs, temp=temp)
    else:
        picked = pick_latest_value_per_station(obs)

    if picked.empty:
        return make_empty_map_with_dropdown(
            selected_county=county,
            selected_temp=temp,
            selected_period=period,
            selected_top_n=top_n,
        )

    picked["baseId"] = picked["sourceId"].astype(str).map(base_source_id)
    merged = picked.merge(src_meta, on="baseId", how="left").drop(columns=["baseId"])
    merged = merged.dropna(subset=["lat", "lon", "value"])

    if county == "ALL" and top_n > 0:
        # For "Hele landet": plott kun topp N for å holde kartet raskt
        if temp == "min":
            merged = merged.nsmallest(top_n, "value")
        else:
            merged = merged.nlargest(top_n, "value")

    if merged.empty:
        return make_empty_map_with_dropdown(
            selected_county=county,
            selected_temp=temp,
            selected_period=period,
            selected_top_n=top_n,
        )

    updated = now.strftime("%Y-%m-%d %H:%M UTC")
    used_txt = f" ({element_used})" if element_used else ""
    title = f"{title_base}{used_txt}<br><small>Oppdatert ca. {updated}</small>"

    return make_temp_map(
        merged,
        title=title,
        selected_county=county,
        selected_temp=temp,
        selected_period=period,
        selected_date=ui_date,
        selected_month=ui_month,
        selected_year=ui_year,
        selected_top_n=top_n,
        element_used=element_used or "(ukjent)",
        cluster=True,
        heatmap_show=True,
        heat_radius=25,
        heat_blur=18,
        top_n=top_n,
    )


# ======================================================================
# Temperatursammenligning (to år, same datoperiode)
# ======================================================================

_DIFF_COLOR_STOPS: list[tuple[float, tuple[int, int, int]]] = [
    (-6.0, (29,  78, 216)),
    (-3.0, (96, 165, 250)),
    (-1.0, (191, 219, 254)),
    ( 0.0, (241, 245, 249)),
    ( 1.0, (254, 202, 202)),
    ( 3.0, (248, 113, 113)),
    ( 6.0, (185,  28,  28)),
]

_MONTH_LABELS_NO = ["Jan", "Feb", "Mar", "Apr", "Mai", "Jun",
                    "Jul", "Aug", "Sep", "Okt", "Nov", "Des"]


def color_for_diff(diff: float) -> str:
    """Divergerende fargeskala: blå (år1 kaldere) → hvit (likt) → rød (år1 varmere)."""
    stops = _DIFF_COLOR_STOPS
    if diff <= stops[0][0]:
        return _rgb_to_hex(stops[0][1])
    if diff >= stops[-1][0]:
        return _rgb_to_hex(stops[-1][1])
    for (t1, c1), (t2, c2) in zip(stops, stops[1:]):
        if t1 <= diff <= t2:
            f = 0.0 if t2 == t1 else (diff - t1) / (t2 - t1)
            r = int(round(c1[0] + (c2[0] - c1[0]) * f))
            g = int(round(c1[1] + (c2[1] - c1[1]) * f))
            b = int(round(c1[2] + (c2[2] - c1[2]) * f))
            return _rgb_to_hex((r, g, b))
    return _rgb_to_hex(stops[-1][1])


def _diff_color_js() -> str:
    stops_js = json.dumps([{"t": t, "rgb": list(rgb)} for t, rgb in _DIFF_COLOR_STOPS])
    return f"""<script>
  window._diffColorStops = {stops_js};
  window._colorForDiff = function(diff) {{
    var s = window._diffColorStops;
    if (!window._rgbToHex) return '#94a3b8';
    if (diff <= s[0].t) return window._rgbToHex(s[0].rgb);
    if (diff >= s[s.length-1].t) return window._rgbToHex(s[s.length-1].rgb);
    for (var i = 0; i < s.length-1; i++) {{
      var a = s[i], b = s[i+1];
      if (a.t <= diff && diff <= b.t) {{
        var f = (b.t===a.t) ? 0 : (diff-a.t)/(b.t-a.t);
        return window._rgbToHex([
          a.rgb[0]+(b.rgb[0]-a.rgb[0])*f,
          a.rgb[1]+(b.rgb[1]-a.rgb[1])*f,
          a.rgb[2]+(b.rgb[2]-a.rgb[2])*f
        ]);
      }}
    }}
    return window._rgbToHex(s[s.length-1].rgb);
  }};
</script>
"""


def _diff_legend_html(year1: int, year2: int) -> str:
    stops = _DIFF_COLOR_STOPS
    min_t, max_t = stops[0][0], stops[-1][0]
    gradient_stops = ", ".join(
        f"{_rgb_to_hex(rgb)} {((t - min_t) / (max_t - min_t)) * 100:.1f}%"
        for t, rgb in stops
    )
    ticks = [-6, -4, -2, 0, 2, 4, 6]
    tick_html = "".join(
        f'<span style="position:absolute;left:{((t - min_t) / (max_t - min_t)) * 100:.1f}%;'
        f'transform:translateX(-50%);top:14px;font-size:11px;color:#334155;">{t:+d}°</span>'
        for t in ticks
    )
    return f"""
    <div style="position:fixed;bottom:12px;right:12px;z-index:9998;
      background:rgba(255,255,255,.97);padding:10px 14px 26px 14px;
      border-radius:12px;box-shadow:0 10px 30px rgba(15,23,42,.18);
      font-family:system-ui,-apple-system,'Segoe UI',sans-serif;min-width:300px;">
      <div style="font-size:12px;font-weight:700;color:#334155;margin-bottom:4px;">
        Avvik i middeltemperatur: {year1} minus {year2} (°C)
      </div>
      <div style="display:flex;justify-content:space-between;font-size:10px;color:#94a3b8;margin-bottom:4px;">
        <span>← Kaldere i {year1}</span><span>Likt</span><span>Varmere i {year1} →</span>
      </div>
      <div style="position:relative;height:14px;border-radius:7px;
        background:linear-gradient(to right,{gradient_stops});"></div>
      <div style="position:relative;height:20px;">{tick_html}</div>
    </div>
    """


def _fetch_monthly_means_for_year(
    *,
    auth: FrostAuth,
    sources: list[str],
    year: int,
    from_month: int,
    to_month: int,
    timeout: int,
    batch_size: int,
    limit: int,
    qualities: str,
) -> pd.DataFrame:
    """Hent månedlige middeltemperaturer (P1M) for ett år og et månedsspenn."""
    start = datetime(year, from_month, 1, tzinfo=timezone.utc)
    if to_month == 12:
        end = datetime(year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        end = datetime(year, to_month + 1, 1, tzinfo=timezone.utc)
    referencetime = f"{start.isoformat()}/{end.isoformat()}"
    with requests.Session() as sess:
        df = fetch_observations_interval(
            sess, auth=auth, sources=sources, referencetime=referencetime,
            elements="mean(air_temperature P1M)", timeout=timeout,
            batch_size=batch_size, limit=limit, qualities=qualities,
        )
    return df


def _avg_monthly_per_station(df: pd.DataFrame) -> pd.DataFrame:
    d = df.dropna(subset=["sourceId", "value"]).copy()
    d["value"] = pd.to_numeric(d["value"], errors="coerce")
    return d.dropna(subset=["value"]).groupby("sourceId", as_index=False)["value"].mean()


def _comparison_panel_html(
    *,
    county: str,
    from_month: int,
    to_month: int,
    year1: int,
    year2: int,
    title: str,
) -> str:
    current_year = datetime.now().year

    county_opts = "\n".join([
        f'<option value="ALL" {"selected" if county == "ALL" else ""}>Hele landet</option>',
        *[f'<option value="{c}" {"selected" if c == county else ""}>{c}</option>'
          for c in NORWAY_COUNTIES],
    ])
    month_opts_from = "\n".join(
        f'<option value="{i}" {"selected" if i == from_month else ""}>{_MONTH_LABELS_NO[i-1]}</option>'
        for i in range(1, 13)
    )
    month_opts_to = "\n".join(
        f'<option value="{i}" {"selected" if i == to_month else ""}>{_MONTH_LABELS_NO[i-1]}</option>'
        for i in range(1, 13)
    )
    year_range = list(range(current_year, current_year - 15, -1))
    year1_opts = "\n".join(
        f'<option value="{y}" {"selected" if y == year1 else ""}>{y}</option>'
        for y in year_range
    )
    year2_opts = "\n".join(
        f'<option value="{y}" {"selected" if y == year2 else ""}>{y}</option>'
        for y in year_range
    )

    sel_style = "width:100%;margin-top:4px;margin-bottom:10px;padding:8px 10px;border:1px solid #e2e8f0;border-radius:10px;background:white;"
    lbl_style = "font-size:12px;color:#64748b;"

    return f"""
    {_collapsible_panel_assets()}
    <div id="ctrlPanel" style="
      position:fixed;top:12px;right:12px;z-index:9999;
      background:rgba(255,255,255,.95);padding:12px;
      border-radius:12px;box-shadow:0 10px 30px rgba(15,23,42,.18);
      font-family:system-ui,-apple-system,'Segoe UI',sans-serif;
      max-width:360px;
    ">
      <div class="ctrl-panel-header">
        <div style="font-weight:900;font-size:14px;">{title}</div>
        <button id="ctrlPanelToggle" type="button" class="ctrl-panel-toggle" aria-label="Skjul filtre">▴</button>
      </div>
      <div class="ctrl-panel-body">

      <label style="{lbl_style}">Periode (måneder – år velges nedenfor)</label>
      <div style="display:flex;gap:8px;align-items:flex-end;margin-top:6px;margin-bottom:10px;">
        <div style="flex:1;">
          <div style="font-size:11px;color:#94a3b8;margin-bottom:3px;">Fra måned</div>
          <select id="fromMonth" style="width:100%;padding:7px 9px;border:1px solid #e2e8f0;border-radius:8px;background:white;font-size:13px;">
            {month_opts_from}
          </select>
        </div>
        <div style="padding-bottom:8px;color:#94a3b8;">–</div>
        <div style="flex:1;">
          <div style="font-size:11px;color:#94a3b8;margin-bottom:3px;">Til måned</div>
          <select id="toMonth" style="width:100%;padding:7px 9px;border:1px solid #e2e8f0;border-radius:8px;background:white;font-size:13px;">
            {month_opts_to}
          </select>
        </div>
      </div>

      <div style="display:flex;gap:8px;margin-bottom:10px;">
        <div style="flex:1;">
          <label style="{lbl_style}">År 1</label>
          <select id="year1Sel" style="{sel_style}margin-bottom:0;">{year1_opts}</select>
        </div>
        <div style="flex:1;">
          <label style="{lbl_style}">År 2</label>
          <select id="year2Sel" style="{sel_style}margin-bottom:0;">{year2_opts}</select>
        </div>
      </div>

      <label style="{lbl_style}">Fylke</label>
      <select id="countySel" style="{sel_style}">
        {county_opts}
      </select>

      <button id="refreshBtn" style="
        margin-top:2px;width:100%;padding:9px 12px;border:none;
        border-radius:999px;background:#0f172a;color:white;
        cursor:pointer;font-weight:800;
      ">Hent data</button>
      </div>
    </div>
    <script>
      document.getElementById('refreshBtn').addEventListener('click', function() {{
        var fromM = parseInt(document.getElementById('fromMonth').value || '1');
        var toM   = parseInt(document.getElementById('toMonth').value || '12');
        var y1    = document.getElementById('year1Sel').value;
        var y2    = document.getElementById('year2Sel').value;
        var c     = document.getElementById('countySel').value;
        if (fromM > toM) {{
          alert('Fra-måneden kan ikke være etter til-måneden.');
          return;
        }}
        if (y1 === y2) {{
          alert('År 1 og År 2 må være forskjellige.');
          return;
        }}
        if (window.showLoading) window.showLoading();
        window.location.href = '/ver/temp-sammenlign-kart?' +
          'from_month=' + fromM +
          '&to_month='  + toM  +
          '&year1='     + y1   +
          '&year2='     + y2   +
          '&county='    + encodeURIComponent(c);
      }});
    </script>
    """


def _make_comparison_map(
    df: pd.DataFrame,
    *,
    county: str,
    from_month: int,
    to_month: int,
    year1: int,
    year2: int,
) -> str:
    from_m_lbl = _MONTH_LABELS_NO[from_month - 1]
    to_m_lbl   = _MONTH_LABELS_NO[to_month - 1]
    county_lbl = "Hele landet" if county == "ALL" else county
    period_lbl = f"{from_m_lbl}–{to_m_lbl}"
    title      = f"Temperatursammenligning {year1} vs {year2}"

    center_lat = float(df["lat"].mean())
    center_lon = float(df["lon"].mean())
    m = folium.Map(location=[center_lat, center_lon], zoom_start=6, tiles="OpenStreetMap")
    folium.Element(_loading_overlay_js()).add_to(m.get_root().html)
    folium.Element(_temp_color_js()).add_to(m.get_root().html)
    folium.Element(_diff_color_js()).add_to(m.get_root().html)
    folium.Element(_diff_legend_html(year1, year2)).add_to(m.get_root().html)

    panel_title = f"{title}<br><small style='font-weight:600;color:#64748b;'>{period_lbl} · {county_lbl}</small>"
    panel_html = _comparison_panel_html(
        county=county, from_month=from_month, to_month=to_month,
        year1=year1, year2=year2, title=panel_title,
    )
    folium.Element(panel_html).add_to(m.get_root().html)

    map_var = m.get_name()

    cluster_icon_fn = """
function(cluster) {
  var children = cluster.getAllChildMarkers();
  var lookup = window._diffLookup || {};
  var diffs = [];
  for (var i = 0; i < children.length; i++) {
    var ll = children[i].getLatLng();
    var k = ll.lat.toFixed(6) + ',' + ll.lng.toFixed(6);
    var v = lookup[k];
    if (typeof v === 'number' && !isNaN(v)) diffs.push(v);
  }
  var n = cluster.getChildCount();
  var label, color;
  if (diffs.length === 0) {
    label = String(n); color = '#94a3b8';
  } else {
    var avg = diffs.reduce(function(a,b){return a+b;},0) / diffs.length;
    label = (avg >= 0 ? '+' : '') + avg.toFixed(1) + '°';
    color = window._colorForDiff ? window._colorForDiff(avg) : '#94a3b8';
  }
  var size = Math.min(58, Math.max(38, 34 + Math.log2(n+1)*3));
  return L.divIcon({
    html: '<div style="background:'+color+';border:2px solid rgba(15,23,42,.85);border-radius:50%;width:'+size+'px;height:'+size+'px;display:flex;flex-direction:column;align-items:center;justify-content:center;box-shadow:0 4px 12px rgba(0,0,0,.25);"><span style="font-size:13px;font-weight:800;line-height:1;color:#0f172a;text-shadow:0 0 4px rgba(255,255,255,.85);">'+label+'</span><span style="font-size:9px;line-height:1;margin-top:2px;color:#0f172a;opacity:.7;">n='+n+'</span></div>',
    className: 'diff-cluster-icon',
    iconSize: L.point(size, size)
  });
}
"""
    points_layer = folium.FeatureGroup(name="Stasjoner", show=True)
    cluster = MarkerCluster(icon_create_function=cluster_icon_fn).add_to(points_layer)
    points_layer.add_to(m)

    points_js: list[dict] = []

    for _, r in df.iterrows():
        diff  = float(r["diff"])
        y1_val = float(r["y1"])
        y2_val = float(r["y2"])
        name  = r.get("name") or r.get("shortName") or r["sourceId"]
        col   = color_for_diff(diff)
        diff_label  = f"{diff:+.1f}°"
        place_label = str(name)[:15] + ("…" if len(str(name)) > 15 else "")

        popup_html = (
            f"<b>{name}</b><br>"
            f"Middeltemp. {year1}: <b>{y1_val:.1f} °C</b><br>"
            f"Middeltemp. {year2}: <b>{y2_val:.1f} °C</b><br>"
            f"Avvik ({year1}–{year2}): <b>{diff:+.1f} °C</b>"
        )

        folium.CircleMarker(
            location=[float(r["lat"]), float(r["lon"])],
            radius=8,
            color="#0f172a",
            weight=1,
            fill=True,
            fill_color=col,
            fill_opacity=0.95,
            opacity=0.6,
            tooltip=folium.Tooltip(
                diff_label,
                sticky=False,
                permanent=True,
                direction="center",
                opacity=0.92,
                style=(
                    "background:rgba(255,255,255,.92);"
                    "border:1px solid rgba(15,23,42,.45);"
                    "border-radius:999px;"
                    "padding:1px 6px;"
                    "font-weight:800;"
                    "font-size:12px;"
                    "color:#0f172a;"
                    "box-shadow:0 1px 4px rgba(15,23,42,.18);"
                ),
            ),
            popup=folium.Popup(popup_html, max_width=280),
        ).add_to(cluster)

        folium.Marker(
            location=[float(r["lat"]), float(r["lon"])],
            icon=folium.DivIcon(
                html=(
                    '<span style="transform:translate(-50%,-34px);'
                    'display:inline-flex;flex-direction:column;gap:1px;'
                    'padding:2px 7px;'
                    f'background:{col};'
                    'border:1px solid rgba(15,23,42,.55);'
                    'border-radius:10px;'
                    'font-size:12px;font-weight:800;line-height:1.1;'
                    'color:#0f172a;white-space:nowrap;'
                    'box-shadow:0 2px 6px rgba(15,23,42,.25);">'
                    f'<span>{diff_label}</span>'
                    f'<span style="font-size:10px;font-weight:700;opacity:.9;">{place_label}</span>'
                    '</span>'
                )
            ),
            z_index_offset=1000,
        ).add_to(cluster)

        points_js.append({
            "sid":  str(r["sourceId"]),
            "name": str(name),
            "lat":  float(r["lat"]),
            "lon":  float(r["lon"]),
            "diff": round(diff, 2),
            "y1":   round(y1_val, 1),
            "y2":   round(y2_val, 1),
        })

    folium.LayerControl().add_to(m)

    points_json = json.dumps(points_js, ensure_ascii=False)
    panel_id = f"cmpPanel_{map_var}"
    body_id  = f"cmpBody_{map_var}"
    tbody_id = f"cmpTbody_{map_var}"
    sort_id  = f"cmpSort_{map_var}"

    list_html = f"""
    <style>
      #{panel_id} {{
        position: fixed; bottom: 12px; left: 12px; z-index: 9999;
      }}
      @media (min-width: 1024px) {{
        #{panel_id} {{ left: auto; right: 12px; }}
      }}
    </style>
    <div id="{panel_id}" style="
      background:rgba(255,255,255,.97);padding:10px 12px;
      border-radius:12px;box-shadow:0 10px 30px rgba(15,23,42,.18);
      font-family:system-ui,-apple-system,'Segoe UI',sans-serif;
      max-width:520px;
    ">
      <div style="display:flex;align-items:center;justify-content:space-between;gap:10px;">
        <div style="font-weight:900;font-size:13px;" id="{sort_id}_title">Stasjoner i utsnitt</div>
        <div style="display:flex;gap:8px;align-items:center;">
          <select id="{sort_id}" style="padding:6px 10px;border-radius:999px;border:1px solid #e2e8f0;background:white;font-weight:700;font-size:13px;">
            <option value="warm">Varmest ({year1}) først</option>
            <option value="cold">Kaldest ({year1}) først</option>
          </select>
          <button onclick="(function(){{var el=document.getElementById('{body_id}');el.style.display=el.style.display==='none'?'block':'none';}})()"
            style="border:none;background:#e2e8f0;border-radius:999px;padding:6px 10px;cursor:pointer;">
            Vis/skjul
          </button>
        </div>
      </div>
      <div id="{body_id}" style="margin-top:8px;max-height:240px;overflow:auto;">
        <table style="border-collapse:collapse;width:100%;">
          <thead>
            <tr>
              <th style="text-align:left;padding:4px 6px;color:#64748b;font-size:11px;">#</th>
              <th style="text-align:left;padding:4px 6px;color:#64748b;font-size:11px;">Stasjon</th>
              <th style="text-align:right;padding:4px 6px;color:#64748b;font-size:11px;">{year1}</th>
              <th style="text-align:right;padding:4px 6px;color:#64748b;font-size:11px;">{year2}</th>
              <th style="text-align:right;padding:4px 6px;color:#64748b;font-size:11px;">Avvik</th>
            </tr>
          </thead>
          <tbody id="{tbody_id}">
            <tr><td colspan="5" style="padding:8px;color:#64748b;">Oppdaterer…</td></tr>
          </tbody>
        </table>
      </div>
    </div>
    <script>
      window._cmpPoints = {points_json};
      window._diffLookup = {{}};
      (function() {{
        var pts = window._cmpPoints || [];
        for (var i = 0; i < pts.length; i++) {{
          var p = pts[i];
          window._diffLookup[p.lat.toFixed(6)+','+p.lon.toFixed(6)] = p.diff;
        }}
      }})();

      function updateCmpList(map) {{
        var b = map.getBounds();
        var inView = (window._cmpPoints||[]).filter(function(p) {{
          return b.contains([p.lat, p.lon]);
        }});
        var sortSel = document.getElementById("{sort_id}");
        var desc = !sortSel || sortSel.value !== 'cold';
        inView.sort(function(a,b) {{ return desc ? b.diff-a.diff : a.diff-b.diff; }});
        var shown = inView.slice(0, 200);
        var tbody = document.getElementById("{tbody_id}");
        if (!tbody) return;
        var titleEl = document.getElementById("{sort_id}_title");
        if (titleEl) titleEl.textContent = 'Viser ' + Math.min(shown.length, inView.length) + ' av ' + inView.length + ' stasjoner';
        if (shown.length === 0) {{
          tbody.innerHTML = '<tr><td colspan="5" style="padding:8px;color:#64748b;">Ingen stasjoner i utsnitt.</td></tr>';
          return;
        }}
        tbody.innerHTML = shown.map(function(p, i) {{
          var col = window._colorForDiff ? window._colorForDiff(p.diff) : '#94a3b8';
          var sign = p.diff >= 0 ? '+' : '';
          return '<tr>' +
            '<td style="padding:4px 6px;color:#94a3b8;font-size:12px;">'+(i+1)+'</td>'+
            '<td style="padding:4px 6px;font-size:13px;">'+
              '<div style="font-weight:700;">'+p.name+'</div>'+
              '<div style="font-size:10px;color:#94a3b8;">'+p.sid+'</div>'+
            '</td>'+
            '<td style="padding:4px 6px;text-align:right;font-size:13px;">'+p.y1.toFixed(1)+'°</td>'+
            '<td style="padding:4px 6px;text-align:right;font-size:13px;">'+p.y2.toFixed(1)+'°</td>'+
            '<td style="padding:4px 6px;text-align:right;font-size:13px;font-weight:800;color:'+col+';'+
              'text-shadow:0 0 3px rgba(0,0,0,.1);">'+sign+p.diff.toFixed(1)+'°</td>'+
            '</tr>';
        }}).join('');
      }}

      function initCmpList() {{
        var map = null;
        try {{ map = {map_var}; }} catch(e) {{ }}
        if (!map) {{ setTimeout(initCmpList, 300); return; }}
        updateCmpList(map);
        map.on('moveend zoomend', function() {{ updateCmpList(map); }});
        document.getElementById("{sort_id}").addEventListener('change', function() {{
          updateCmpList(map);
        }});
      }}
      if (document.readyState === 'loading') {{
        document.addEventListener('DOMContentLoaded', initCmpList);
      }} else {{
        initCmpList();
      }}
    </script>
    """

    folium.Element(list_html).add_to(m.get_root().html)
    return m._repr_html_()


def _comparison_initial_map(year1: int, year2: int) -> str:
    """Tomt kart med valgpanel – vises ved første sidelast (ingen API-kall)."""
    m = folium.Map(location=[64.5, 11.0], zoom_start=5, tiles="OpenStreetMap")
    panel_html = _comparison_panel_html(
        county="ALL", from_month=1, to_month=5,
        year1=year1, year2=year2,
        title="Temperatursammenligning – to år",
    )
    folium.Element(panel_html).add_to(m.get_root().html)
    folium.Element("""
    <div style="position:fixed;top:50%;left:50%;transform:translate(-50%,-50%);z-index:9998;
      background:rgba(255,255,255,.92);padding:24px 32px;border-radius:16px;
      box-shadow:0 10px 30px rgba(15,23,42,.15);font-family:system-ui,sans-serif;text-align:center;
      pointer-events:none;">
      <div style="font-size:32px;margin-bottom:10px;">🗓️</div>
      <div style="font-weight:800;font-size:16px;margin-bottom:6px;">Velg periode og år</div>
      <div style="color:#64748b;font-size:13px;">Fyll inn feltene øverst til høyre og klikk «Hent data».</div>
    </div>
    """).add_to(m.get_root().html)
    return m._repr_html_()


def _comparison_empty_map(
    *,
    county: str,
    from_month: int,
    to_month: int,
    year1: int,
    year2: int,
) -> str:
    m = folium.Map(location=[64.5, 11.0], zoom_start=5, tiles="OpenStreetMap")
    folium.Element(_loading_overlay_js()).add_to(m.get_root().html)
    panel_html = _comparison_panel_html(
        county=county, from_month=from_month, to_month=to_month,
        year1=year1, year2=year2,
        title=f"Temperatursammenligning {year1} vs {year2}",
    )
    folium.Element(panel_html).add_to(m.get_root().html)
    folium.Element("""
    <div style="position:fixed;top:50%;left:50%;transform:translate(-50%,-50%);z-index:9999;
      background:rgba(255,255,255,.95);padding:24px 32px;border-radius:16px;
      box-shadow:0 10px 30px rgba(15,23,42,.2);font-family:system-ui,sans-serif;text-align:center;">
      <div style="font-size:28px;margin-bottom:10px;">📭</div>
      <div style="font-weight:800;font-size:16px;margin-bottom:6px;">Ingen data</div>
      <div style="color:#64748b;font-size:13px;">Frost-API returnerte ingen observasjoner for valgt periode og fylke.</div>
    </div>
    """).add_to(m.get_root().html)
    return m._repr_html_()


def build_temp_comparison_map_html(
    *,
    county: str = "ALL",
    from_month: int = 1,
    to_month: int = 5,
    year1: int,
    year2: int,
    timeout: int = 30,
    qualities: str = "0,1,2,3,4",
) -> str:
    """Sammenligner gjennomsnittlig middeltemperatur for et månedsspenn mellom to år.
    Bruker månedlige P1M-midler fra Frost – raskt nok for hele landet uten fylkefilter."""
    from_month = max(1, min(12, from_month))
    to_month   = max(1, min(12, to_month))
    if from_month > to_month:
        from_month, to_month = to_month, from_month

    n_months = to_month - from_month + 1

    county_is_all = (county == "ALL")
    if county_is_all:
        frames = [stations_in_county(c) for c in NORWAY_COUNTIES]
        frames = [df for df in frames if df is not None and not df.empty]
        src_meta = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    else:
        src_meta = stations_in_county(county)

    if src_meta is None or src_meta.empty:
        return _comparison_empty_map(county=county, from_month=from_month, to_month=to_month, year1=year1, year2=year2)

    if "has_temp" in src_meta.columns:
        src_meta = src_meta[src_meta["has_temp"] == True]  # noqa: E712
    if src_meta.empty:
        return _comparison_empty_map(county=county, from_month=from_month, to_month=to_month, year1=year1, year2=year2)

    # For P1M: store batch-størrelser og sidegrenser for å minimere antall API-kall.
    # Maks 400 stasjoner for hele landet (nok for et representativt kart).
    _STATION_CAP = 400
    if county_is_all and len(src_meta) > _STATION_CAP:
        src_meta = src_meta.head(_STATION_CAP)

    # batch_size=300 og limit = 300 * n_months passer ett API-svar pr. batch
    # (300 stasjoner × 5 mnd = 1500 rader, trygt under Frost-grensen).
    batch_size = 300
    limit = max(1000, batch_size * n_months + 200)

    sources = src_meta["baseId"].astype(str).tolist()
    auth = _env_auth()

    fetch_kwargs = dict(
        auth=auth, sources=sources, from_month=from_month, to_month=to_month,
        timeout=timeout, batch_size=batch_size, limit=limit, qualities=qualities,
    )
    with ThreadPoolExecutor(max_workers=2) as ex:
        f1 = ex.submit(_fetch_monthly_means_for_year, year=year1, **fetch_kwargs)
        f2 = ex.submit(_fetch_monthly_means_for_year, year=year2, **fetch_kwargs)
        df1, df2 = f1.result(), f2.result()

    if df1.empty or df2.empty:
        return _comparison_empty_map(county=county, from_month=from_month, to_month=to_month, year1=year1, year2=year2)

    # Frost returnerer sourceId med sensorsuffiks (SN18700:0); parquet bruker
    # bare baseId (SN18700). Strip suffikset før merge.
    for _df in (df1, df2):
        _df["sourceId"] = _df["sourceId"].astype(str).map(base_source_id)

    avg1 = _avg_monthly_per_station(df1).rename(columns={"value": "y1"})
    avg2 = _avg_monthly_per_station(df2).rename(columns={"value": "y2"})
    merged = avg1.merge(avg2, on="sourceId")
    merged["diff"] = merged["y1"] - merged["y2"]

    meta_cols = [c for c in ["baseId", "lat", "lon", "name", "shortName", "county"] if c in src_meta.columns]
    meta = src_meta[meta_cols].rename(columns={"baseId": "sourceId"})
    merged = merged.merge(meta, on="sourceId", how="left")
    merged["lat"] = pd.to_numeric(merged["lat"], errors="coerce")
    merged["lon"] = pd.to_numeric(merged["lon"], errors="coerce")
    merged = merged.dropna(subset=["lat", "lon", "diff"])

    if merged.empty:
        return _comparison_empty_map(county=county, from_month=from_month, to_month=to_month, year1=year1, year2=year2)

    return _make_comparison_map(
        merged,
        county=county,
        from_month=from_month,
        to_month=to_month,
        year1=year1,
        year2=year2,
    )


# ======================================================================
# CLI (valgfritt)
# ======================================================================

def main() -> None:
    ap = argparse.ArgumentParser(description="Temperatur-kart (velg fylke).")
    ap.add_argument("--county", default="", help="Fylke, f.eks. 'Innlandet'")
    ap.add_argument("--temp", default="min", choices=["min", "max", "mean"])
    ap.add_argument("--period", default="last", choices=["last", "day", "month", "year", "next24h", "next48h", "next7d"])
    ap.add_argument("--date", default="", help="YYYY-MM-DD (for period=day)")
    ap.add_argument("--month", default="", help="YYYY-MM (for period=month)")
    ap.add_argument("--year", default="", help="YYYY (for period=year)")
    ap.add_argument("--top", default="100", help="topp N ved ALL")
    args = ap.parse_args()

    html = build_min_temp_map_html(
        county=args.county or None,
        temp=args.temp,  # type: ignore[arg-type]
        period=args.period,  # type: ignore[arg-type]
        date_str=args.date or None,
        month_str=args.month or None,
        year_str=args.year or None,
        top_n=int(args.top) if args.top.isdigit() else 100,
    )
    print(html[:700])


if __name__ == "__main__":
    main()
