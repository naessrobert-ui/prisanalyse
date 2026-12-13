#!/usr/bin/env python3
from __future__ import annotations

import argparse
from zoneinfo import ZoneInfo
from html import escape
import math
import os
import time
from dataclasses import dataclass
from datetime import date as _date
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Optional, Literal, Tuple

import pandas as pd
import requests
from dotenv import load_dotenv

import folium
from folium.plugins import HeatMap  # MarkerCluster fjernet

from ver_station_db import load_station_db, stations_in_bbox_swne_with
from sunshine_forecast import (
    fetch_sunshine_forecast,
    FORECAST_MODES,
    HEAT_CLIP_HOURS,
    TITLES as FORECAST_TITLES,
)

# --- .env loading -------------------------------------------------------
load_dotenv(dotenv_path=Path(__file__).with_name(".env"))
load_dotenv()

FROST_BASE = "https://frost.met.no"
DEFAULT_TIMEOUT = 20

# Aggregert solskinn fra Frost:
# sum(duration_of_sunshine P1D)  -> timer siste døgn / kalenderdøgn
# sum(duration_of_sunshine P1M)  -> timer så langt i måneden (eller månedlig)
# sum(duration_of_sunshine P1Y)  -> timer så langt i året (eller årlig)  (ofte ikke tilgjengelig)
ELEMENT_SUN_DAILY = "sum(duration_of_sunshine P1D)"
ELEMENT_SUN_MONTHLY = "sum(duration_of_sunshine P1M)"
ELEMENT_SUN_YEARLY = "sum(duration_of_sunshine P1Y)"

Mode = Literal["last24h", "day", "mtd", "ytd", "next24h", "next48h", "next7d"]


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
    """
    GET med retries (429/5xx).

    - 404 og 412 returneres som JSON (ErrorResponse) og håndteres høyere opp.
      412 brukes bl.a. når ingen tidsserie finnes for kombinasjonen parametere.
    """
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
    """
    Hent observasjoner i et intervall for mange stasjoner.
    Returnerer lang DF.

    Vi bruker ferdig aggregerte elementer (P1D, P1M, P1Y),
    og summerer kun selv der vi eksplisitt ønsker det (ytd med P1M).
    """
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
    df["qualityCode"] = pd.to_numeric(df["qualityCode"], errors="coerce")
    return df.dropna(subset=["referenceTime", "value"])


def aggregate_sun_per_station(df: pd.DataFrame, *, count_col: str) -> pd.DataFrame:
    """
    Velg siste tilgjengelige aggregat-verdi per stasjon i perioden.

    Verdien fra Frost for P1D / P1M / P1Y er allerede i **timer**,
    så sun_hours = value.
    """
    if df.empty:
        return df

    d = df.dropna(subset=["referenceTime", "value"]).copy()
    d["referenceTime"] = pd.to_datetime(d["referenceTime"], errors="coerce", utc=True)
    d["value"] = pd.to_numeric(d["value"], errors="coerce")
    d["qualityCode"] = pd.to_numeric(d.get("qualityCode"), errors="coerce")
    d = d.dropna(subset=["referenceTime", "value"])

    d = d.sort_values(["sourceId", "referenceTime"])

    grouped = (
        d.groupby("sourceId", as_index=False)
        .agg(
            referenceTime=("referenceTime", "last"),
            value=("value", "last"),
            qualityCode=("qualityCode", "min"),
            **{count_col: ("value", "size")},
        )
        .reset_index(drop=True)
    )

    grouped["unit"] = "hours"
    grouped["sun_hours"] = grouped["value"].astype(float)
    return grouped


def sum_monthly_to_period_per_station(df: pd.DataFrame) -> pd.DataFrame:
    """
    Summer månedsverdier (P1M) per stasjon i perioden.

    Brukes for 'ytd':
      - Hent P1M fra 1. januar til (dato + 1 dag)
      - Velg siste verdi per (stasjon, måned) og summer.
    """
    if df.empty:
        return df

    d = df.dropna(subset=["referenceTime", "value"]).copy()
    d["referenceTime"] = pd.to_datetime(d["referenceTime"], errors="coerce", utc=True)
    d["value"] = pd.to_numeric(d["value"], errors="coerce")
    d["qualityCode"] = pd.to_numeric(d.get("qualityCode"), errors="coerce")
    d = d.dropna(subset=["referenceTime", "value"])

    d["month"] = d["referenceTime"].dt.to_period("M").astype(str)
    d = d.sort_values(["sourceId", "referenceTime"])

    last_per_month = (
        d.groupby(["sourceId", "month"], as_index=False)
        .agg(
            referenceTime=("referenceTime", "last"),
            value=("value", "last"),
            qualityCode=("qualityCode", "min"),
        )
    )

    out = (
        last_per_month.groupby("sourceId", as_index=False)
        .agg(
            referenceTime=("referenceTime", "max"),
            value=("value", "sum"),
            qualityCode=("qualityCode", "min"),
            n_obs=("value", "size"),
        )
        .reset_index(drop=True)
    )
    out["unit"] = "hours"
    out["sun_hours"] = out["value"].astype(float)
    return out


# ======================================================================
# UI helpers
# ======================================================================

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
      Dette kan ta litt tid for store perioder.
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


def make_info_map(*, title: str, message: str, mode: str, date_str: str) -> str:
    m = folium.Map(location=[64.5, 11.0], zoom_start=5, tiles="OpenStreetMap")
    ui = f"""
    {_loading_overlay_js()}
    {_collapsible_panel_assets()}
    <div id="ctrlPanel" style="
      position: fixed; top: 12px; right: 12px; z-index: 9999;
      background: rgba(255,255,255,.95); padding: 10px 12px;
      border-radius: 12px; box-shadow: 0 10px 30px rgba(15,23,42,.18);
      font-family: system-ui, -apple-system, 'Segoe UI', sans-serif;
      max-width: 420px;
    ">
      <div class="ctrl-panel-header">
        <div style="font-weight:900;">{title}</div>
        <button id="ctrlPanelToggle" type="button" class="ctrl-panel-toggle" aria-label="Skjul filtre">▴</button>
      </div>
      <div class="ctrl-panel-body">
      <div style="font-size:13px; color:#334155; margin: 8px 0 10px;">{message}</div>
      <button id="refreshBtn" style="
        padding:8px 12px; border:none; border-radius:999px;
        background:#0f172a; color:white; cursor:pointer;
      ">Oppdater</button>
      </div>
    </div>

    <script>
      document.getElementById('refreshBtn').addEventListener('click', function() {{
        const qs = new URLSearchParams();
        qs.set('mode', '{mode}');
        if ('{date_str}') qs.set('date', '{date_str}');
        if (window.showLoading) window.showLoading();
        window.location.href = '/ver/solskinn-kart?' + qs.toString();
      }});
    </script>
    """
    folium.Element(ui).add_to(m.get_root().html)
    return m.get_root().render()


# ======================================================================
# Kart med data
# ======================================================================

def make_map(
    df: pd.DataFrame,
    *,
    title: str,
    out_html: Optional[str] = None,
    cluster: bool = False,  # default endret: ingen clustering
    heatmap_show: bool = True,
    heat_radius: int = 25,
    heat_blur: int = 18,
    heat_clip_hours: float = 12.0,
    top_n: int = 10,
    mode: str = "last24h",
    date_str: str = "",
) -> str:
    if df.empty:
        raise RuntimeError("Ingen data å plotte (df er tom).")

    d = df.dropna(subset=["lat", "lon", "sun_hours"]).copy()
    d["lat"] = pd.to_numeric(d["lat"], errors="coerce")
    d["lon"] = pd.to_numeric(d["lon"], errors="coerce")
    d["sun_hours"] = pd.to_numeric(d["sun_hours"], errors="coerce")
    d["qualityCode"] = pd.to_numeric(d.get("qualityCode"), errors="coerce")
    d = d.dropna(subset=["lat", "lon", "sun_hours"])

    if d.empty:
        raise RuntimeError("Har data, men ingen rader med både koordinater og verdi.")

    d = d[(d["sun_hours"] >= 0) & (d["sun_hours"] < math.inf)].sort_values(
        "sun_hours", ascending=False, kind="stable"
    )
    if d.empty:
        return make_info_map(title=title, message="Ingen gyldige soltimer.", mode=mode, date_str=date_str)

    peak = float(d["sun_hours"].max())
    rows = []

    def format_hours(h):
        return f"{h:,.2f}".replace(",", " ").replace(".", ",").rstrip("0").rstrip(",")

    center_lat = float(d["lat"].mean())
    center_lon = float(d["lon"].mean())
    m = folium.Map(location=[center_lat, center_lon], zoom_start=5, zoom_snap=0.25, tiles="OpenStreetMap")

    bounds = [[float(d["lat"].min()), float(d["lon"].min())],
              [float(d["lat"].max()), float(d["lon"].max())]]
    m.fit_bounds(bounds, padding=(30, 30), max_zoom=10)

    if peak:
        heat_data = [[float(lat), float(lon), float(h) / peak]
                     for lat, lon, h in zip(d["lat"], d["lon"], d["sun_hours"]) if h > 0]
        heat_layer = folium.FeatureGroup(name="Varmekart", show=heatmap_show)
        HeatMap(heat_data, radius=heat_radius, blur=heat_blur, min_opacity=0.2, max_zoom=10).add_to(heat_layer)
        heat_layer.add_to(m)

    points_layer = folium.FeatureGroup(name="Stasjoner", show=True)
    points_layer.add_to(m)

    layer_for_markers = points_layer

    markers = []

    for rank, (_, r) in enumerate(d.iterrows(), 1):
        hours = float(r["sun_hours"])
        name = (r.get("name") or r.get("shortName") or r["sourceId"])
        t = r.get("referenceTime")
        t_str = pd.to_datetime(t).strftime("%Y-%m-%d %H:%M UTC") if pd.notna(t) else "ukjent tid"

        qc = r.get("qualityCode")
        qc_str = f"{int(qc)}" if pd.notna(qc) else "ukjent"

        sid = escape(str(r["sourceId"]))
        label = escape(str(name))
        value = format_hours(hours)
        html = f"<b>{label}</b> · {sid}<br>{value} soltimer<br>Tid: {t_str}<br>Kvalitet: {qc_str}"
        html = html.replace(chr(96), "&#96;").replace("$", "&#36;")

        # Draw large circles first. A hollow ring denotes a measured zero.
        fraction = hours / peak if peak else 0
        yellow = f"#ff{round(248 - 18 * fraction):02x}{round(218 * (1 - fraction**3)):02x}"
        marker = folium.CircleMarker(
            location=[float(r["lat"]), float(r["lon"])],
            radius=20 * math.sqrt(fraction) if hours else 4,
            color="#92400e" if hours else "#475569", weight=1.5,
            fill=True, fill_color=yellow if hours else "#fff",
            fill_opacity=0.97 if hours else 0.95,
            tooltip=folium.Tooltip(html, sticky=True),
            popup=folium.Popup(html, max_width=360),
        ).add_to(layer_for_markers)
        markers.append(marker.get_name())
        rows.append(f"""
          <tr><td>{rank}</td><td>
            <button type="button" title="{sid}" data-index="{rank-1}">
              {label}<span class="track"><i style="width:{100*fraction:.4f}%"></i></span>
            </button>
          </td><td>{value}</td></tr>""")

    folium.LayerControl().add_to(m)
    more = (f'<button id="more" type="button" aria-expanded="false">Vis alle {len(rows)} stasjoner</button>'
            if len(rows) > top_n else "")
    panel = """
    <style>
      body {display:grid;grid-template-columns:minmax(0,1fr) 342px;grid-template-rows:100%;
            background:white;color:#142d45;font:14px system-ui,sans-serif;margin:0}
      .folium-map {position:relative!important;width:100%!important;height:100%!important;grid-area:1/1;min-width:0;min-height:0}
      aside {grid-area:1/2;display:flex;flex-direction:column;padding:18px;gap:10px;min-height:0}
      .sun-numbers {position:absolute;inset:0;pointer-events:none;z-index:550;overflow:hidden}
      .sun-numbers span {position:absolute;transform:translate(-50%,-50%);color:#251e00;font:700 12px/17px system-ui;z-index:1}
      .sun-numbers .outside {background:#fffffff2;padding:0 3px;border-radius:4px;box-shadow:0 1px 3px #0002}
      .sun-numbers i {position:absolute;transform-origin:left;height:1px;background:#635827}
      aside header {display:flex;align-items:center;justify-content:space-between}
      aside strong {font-size:19px}
      aside p {margin:0;color:#52647a;font-size:13px;line-height:1.45}
      aside button {border:0;background:#eef4fa;border-radius:8px;padding:8px;color:#174d80;
                    font:600 13px system-ui;cursor:pointer}
      .ranking {overflow:auto;min-height:0;flex:1}
      aside table {width:100%;border-collapse:collapse;font:13px system-ui;font-variant-numeric:tabular-nums}
      aside th {position:sticky;top:0;background:white;color:#506780;text-align:left;padding:6px 0}
      aside td {border-top:1px solid #edf0f5;color:#607286}
      aside td:last-child,aside th:last-child {text-align:right;white-space:nowrap;font-weight:700;color:#142d45}
      aside td button {text-align:left;width:100%;background:transparent;padding:8px;overflow-wrap:anywhere}
      aside tr:hover,aside tr.active,aside button:hover {background:#fff5da}
      .track,.track i {display:block;height:6px;background:#edf1f5;border-radius:4px;margin-top:5px}
      .track i {background:#efa311;margin:0}
      @media(max-width:760px){
        body {grid-template-columns:100%;grid-template-rows:54% 46%}
        aside {grid-area:2/1;padding:10px 14px;gap:5px}
      }
    </style>
    """ + f"""
    <aside>
      <header><strong>Flest soltimer</strong><button type="button" id="reset">Vis hele kartet</button></header>
      {f'<b>{title}</b>' if mode == 'last24h' else ''}
      <label><input type="checkbox" id="numbers" checked> Vis timer på kartet</label>
      <p>Større og gulere sirkler betyr flere soltimer. Hvit ring betyr null. Tall fra 100 t er avrundet på kartet.</p>
      <div class="ranking">
        <table aria-label="Stasjoner etter antall soltimer">
          <thead><tr><th>#</th><th>Stasjon</th><th>Timer</th></tr></thead>
          <tbody>{''.join(rows)}</tbody>
        </table>
      </div>
      {more}
    </aside>"""
    folium.Element(panel).add_to(m.get_root().html)

    # Folium creates the map and markers after the body HTML.
    js = f"""
    window.addEventListener('load', function() {{
      const map = {m.get_name()};
      const markers = [{','.join(markers)}];
      const buttons = Array.from(document.querySelectorAll('aside [data-index]'));
      const more = document.getElementById('more');
      const numbers = L.DomUtil.create('div','sun-numbers',map.getContainer());
      const toggle = document.getElementById('numbers');
      function placeNumbers() {{
        numbers.replaceChildren();
        if (!toggle.checked || !map.hasLayer({points_layer.get_name()})) return;
        const size = map.getSize();
        const occupied = [];
        const positions = markers.map(m=>map.latLngToContainerPoint(m.getLatLng()));
        positions.forEach(({{x,y}},i)=>{{
          if(x<0||x>size.x||y<0||y>size.y)return;
          const value=buttons[i].closest('tr').lastElementChild.textContent;
          const text=parseFloat(value.replace(/\\s/g,'').replace(',','.'))>=100
            ? Math.round(Number(value.replace(/\\s/g,'').replace(',','.'))).toString() : value;
          const w=4+text.length*3.6, r=markers[i].getRadius();
          const offsets=r>=w-2?[[0,0]]:[];
          for (const d of [r+4,r+22,r+40]) {{
            offsets.push([w+d,0],[-w-d,0],[0,-10-d],[0,10+d],[w+d,-14],[-w-d,14],[-w-d,-14],[w+d,14]);
          }}
          const offset=offsets.find(([a,b])=>{{
            const cx=x+a,cy=y+b;
            return cx>=w && cx<=size.x-w && cy>=10 && cy<size.y-16 &&
              !occupied.some(p=>Math.abs(cx-p.x)<p.w+w && Math.abs(cy-p.y)<21) &&
              (!(a||b)||!positions.some(p=>Math.abs(cx-p.x)<w+2 && Math.abs(cy-p.y)<11));
          }});
          if(!offset)return;
          const [a,b]=offset;
          occupied.push({{x:x+a,y:y+b,w}});
          if(a||b){{
            const line=L.DomUtil.create('i','',numbers);
            line.style.cssText='left:'+x+'px;top:'+y+'px;width:'+Math.hypot(a,b)+'px;transform:rotate('+Math.atan2(b,a)+'rad)';
          }}
          const tag=L.DomUtil.create('span',a||b?'outside':'',numbers);
          tag.style.left=x+a+'px';tag.style.top=y+b+'px';tag.textContent=text;
        }});
      }}
      toggle.onchange=placeNumbers;
      map.on('movestart zoomstart',()=>numbers.replaceChildren());
      map.on('moveend zoomend resize overlayadd overlayremove',placeNumbers);
      placeNumbers();
      function expand(all) {{
        if (!more) return;
        buttons.slice({int(top_n)}).forEach(b => b.closest('tr').hidden = !all);
        more.setAttribute('aria-expanded', String(all));
        more.textContent = all ? 'Vis topp {int(top_n)}' : 'Vis alle {len(rows)} stasjoner';
      }}
      expand(false);
      if (more) more.onclick = () => expand(more.getAttribute('aria-expanded') !== 'true');
      buttons.forEach((button, i) => {{
        const marker = markers[i];
        button.onclick = () => {{
          if (!map.hasLayer({points_layer.get_name()})) map.addLayer({points_layer.get_name()});
          map.setView(marker.getLatLng(), Math.max(map.getZoom(), 10), {{animate:false}});
          marker.bringToFront().openPopup();
        }};
        marker.on('popupopen', () => {{
          if (i >= {int(top_n)}) expand(true);
          const row = button.closest('tr');
          row.classList.add('active');
          const list = document.querySelector('.ranking');
          list.scrollTop += row.getBoundingClientRect().top - list.getBoundingClientRect().top - 34;
        }});
        marker.on('popupclose', () => button.closest('tr').classList.remove('active'));
      }});
      document.getElementById('reset').onclick = () => {{
        map.closePopup();
        map.fitBounds({bounds}, {{padding:[30,30],maxZoom:10}});
      }};
    }});
    """
    folium.Element(js).add_to(m.get_root().script)

    html_str = m.get_root().render()
    if out_html:
        m.save(out_html)
    return html_str


# ======================================================================
# Hoved: bygg HTML for solskinn (parquet som kildeliste)
# ======================================================================

def _parse_bbox_swne(bbox: str) -> Tuple[float, float, float, float]:
    # forventer "south,west,north,east"
    parts = [p.strip() for p in bbox.split(",")]
    if len(parts) != 4:
        raise ValueError("bbox må være 'south,west,north,east'")
    s, w, n, e = map(float, parts)
    return (s, w, n, e)


def build_sunshine_map_html(
    date_str: Optional[str] = None,
    *,
    mode: Mode = "day",
    bbox: Optional[str] = None,   # hvis satt: begrens stasjoner til bbox
    z: Optional[str] = None,      # ignoreres (bakoverkompatibilitet)
    clat: Optional[str] = None,   # ignoreres
    clon: Optional[str] = None,   # ignoreres
    timeout: int = DEFAULT_TIMEOUT,
    batch_size: int = 80,
    limit: int = 1000,
    qualities: str = "0,1,2,3,4",
    cluster: bool = False,        # default endret: ingen clustering
    show_heatmap: bool = True,
    heat_radius: int = 25,
    heat_blur: int = 18,
    heat_clip_hours: float = 12.0,
) -> str:
    _ = (z, clat, clon)  # eksplisitt: ikke i bruk

    # ------------------------------------------------------------------
    # PROGNOSE-MODI: next24h / next48h / next7d  — bruker YR, ikke Frost
    # ------------------------------------------------------------------
    if mode in FORECAST_MODES:
        title = FORECAST_TITLES[mode]
        heat_clip = HEAT_CLIP_HOURS[mode]

        if bbox:
            bbox_swne = _parse_bbox_swne(bbox)
            st = stations_in_bbox_swne_with(bbox_swne, require_sun=True)
        else:
            st = load_station_db()
            if not st.empty:
                st = st[st["has_sun"] == True].copy()

        if st.empty:
            return make_info_map(
                title="Ingen solskinn-stasjoner",
                message="Fant ingen stasjoner med has_sun=True i stasjonsdatabasen.",
                mode=str(mode),
                date_str="",
            )

        st = st.dropna(subset=["baseId", "lat", "lon"]).copy()
        merged = fetch_sunshine_forecast(st, mode=mode, timeout=timeout)

        if merged.empty:
            return make_info_map(
                title="Ingen prognosedata",
                message="Klarte ikke hente YR-prognose for noen stasjon. Sjekk User-Agent i sunshine_forecast.py.",
                mode=str(mode),
                date_str="",
            )

        return make_map(
            merged,
            title=title,
            out_html=None,
            cluster=cluster,
            heatmap_show=show_heatmap,
            heat_radius=heat_radius,
            heat_blur=heat_blur,
            heat_clip_hours=heat_clip,
            top_n=10,
            mode=str(mode),
            date_str="",
        )

    # ------------------------------------------------------------------
    # FROST-OBSERVASJONER (eksisterende logikk uendret herfra)
    # ------------------------------------------------------------------

    day_str = date_str or _date.today().isoformat()
    auth = _env_auth()

    # Forenklet parsing:
    # - Normalt forventer vi YYYY-MM-DD
    # - For ytd kan vi også få YYYY (tolkes som 31.12 samme år)
    if mode == "ytd" and day_str.isdigit() and len(day_str) == 4:
        year = int(day_str)
        day = _date(year, 12, 31)
    else:
        day = datetime.strptime(day_str, "%Y-%m-%d").date()

    # Velg element for observasjoner + referencetime per modus
    if mode == "last24h":
        elements_obs = ELEMENT_SUN_DAILY
        # P1D is a daily total. Today's provisional zero is not a rolling 24h measurement.
        end = datetime.now(ZoneInfo("Europe/Oslo")).date()
        day = end - timedelta(days=1)
        referencetime = f"{day.isoformat()}/{end.isoformat()}"
        title = f"I går · {day:%d.%m.%Y}"
        sum_count_col = "n_obs"

    elif mode == "day":
        elements_obs = ELEMENT_SUN_DAILY
        start = day
        end = day + timedelta(days=1)
        referencetime = f"{start.isoformat()}/{end.isoformat()}"
        title = f"Solskinn kalenderdøgn {day.isoformat()}"
        sum_count_col = "n_obs"

    elif mode == "mtd":
        # Viktig: slutt er eksklusiv => "til og med day" = day + 1
        elements_obs = ELEMENT_SUN_MONTHLY
        start = _date(day.year, day.month, 1)
        end = day + timedelta(days=1)
        referencetime = f"{start.isoformat()}/{end.isoformat()}"
        title = f"Solskinn hittil i måneden ({start.isoformat()} → {day.isoformat()})"
        sum_count_col = "n_obs"

    elif mode == "ytd":
        # NY LOGIKK: Hent månedsverdier fra 1. januar til og med valgt dato (day+1),
        # og summer månedene per stasjon.
        elements_obs = ELEMENT_SUN_MONTHLY
        start = _date(day.year, 1, 1)
        end = day + timedelta(days=1)  # "til og med day"
        referencetime = f"{start.isoformat()}/{end.isoformat()}"
        title = f"Solskinn hittil i året {day.year} ({start.isoformat()} → {day.isoformat()})"
        sum_count_col = "n_obs"

    else:
        raise ValueError(f"Ukjent mode: {mode}")

    # --- Stasjoner fra parquet ------------------------------------------------
    if bbox:
        bbox_swne = _parse_bbox_swne(bbox)
        st = stations_in_bbox_swne_with(bbox_swne, require_sun=True)
    else:
        st = load_station_db()
        if not st.empty:
            st = st[st["has_sun"] == True].copy()

    if st.empty:
        return make_info_map(
            title="Ingen solskinn-stasjoner",
            message="Fant ingen stasjoner med has_sun=True i stasjonsdatabasen.",
            mode=str(mode),
            date_str=day_str if mode != "last24h" else "",
        )

    st = st.dropna(subset=["baseId", "lat", "lon"]).copy()
    sources = st["baseId"].astype(str).tolist()
    src_meta = st[["baseId", "name", "shortName", "lat", "lon"]].copy()

    # --- Observasjoner --------------------------------------------------------
    with requests.Session() as sess:
        obs = fetch_observations_interval(
            sess,
            auth=auth,
            sources=sources,
            referencetime=referencetime,
            elements=elements_obs,
            timeout=timeout,
            batch_size=batch_size,
            limit=limit,
            qualities=qualities,
        )

    if mode in ("last24h", "day") and not obs.empty:
        obs = obs.loc[obs["referenceTime"].dt.date == day].copy()
    if obs.empty:
        return make_info_map(
            title="Ingen data i perioden",
            message="Stasjoner finnes (has_sun=True), men ingen observasjoner ble returnert for perioden.",
            mode=str(mode),
            date_str=day_str if mode != "last24h" else "",
        )

    # --- Aggregering ----------------------------------------------------------
    if mode == "ytd":
        out = sum_monthly_to_period_per_station(obs)
    else:
        out = aggregate_sun_per_station(obs, count_col=sum_count_col)

    # Join mot parquet-metadata
    out["baseId"] = out["sourceId"].astype(str).map(base_source_id)
    merged = out.merge(src_meta, on="baseId", how="left").drop(columns=["baseId"])
    merged = merged.dropna(subset=["lat", "lon", "sun_hours"])

    if merged.empty:
        return make_info_map(
            title="Ingen plottbare punkter",
            message="Data finnes, men mangler koordinater/verdi for plotting.",
            mode=str(mode),
            date_str=day_str if mode != "last24h" else "",
        )


    return make_map(
        merged,
        title=title,
        out_html=None,
        cluster=cluster,
        heatmap_show=show_heatmap,
        heat_radius=heat_radius,
        heat_blur=heat_blur,
        heat_clip_hours=heat_clip_hours,
        top_n=10,
        mode=str(mode),
        date_str=day_str if mode != "last24h" else "",
    )


# ======================================================================
# CLI (valgfritt)
# ======================================================================

def main() -> None:
    ap = argparse.ArgumentParser(description="Solskinn-kart (stasjonsliste fra parquet).")
    ap.add_argument("--mode", default="last24h", choices=["last24h", "day", "mtd", "ytd"])
    ap.add_argument("--date", default=_date.today().isoformat())
    ap.add_argument("--bbox", default="", help="Valgfritt: 'south,west,north,east'")
    args = ap.parse_args()

    html = build_sunshine_map_html(
        date_str=args.date,
        mode=args.mode,  # type: ignore[arg-type]
        bbox=args.bbox or None,
        show_heatmap=True,
        cluster=False,
    )
    print(html[:800])


if __name__ == "__main__":
    main()
