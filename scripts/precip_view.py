"""Small, per-county precipitation responses for the interactive map."""
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache

import json
import pandas as pd
import requests

import precip_map as pm
from ver_station_db import stations_in_county, load_station_db
from scripts import precip_quality as qc


@lru_cache(maxsize=30)
def stations(county, day):
    return stations_in_county(county).drop_duplicates("baseId")


def observed(meta, start, end, hourly=False):
    with requests.Session() as session:
        obs = pm.fetch_observations_interval(
            session, auth=pm._env_auth(), sources=meta["baseId"].astype(str).tolist(),
            referencetime=f"{start.isoformat()}/{end.isoformat()}",
            elements=pm.ELEMENT_PRECIP_HOURLY if hourly else pm.ELEMENT_PRECIP_DAY,
            timeout=15, batch_size=80, limit=10000, qualities="0,1,2,3,4",
        )
    if obs.empty:
        return obs
    obs = obs.loc[obs.value >= 0].copy()
    obs["baseId"] = obs.sourceId.str.split(":").str[0]
    obs["period"] = obs.referenceTime.dt.floor("h" if hourly else "D")
    lo, hi = pd.to_datetime([start, end], utc=True)
    obs = obs.loc[(obs.period >= lo) & (obs.period < hi)]
    return obs.sort_values(["qualityCode", "sourceId"]).drop_duplicates(["baseId", "period"])


def _series(obs):
    data = {}
    for sid, when, value in obs[["baseId", "period", "value"]].itertuples(index=False, name=None):
        data.setdefault(sid, {})[when] = value
    return data


def _positions(frame):
    return {row.baseId: (row.lat, row.lon) for row in frame.itertuples()}


def _screen(obs, meta, start, end, hourly):
    # Frost 4 = uncertain and not corrected. A missing hour is handled separately.
    flagged = set(obs.loc[obs.qualityCode >= 4, "baseId"])
    notes = {sid: "Frost har merket minst én delmåling som usikker." for sid in flagged}
    series = _series(obs.loc[~obs.baseId.isin(flagged)])
    targets = [sid for sid, values in series.items() if qc.candidate(values, hourly)]
    if not targets:
        return notes

    positions = _positions(meta)
    # A border must not decide whether an extreme is published. Fetch only
    # nearby external stations, in batches, and never return them in this county.
    db = load_station_db()
    if not db.empty:
        external = db.loc[~db.baseId.isin(meta.baseId) & db.county.str.casefold().isin(
            [c.casefold() for c in pm.NORWAY_COUNTIES])].dropna(subset=["lat", "lon"])
        points = _positions(external)
        extra = set()
        for sid in targets:
            if sid in positions:
                # Include road stations even if has_precip only tracks daily totals.
                extra.update(qc.nearby(sid, {sid: positions[sid], **points})[:24])
        if extra:
            try:
                neighbours = observed(external.loc[external.baseId.isin(extra)], start, end, hourly)
                if not neighbours.empty:
                    bad = neighbours.loc[neighbours.qualityCode >= 4, "baseId"]
                    more = _series(neighbours.loc[~neighbours.baseId.isin(bad)])
                    series.update(more)
                    positions.update({sid: points[sid] for sid in more})
            except (requests.RequestException, RuntimeError):
                pm.logger.warning("Kunne ikke hente nabomålinger over fylkesgrensen", exc_info=True)
    notes.update(qc.assess(series, positions, hourly, targets))
    return notes


@lru_cache(maxsize=180)
def county_data(county, mode, day, slot):
    meta = stations(county, date.today())
    if meta.empty:
        return []
    if mode in pm.FORECAST_MODES:
        frame = pd.DataFrame()
        if pm._load_station_metric is not None:
            try:
                frame = pm._load_station_metric("precip_sum", mode, counties=[county])
            except (OSError, ValueError, KeyError):
                pm.logger.exception("Forecast cache unavailable")
        if frame.empty:
            frame = pm.fetch_precip_forecast(meta, mode=mode, timeout=15)
        if frame.empty:
            return []
        frame = frame.copy()
        frame["baseId"] = frame.sourceId.astype(str).str.split(":").str[0]
    else:
        hourly = mode == "last24h"
        if hourly:
            # Frost hourly sums are referenced at the end of each hour.
            end = datetime.fromtimestamp(slot * 900, timezone.utc).replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
            start = end - timedelta(hours=24)
        else:
            start = day if mode == "day" else day.replace(day=1, month=1 if mode == "ytd" else day.month)
            end = day + timedelta(days=1)
        obs = observed(meta, start, end, hourly)
        if obs.empty:
            return []
        if not hourly:
            obs["wet"] = (obs.value >= pm.WET_DAY_THRESHOLD_MM).astype(int)
        frame = obs.groupby("baseId", as_index=False).agg(
            value=("value", "sum"), count=("period", "size"), referenceTime=("referenceTime", "max"),
            **({} if hourly else {"wet_days": ("wet", "sum")})
        ).merge(meta, on="baseId")
        frame["expected"] = 24 if hourly else (end - start).days
        notes = _screen(obs, meta, start, end, hourly)
        frame["quality_note"] = frame.baseId.map(notes)
    frame = frame.dropna(subset=["lat", "lon", "value"]).drop_duplicates("baseId")
    fields = ["baseId", "name", "lat", "lon", "value", "referenceTime", "wet_days",
              "count", "expected", "quality_note", "value_min", "value_max"]
    return json.loads(
        frame[[c for c in fields if c in frame]].to_json(orient="records", date_format="iso", double_precision=5)
    )
