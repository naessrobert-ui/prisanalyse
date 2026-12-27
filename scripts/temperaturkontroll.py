"""Conservative extra quality control for temperature *record lists*.

Frost's daily/monthly aggregates can preserve a sensor spike. Use the same
station's nearby observations, not a blanket cutoff for real Arctic cold.
Raw Frost observations are never modified. Suspect aggregates are omitted;
month/year rankings fall back on the remaining days/months.

Frost docs: for subdaily observations referenceTime is the actual observation
time; P1D extrema normally end at referenceTime + PT18H.
https://frost.met.no/dataclarifications.html
https://frost.met.no/concepts2.html
"""
from __future__ import annotations
from collections import defaultdict
from calendar import monthrange
from datetime import datetime, timedelta, timezone
import logging
import math
import re
import time

log = logging.getLogger(__name__)
DAY_ELEMENTS = ["min(air_temperature P1D)", "max(air_temperature P1D)",
                "mean(air_temperature P1D)"]
HOUR_ELEMENTS = ["air_temperature", "min(air_temperature PT1H)",
                 "max(air_temperature PT1H)"]
JUMP = 15.0
SIMILAR = 3.0
MAX_GAP = timedelta(hours=2)
CACHE_TTL = 6 * 3600
_cache = {}  # Only cache decisive evidence, not missing/failed data.


def _date(t):
    return datetime.fromisoformat(str(t).replace("Z", "+00:00")).astimezone(timezone.utc)


def _end(row):
    t = _date(row["t"])
    offset = row.get("offset")
    # Frost's standard temperature extremes use PT18H. Honor explicit offset.
    m = re.fullmatch(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", str(offset or "PT18H"))
    if m:
        h, minute, sec = (int(x or 0) for x in m.groups())
        return t + timedelta(hours=h, minutes=minute, seconds=sec)
    return t + timedelta(hours=18)


def _interval(start, end):
    return f"{start.strftime('%Y-%m-%dT%H:%M:%SZ')}/{end.strftime('%Y-%m-%dT%H:%M:%SZ')}"


def _road(meta, sid):
    return bool(re.match(r"^(?:FV|RV|EV|E)\s*\d", str(meta.get(sid, {}).get("sted", "")).strip(), re.I))


def _kind(row):
    return {"min(air_temperature P1D)": "min", "max(air_temperature P1D)": "max",
            "mean(air_temperature P1D)": "mean",
            "min(air_temperature P1M)": "min", "max(air_temperature P1M)": "max"}.get(row.get("el"))


def _departure(v, other, kind):
    """Positive if v is an extreme relative to another value."""
    if other is None:
        return -math.inf
    return other - v if kind == "min" else v - other


def _strong(row, key, dailies):
    sid, day, kind = key
    v = row["v"]
    return (_departure(v, dailies.get((sid, day, "mean")), kind) >= 20
            and all(_departure(v, dailies.get((sid, day + timedelta(days=k), kind)), kind) >= JUMP
                    for k in (-1, 1)))


def _candidates(rows, meta, dayfn):
    dailies = {}
    for row in rows:
        kind = _kind(row)
        if kind and "P1D)" in row["el"]:
            dailies[(row["id"], dayfn(row["t"]), kind)] = row["v"]
    candidates = {}
    for i, row in enumerate(rows):
        kind = _kind(row)
        if kind not in ("min", "max") or "P1D)" not in row["el"]:
            continue
        sid, day, v = row["id"], dayfn(row["t"]), row["v"]
        if not -55 <= v <= 40:
            continue  # existing broad filter handles this
        road = _road(meta, sid)
        contrast = _strong(row, (sid, day, kind), dailies)
        # Road-station extremes are checked even without neighboring days.
        # Never reject a value merely for reaching this threshold.
        extreme = road and (v <= -30 if kind == "min" else v >= 32)
        if contrast or extreme:
            candidates[i] = (kind, contrast, road)
    return candidates


def _series(rows, candidate, el):
    """One observation per timestamp; conflicting duplicates are not evidence."""
    values = defaultdict(set)
    for r in rows:
        if r.get("el") != el or r.get("id") != candidate["id"]:
            continue
        if candidate.get("source") and r.get("source") and candidate["source"] != r["source"]:
            continue
        try:
            v, t = float(r["v"]), _date(r["t"])
            if math.isfinite(v) and -55 <= v <= 40:
                values[t].add(v)
        except (ValueError, TypeError, KeyError):
            pass
    return sorted((t, next(iter(v))) for t, v in values.items() if len(v) == 1)


def _hour_verdict(candidate, hourly, kind, contrast, road):
    """True=isolated/contradicted extreme, False=corroborated, None=unknown."""
    end = _end(candidate)
    start = end - timedelta(days=1)
    v = candidate["v"]
    hour_el = ("min" if kind == "min" else "max") + "(air_temperature PT1H)"
    series = [_series(hourly, candidate, el) for el in (hour_el, "air_temperature")]
    # At least two nearby readings within 3 °C support a real cold/warm episode.
    # This includes hourly extrema as well as instant values; never use both
    # elements for the same timestamp as two independent observations.
    for arr in series:
        close_ts = [t for t, q in arr if start <= t <= end and _departure(v, q, kind) <= SIMILAR]
        # An hourly minimum and an instantaneous observation may describe the
        # same spike; require separate readings in the SAME series.
        if len(close_ts) >= 2 and close_ts[-1]-close_ts[0]>=timedelta(minutes=30):
            return False
    for arr in series:
        for i, (t, q) in enumerate(arr):
            if not start <= t <= end or abs(q - v) > 1.0:
                continue
            if i == 0 or i == len(arr) - 1:
                continue
            before, after = arr[i-1], arr[i+1]
            # Both sides must be close in time and much warmer/colder;
            # allow ordinary fronts and genuine rapid changes to survive.
            if (t-before[0] <= MAX_GAP and after[0]-t <= MAX_GAP
                and _departure(q, before[1], kind) >= JUMP
                and _departure(q, after[1], kind) >= JUMP
                and abs(before[1]-after[1]) <= 8):
                return True
    # Complete hourly MIN/MAX are stronger evidence than sparse instantaneous
    # temperatures: they cover the whole 24-hour observation window.
    exact = {t.replace(minute=0, second=0, microsecond=0) for t, q in series[0]
             if start < t <= end}
    expected = {(start+timedelta(hours=h)).replace(minute=0, second=0, microsecond=0)
                for h in range(1,25)}
    in_window = [q for t,q in series[0] if start < t <= end]
    if expected <= exact and in_window and all(_departure(v, q, kind)>=JUMP for q in in_window):
        return True
    # For road stations: strong independent daily context AND well-spread
    # instantaneous observations that are all far away from the claimed extreme.
    raw = [(t,q) for t,q in series[1] if start <= t <= end]
    slots = {t.replace(minute=0,second=0,microsecond=0) for t,q in raw}
    if (road and contrast and len(slots)>=18 and raw
        and raw[-1][0]-raw[0][0] >= timedelta(hours=20)
        and all(_departure(v,q,kind)>=JUMP for t,q in raw)):
        return True
    return None


def filter_daily(rows, meta, fetch, dayfn):
    rows = list(rows)
    candidates = _candidates(rows, meta, dayfn)
    if not candidates:
        return rows
    now = time.monotonic()
    for k, (ts, _) in list(_cache.items()):
        if now-ts > CACHE_TTL:
            _cache.pop(k, None)
    bad = set()
    groups = defaultdict(list)
    for idx, (kind, contrast, road) in candidates.items():
        row = rows[idx]
        key = (row["id"], row.get("source"), row["t"], row.get("offset"), kind, row["v"])
        cached = _cache.get(key)
        if cached is not None:
            if cached[1]:
                bad.add(idx)
            continue
        groups[_date(row["t"]).date()].append((idx, kind, contrast, road, key))
    for day, entries in sorted(groups.items()):
        # Only suspect stations/dates, and batch by date. Fetch an extra margin
        # to see readings before/after a spike even across the day boundary.
        since = min(_end(rows[i]) for i, *_ in entries)-timedelta(days=1,hours=3)
        until = max(_end(rows[i]) for i, *_ in entries)+timedelta(hours=3)
        try:
            hourly = fetch(sorted({rows[i]["id"] for i,*_ in entries}), HOUR_ELEMENTS,
                           _interval(since, until))
        except Exception:
            log.warning("Temperaturkontroll: timegrunnlag mangler %s", day)
            continue
        # A missing/failed Frost request is not proof of bad data.
        for i, kind, contrast, road, key in entries:
            verdict = _hour_verdict(rows[i], hourly, kind, contrast, road)
            if verdict is not None:
                _cache[key] = (now, verdict)
            if verdict is True:
                bad.add(i)
                log.warning("Temperaturkontroll: utelater %s %s %s %.1f °C (sprang/timegrunnlag)",
                            rows[i]["id"], day, kind, rows[i]["v"])
    return [r for i,r in enumerate(rows) if i not in bad]


def filter_monthly(rows, meta, fetch, dayfn):
    """Recheck historical road-station monthly extreme values against days.

    If an offending day is confirmed, rebuild that month's extreme only when
    daily coverage is sufficient; otherwise omit the suspect monthly record.
    Never change other columns or turn missing values into zeros.
    """
    rows = list(rows)
    groups = defaultdict(list)
    for i, r in enumerate(rows):
        kind = _kind(r)
        if kind not in ("min","max") or "P1M)" not in r["el"] or not _road(meta,r["id"]):
            continue
        v = r["v"]
        if (v <= -35 if kind == "min" else v >= 35):
            groups[str(r["t"])[:7]].append((i,kind))
    remove, replace = set(), {}
    for month, entries in sorted(groups.items()):
        first = datetime.fromisoformat(month+"-01").replace(tzinfo=timezone.utc)
        days = monthrange(first.year, first.month)[1]
        end = first+timedelta(days=days)
        try:
            raw = fetch(sorted({rows[i]["id"] for i,_ in entries}), DAY_ELEMENTS,
                        _interval(first-timedelta(days=1),end+timedelta(days=1)))
        except Exception:
            continue
        checked = filter_daily(raw,meta,fetch,dayfn)
        kept = {id(r) for r in checked}
        for i, kind in entries:
            r = rows[i]
            series = [d for d in raw if _kind(d)==kind and d["id"]==r["id"]
                      and str(dayfn(d["t"]))[:7]==month and -55<=d["v"]<=40]
            rejected = [d for d in series if id(d) not in kept and abs(d["v"]-r["v"])<=1.0]
            if not rejected:
                continue
            good = [d for d in series if id(d) in kept]
            if len({dayfn(d["t"]) for d in series})>=math.ceil(days*0.8) and good:
                v = (min if kind=="min" else max)(d["v"] for d in good)
                replace[i] = {**r,"v":v}
            else:
                remove.add(i)
            log.warning("Temperaturkontroll: korrigerer månedsrekord %s %s %s %.1f",r["id"],month,kind,r["v"])
    return [replace.get(i,r) for i,r in enumerate(rows) if i not in remove]
