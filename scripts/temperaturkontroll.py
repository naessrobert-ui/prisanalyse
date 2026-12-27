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


def _warm_threshold(month):
    """Screen warm road-station observations according to season, not a fixed
    summer threshold. These are triggers for checking, never hard exclusions."""
    if month in (11,12,1,2,3):
        return 20.0
    if month in (4,5,9,10):
        return 27.0
    return 32.0


def _winter_hot(kind, value, month):
    return kind=="max" and month in (11,12,1,2,3) and value>=25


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
        extreme = road and (v <= -30 if kind == "min" else v >= _warm_threshold(day.month))
        # A +25 °C winter record at any station deserves temporal verification.
        if contrast or extreme or _winter_hot(kind,v,day.month):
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


def _episode_verdict(arr, start, end, value, kind, jump=JUMP):
    """Reject a whole isolated cluster, not only a single bad reading.

    Returns True only if every near-extreme episode in the observation day
    is bracketed by much less extreme measurements. A gradual/sustained
    cold episode is not rejected. Incomplete boundaries remain unknown.
    """
    blocks=[]
    i=0
    while i<len(arr):
        if _departure(value,arr[i][1],kind)>SIMILAR:
            i+=1
            continue
        j=i
        while (j+1<len(arr) and _departure(value,arr[j+1][1],kind)<=SIMILAR
               and arr[j+1][0]-arr[j][0]<=MAX_GAP):
            j+=1
        if arr[i][0]<=end and arr[j][0]>=start:
            blocks.append((i,j))
        i=j+1
    if not blocks:
        return None
    bad=0
    for i,j in blocks:
        if i==0 or j==len(arr)-1:
            continue
        left,right=arr[i-1],arr[j+1]
        # Compare to the two boundary observations of the cluster rather
        # than its duration. A sensor can stick at -39.9 for several reads.
        dl=_departure(arr[i][1],left[1],kind)
        dr=_departure(arr[j][1],right[1],kind)
        gl=arr[i][0]-left[0]
        gr=right[0]-arr[j][0]
        span=arr[j][0]-arr[i][0]
        gap_limit=timedelta(hours=1) if jump<JUMP else MAX_GAP
        neighbor_diff=5 if jump<JUMP else 8
        abrupt=(dl>=jump and dr>=jump and gl<=gap_limit and gr<=gap_limit
                and abs(left[1]-right[1])<=neighbor_diff and span<=timedelta(hours=6))
        # Very large jumps may be separated by a few missing observations.
        huge=(dl>=25 and dr>=25 and gl<=timedelta(hours=3) and gr<=timedelta(hours=3)
              and abs(left[1]-right[1])<=12 and span<=timedelta(hours=12))
        if abrupt or huge:
            bad+=1
        elif j>i and span>=timedelta(minutes=30) and (
            (gl<=MAX_GAP and dl<8) or (gr<=MAX_GAP and dr<8)):
            # Observed gradual transition in a sustained cold/warm episode.
            return False
    return True if bad==len(blocks) else None


def _dense_raw(raw, start, end):
    if len(raw)<48:
        return False
    # At least half-hourly coverage throughout the observation day; a few
    # missing readings are fine. Do not use a sparse or partial series.
    times=[start]+[t for t,q in raw]+[end]
    if max((b-a for a,b in zip(times,times[1:])),default=timedelta(days=1))>timedelta(minutes=60):
        return False
    slots={t.replace(minute=30*(t.minute//30),second=0,microsecond=0) for t,q in raw}
    return len(slots)>=40


def _hour_verdict(candidate, hourly, kind, contrast, road):
    """True=isolated/contradicted extreme, False=corroborated, None=unknown."""
    end=_end(candidate)
    start=end-timedelta(days=1)
    v=candidate["v"]
    hour_el=("min" if kind=="min" else "max")+"(air_temperature PT1H)"
    series=[_series(hourly,candidate,el) for el in (hour_el,"air_temperature")]
    winter_hot=_winter_hot(kind,v,end.month)
    jump=12 if winter_hot else JUMP
    verdicts=[_episode_verdict(arr,start,end,v,kind,jump) for arr in series]
    # Two series can describe the same sensor spike. Only a genuine gradual
    # transition counts as contrary evidence, not repeated extreme points.
    if False in verdicts:
        return False
    if True in verdicts:
        return True
    exact={t.replace(minute=0,second=0,microsecond=0) for t,q in series[0] if start<t<=end}
    expected={(start+timedelta(hours=h)).replace(minute=0,second=0,microsecond=0) for h in range(1,25)}
    in_window=[q for t,q in series[0] if start<t<=end]
    if expected<=exact and in_window and all(_departure(v,q,kind)>=jump for q in in_window):
        return True
    raw=[(t,q) for t,q in series[1] if start<=t<=end]
    slots={t.replace(minute=0,second=0,microsecond=0) for t,q in raw}
    if raw and (road or winter_hot) and all(_departure(v,q,kind)>=(10 if winter_hot else JUMP) for t,q in raw):
        # Example: reported -39.9 even though the same sensor reported +2.7
        # throughout the day. We omit the uncorroborated record, not the raw
        # observations. This is quality screening, not an invented minimum.
        if _dense_raw(raw,start,end):
            return True
        if contrast and len(slots)>=18 and raw[-1][0]-raw[0][0]>=timedelta(hours=20):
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
    unresolved = {}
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
        since = min(_end(rows[i]) for i, *_ in entries)-timedelta(days=1,hours=6)
        until = max(_end(rows[i]) for i, *_ in entries)+timedelta(hours=6)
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
            elif verdict is None and (road or _winter_hot(kind,rows[i]["v"],day.month)):
                unresolved[i]=(kind,hourly,road)
    # Very extreme road-station records need affirmative temporal support.
    # Keep genuine cold: a record with gradual/sustained observations was
    # already corroborated above. Do not call missing observations erroneous.
    # But don't publish a near -40 °C record that contradicts substantial
    # same-sensor observations or repeats a confirmed sensor-floor fault.
    confirmed=defaultdict(list)
    for i in bad:
        row=rows[i]
        confirmed[(row["id"],_kind(row))].append(row["v"])
    # Include decisive evidence already cached, but not unconfirmed omissions.
    for (sid,source,t,offset,kind,v),(ts,verdict) in _cache.items():
        if verdict:
            confirmed[(sid,kind)].append(v)
    for i,(kind,hourly,road) in unresolved.items():
        row=rows[i]; v=row["v"]
        end=_end(row); start=end-timedelta(days=1)
        winter_hot=_winter_hot(kind,v,end.month)
        if not (v<=-37 if kind=="min" else v>=36 or winter_hot):
            continue
        raw=[(t,q) for t,q in _series(hourly,row,"air_temperature") if start<=t<=end]
        close=[t for t,q in raw if _departure(v,q,kind)<=SIMILAR]
        far=[t for t,q in raw if _departure(v,q,kind)>=(15 if winter_hot else 25)]
        nfar=len({t.replace(minute=0,second=0,microsecond=0) for t in far})
        repeated=any(abs(v-x)<=1 for x in confirmed[(row["id"],kind)])
        # Widely scattered normal measurements, no observed extreme.
        contradiction=(not close and nfar>=8 and far[-1]-far[0]>=timedelta(hours=6))
        # A known severe sensor fault repeated at almost the same level:
        # hold this uncorroborated record, but only with contrary local readings.
        repeat_suspect=(repeated and nfar>=3 and far[-1]-far[0]>=timedelta(hours=1))
        if contradiction or repeat_suspect:
            bad.add(i)
            log.warning("Temperaturkontroll: holder utenfor ubekreftet ekstrem %s %s %s %.1f °C",
                        row["id"],dayfn(row["t"]),kind,v)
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
        if kind not in ("min","max") or "P1M)" not in r["el"]:
            continue
        v = r["v"]
        month=str(r["t"])[:7]
        winter_hot=_winter_hot(kind,v,int(month[5:7]))
        if not _road(meta,r["id"]) and not winter_hot:
            continue
        if (v <= -35 if kind == "min" else v >= 35 or winter_hot):
            groups[month].append((i,kind))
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
