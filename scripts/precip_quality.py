"""Editorial screening of measured rainfall. Never adjust the source amounts.

Compare only like periods. An isolated downpour may be real, so return a
reason for review rather than deciding that a station is broken.
"""
import math
from statistics import median
from zoneinfo import ZoneInfo

RADIUS_KM = 40
MAX_NEIGHBOURS = 6
MIN_NEIGHBOURS = 3
HOUR_MM = 20
DAY_MM = 40
OSLO = ZoneInfo("Europe/Oslo")


def distance_km(a, b):
    lat, lon = a
    y, x = b
    return 111.2 * math.hypot(y - lat, (x - lon) * math.cos(math.radians((lat + y) / 2)))


def nearby(sid, positions):
    """Sort by distance before limiting to stations with valid observations."""
    here = positions[sid]
    pairs = ((distance_km(here, point), other) for other, point in positions.items()
             if other != sid and abs(here[0] - point[0]) <= 0.37)
    return [other for km, other in sorted(pair for pair in pairs if pair[0] <= RADIUS_KM)]


def candidate(values, hourly):
    if not values:
        return False
    if hourly:
        return max(values.values()) >= HOUR_MM or sum(values.values()) >= DAY_MM
    return max(values.values()) >= DAY_MM


def _mm(n):
    return f"{n:.1f}".replace(".", ",") + " mm"


def _reason(amount, comparisons, period, hourly):
    peers = comparisons[:MAX_NEIGHBOURS]
    # Even one substantial neighbouring reading can corroborate a local shower.
    if peers and amount <= 2 * max(peers):
        return None
    if len(peers) < MIN_NEIGHBOURS:
        if amount >= (40 if hourly else 100):
            return f"{_mm(amount)} {period}. For få samtidige nabomålinger til å bekrefte utslaget."
        return None
    if amount > 4 * median(peers):
        return (f"{_mm(amount)} {period}. Høyeste verdi blant {len(peers)} nabostasjoner "
                f"innen {RADIUS_KM} km var {_mm(max(peers))} i samme tidsrom.")
    return None


def assess(series, positions, hourly=False, targets=None):
    """Return {station: explanation}. series maps station -> {UTC period: mm}.

    For a rolling sum compare only neighbours covering *all* of the target's
    reported hours, so missing values are never taken as dry weather.
    """
    notes = {}
    for sid in (series if targets is None else targets):
        values = series.get(sid)
        if sid not in positions or not candidate(values, hourly):
            continue
        neighbours = [series[n] for n in nearby(sid, positions) if n in series]
        for when, amount in sorted(values.items(), key=lambda item: -item[1]):
            if amount < (HOUR_MM if hourly else DAY_MM):
                break
            if hourly:
                period = when.astimezone(OSLO).strftime("på én time fram til kl. %H den %d.%m")
            else:
                period = when.strftime("på nedbørdøgnet %d.%m.%Y")
            note = _reason(amount, [p[when] for p in neighbours if when in p], period, hourly)
            if note:
                notes[sid] = note
                break
        if hourly and sid not in notes and sum(values.values()) >= DAY_MM:
            totals = [sum(p[t] for t in values) for p in neighbours if values.keys() <= p.keys()]
            note = _reason(sum(values.values()), totals, f"fordelt på {len(values)} timer", False)
            if note:
                notes[sid] = note
    return notes
