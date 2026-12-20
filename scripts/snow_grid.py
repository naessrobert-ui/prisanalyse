"""Three daily snow forecasts shared by all visitors."""
import json
import logging
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from flask import jsonify, request

from scripts.station_metrics_cache import _s3_config
from snow_increase import simuler_snøprognose
from snow_map import _env_auth, fetch_latest_snow_for_sources
from yr_forecast import _fetch_yr_timeseries, _parse_time

OSLO = ZoneInfo("Europe/Oslo")
LOCAL = Path("/tmp/snow-grid-v1.json")
snapshot = {}
log = logging.getLogger(__name__)
clients = threading.local()


def slot(now):
    local = now.astimezone(OSLO)
    if local.hour < 6:
        local -= timedelta(days=1)
        hour = 18
    else:
        hour = 6 * (local.hour // 6)
    return local.replace(hour=hour, minute=0, second=0, microsecond=0).isoformat()


def periods(series, base, start):
    intervals = []
    at = start
    for point in series:
        t = _parse_time(point)
        if t is None or t < at:
            continue
        if t != at:
            break
        data = point["data"]
        temp = data["instant"]["details"].get("air_temperature")
        hours = 1 if "next_1_hours" in data else 6
        rain = data.get(f"next_{hours}_hours", {}).get("details", {}).get("precipitation_amount")
        if temp is None or rain is None:
            break
        at = t + timedelta(hours=hours)
        intervals.append(dict(start=t, slutt=at, timer=hours, temp=temp, nedbør_mm=rain))
        if at >= start + timedelta(hours=168):
            break
    result = {}
    if not intervals:
        return result
    total = elapsed = 0
    depth = base
    for r in simuler_snøprognose(intervals, base).to_dict("records"):
        length = r["timer"]
        fresh = r["ny_snø_mm"] / 10
        for h in (24, 48, 72, 168):
            if elapsed < h <= elapsed + length:
                fraction = (h - elapsed) / length
                end = depth + fraction * (r["snødybde_cm"] - depth)
                result[str(h)] = [round(total + fraction * fresh, 1),
                                  round(end - base, 1), round(end, 1)]
        depth = r["snødybde_cm"]
        total += fresh
        elapsed += length
    return result


def build(now):
    from scripts.ver_routes import _finn_snøstasjoner
    sites = {s["frost_id"].split(":")[0]: s for s in _finn_snøstasjoner(limit=5000)
             if s["lat"] is not None and s["lon"] is not None}
    start = now.replace(minute=0, second=0, microsecond=0)
    with requests.Session() as session:
        df = fetch_latest_snow_for_sources(session, auth=_env_auth(),
                source_base_ids=list(sites), timeout=15, batch_size=80)
    rows = {}
    if df.empty:
        raise ValueError("Ingen snømålinger")
    for r in df.sort_values("referenceTime").itertuples():
        key = r.sourceId.split(":")[0]
        if key in sites and now - timedelta(hours=36) <= r.referenceTime <= now and r.value >= 0:
            rows[key] = dict(base=float(r.value), measured=r.referenceTime.isoformat(),
                             name=sites[key]["label"])
    print("SnowGrid observations", len(rows), "of", len(sites), flush=True)

    def calculate(key):
        try:
            if not hasattr(clients, "session"):
                clients.session = requests.Session()
            s = sites[key]
            time.sleep(0.24)
            series = _fetch_yr_timeseries(s["lat"], s["lon"], clients.session, timeout=9)
            rows[key].update(periods(series or [], rows[key]["base"], start))
        except Exception:
            log.warning("SnowGrid skipped %s", key, exc_info=True)

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(calculate, rows))
    count = sum("48" in row for row in rows.values())
    print("SnowGrid forecasts", count, "week", sum("168" in r for r in rows.values()), flush=True)
    if not count or count < max(len(rows), len(snapshot.get("rows", {}))) * .8:
        raise ValueError("For få snøprognoser")
    return dict(slot=slot(now), start=start.isoformat(), rows=rows,
                updated=datetime.now(timezone.utc).isoformat())


def storage(body=None):
    config = _s3_config()
    if config:
        bucket, path = config
        key = path + ".snow-v1.json"
        import boto3
        from botocore.config import Config
        client = boto3.session.Session().client(
            "s3", region_name=os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "eu-north-1",
            config=Config(connect_timeout=3, read_timeout=5, retries={"max_attempts": 2}))
        if body is None:
            return json.loads(client.get_object(Bucket=bucket, Key=key)["Body"].read())
        client.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
        return "S3"
    if body is None:
        return json.loads(LOCAL.read_bytes())
    tmp = LOCAL.with_suffix(".part")
    tmp.write_bytes(body)
    tmp.replace(LOCAL)
    return "local"


restore_lock = threading.Lock()
last_read = -100.0


def restore():
    global snapshot, last_read
    with restore_lock:
        if snapshot or time.monotonic() - last_read < 30:
            return
        last_read = time.monotonic()
        try:
            saved = storage()
            if saved and saved.get("rows") and not snapshot:
                snapshot = saved
                print("SnowGrid restored", len(saved["rows"]), saved["slot"], flush=True)
        except Exception as exc:
            print("SnowGrid cold start", type(exc).__name__, flush=True)


def worker():
    global snapshot
    time.sleep(6)
    restore()
    while True:
        now = datetime.now(timezone.utc)
        try:
            if snapshot.get("slot") != slot(now):
                new = build(now)
                body = json.dumps(new, allow_nan=False).encode()
                snapshot = new
                print("SnowGrid saved", storage(body), flush=True)
        except Exception:
            log.exception("SnowGrid refresh failed")
            time.sleep(900)
            continue
        time.sleep(30)


def register(app):
    @app.get("/ver/api/snow-grid")
    def grid():
        if not snapshot and enabled:
            restore()
        data = snapshot
        if not data:
            return jsonify(rows={}), 202
        if request.args.get("top"):
            values = sorted(((r["48"][1], r["name"]) for r in data["rows"].values()
                             if "48" in r and r["48"][1] > 0), reverse=True)
            return jsonify(top=values[:3], updated=data["updated"], start=data["start"])
        return jsonify(data)

    enabled = bool("gunicorn" in sys.modules or os.getenv("RENDER") or os.getenv("RENDER_SERVICE_ID") or os.getenv("SNOW_GRID") == "1") and os.getenv("SNOW_GRID") != "0"
    if enabled:
        print("SnowGrid starting", flush=True)
        threading.Thread(target=worker, name="snow-grid", daemon=True).start()
