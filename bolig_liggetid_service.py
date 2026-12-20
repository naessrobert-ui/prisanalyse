"""Historisk liggetid fra observerte dagsfiler, kun brukte boliger.

S3 leses i bakgrunnen; SQLite lagrer kun aggregater og filfingeravtrykk.
"""
from __future__ import annotations

from contextlib import closing
from datetime import date, datetime
import fcntl
import io
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
import unicodedata
from zoneinfo import ZoneInfo

import pandas as pd

PREFIX = "raw/bolig-daglig/"
FILE_PATTERN = re.compile(r"^bolig_X_(\d{2}-\d{2}-\d{4})\.csv$")
CACHE_DIR = Path(os.getenv("BOLIG_LIGGETID_CACHE_DIR", "~/.cache/prisanalyse/liggetid")).expanduser()
DB_NAME = "liggetid-v1.sqlite"
REFRESH_SECONDS = 3600
OSLO = ZoneInfo("Europe/Oslo")
NATIONAL = "Hele Norge"
COUNTIES = ("Agder", "Akershus", "Buskerud", "Finnmark", "Innlandet",
            "Møre og Romsdal", "Nordland", "Oslo", "Rogaland", "Telemark",
            "Troms", "Trøndelag", "Vestfold", "Vestland", "Østfold")


def _fold(value):
    return unicodedata.normalize("NFD", str(value).strip().casefold()).replace("ø", "o").translate(
        {ord(c): None for c in "\u0300\u0301\u0302\u0303\u0308\u030a"}
    )


_COUNTY_LOOKUP = {_fold(c): c for c in COUNTIES}


def _county(value):
    if pd.isna(value) or not str(value).strip():
        return "Ukjent fylke"
    original = str(value).strip()
    return _COUNTY_LOOKUP.get(_fold(original), original if original != NATIONAL else "Ukjent fylke")


def publication_dates(values: pd.Series) -> pd.Series:
    # ISO og norske datoer. Tolker tidsstempel som kalenderdato i Oslo.
    raw = values.astype("string").str.strip()
    extracted = raw.str.extract(
        r"(\d{1,2}\.\d{1,2}\.\d{4}(?:[ T]\d{1,2}:\d{2}(?::\d{2})?)?)",
        expand=False,
    )
    dates = pd.to_datetime(extracted, format="mixed", dayfirst=True, errors="coerce")
    iso_input = raw.where(extracted.isna())
    iso = pd.to_datetime(iso_input.where(iso_input.str.match(r"^\d{4}-\d{2}-\d{2}(?:$|[ T])", na=False)),
                         format="mixed", utc=True, errors="coerce")
    # Dato i filen er en UTC-publiseringstid når tidssone mangler.
    iso = iso.dt.tz_convert(OSLO).dt.tz_localize(None)
    return dates.dt.normalize().fillna(iso.dt.normalize())


def aggregate_snapshot(df: pd.DataFrame, day: date) -> list[dict]:
    df = df.copy()
    df.columns = df.columns.str.strip().str.lstrip("\ufeff")
    required = {"finnkode", "fylke", "NY/Brukt"}
    if not required.issubset(df.columns):
        raise ValueError("Dagsfilen mangler nødvendige kolonner")
    df = df.loc[df["NY/Brukt"].astype("string").str.strip().str.casefold().eq("brukt").fillna(False)].copy()
    # Samme annonse kan forekomme flere ganger i en dagsfil.
    ids = df["finnkode"].astype("string").str.strip().str.replace(r"\.0+$", "", regex=True)
    df = df.assign(_id=ids).loc[ids.str.fullmatch(r"\d+", na=False)].copy()
    df = df.drop_duplicates("_id", keep="first")
    published = pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns]")
    for name in ("publisert_dato", "published_date", "published"):
        if name in df.columns:
            candidate = publication_dates(df[name])
            candidate = candidate.where(candidate <= pd.Timestamp(day))
            published = published.fillna(candidate)
    df["_age"] = (pd.Timestamp(day) - published).dt.days
    df["_county"] = df["fylke"].map(_county)

    def measure(region, group):
        ages = group["_age"].dropna()
        return {"region": region, "total": len(group), "known": len(ages),
                "median": float(ages.median()) if len(ages) else None,
                "n90": int(ages.ge(90).sum()), "n180": int(ages.ge(180).sum()),
                "n365": int(ages.ge(365).sum())}
    return [measure(NATIONAL, df)] + [measure(name, group) for name, group in df.groupby("_county", sort=True)]


def read_snapshot(s3, bucket, item):
    obj = s3.get_object(Bucket=bucket, Key=item["Key"], IfMatch=item["ETag"])
    try:
        data = obj["Body"].read()
    finally:
        obj["Body"].close()
    cols = {"finnkode", "fylke", "NY/Brukt", "publisert_dato", "published_date", "published"}
    df = pd.read_csv(io.BytesIO(data), sep=";", encoding="utf-16",
                     usecols=lambda c: c.strip().lstrip("\ufeff") in cols, dtype=str)
    return aggregate_snapshot(df, item["day"])


def list_snapshots(s3, bucket, today=None):
    today = today or datetime.now(OSLO).date()
    items = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=PREFIX):
        for obj in page.get("Contents", []):
            match = FILE_PATTERN.fullmatch(obj["Key"][len(PREFIX):]) if obj["Key"].startswith(PREFIX) else None
            if not match:
                continue
            try:
                day = datetime.strptime(match[1], "%d-%m-%Y").date()
            except ValueError:
                continue
            if day <= today:
                items[day] = dict(obj, day=day)
    return sorted(items.values(), key=lambda x: x["day"], reverse=True)


def connect(directory=None):
    directory = Path(directory or CACHE_DIR)
    directory.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(directory / DB_NAME, timeout=5)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS snapshots (
            day TEXT PRIMARY KEY, object_key TEXT NOT NULL, etag TEXT NOT NULL,
            modified TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS metrics (
            day TEXT NOT NULL, region TEXT NOT NULL, total INTEGER NOT NULL,
            known INTEGER NOT NULL, median REAL, n90 INTEGER NOT NULL,
            n180 INTEGER NOT NULL, n365 INTEGER NOT NULL,
            PRIMARY KEY(day, region)
        );
        CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
    """)
    return db


def _state(db):
    return {r["key"]: r["value"] for r in db.execute("SELECT key,value FROM state")}


def _set_state(db, **values):
    with db:
        db.executemany("INSERT OR REPLACE INTO state VALUES (?,?)",
                       ((k, str(v)) for k, v in values.items()))


def refresh(s3, bucket, directory=None, *, force=False):
    """En prosess om gangen. Publiser nyeste dag først, og behold fullførte dager."""
    directory = Path(directory or CACHE_DIR)
    directory.mkdir(parents=True, exist_ok=True)
    with open(directory / "refresh.lock", "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        with closing(connect(directory)) as db:
            state = _state(db)
            if not force and state.get("status") != "running" and time.time() - float(state.get("attempt", "0")) < REFRESH_SECONDS:
                return
            _set_state(db, attempt=time.time(), status="running", error="", errors=0, done=0, expected=0)
            try:
                items = list_snapshots(s3, bucket)
                if not items:
                    raise ValueError("Ingen boligfiler i kilden")
                prior = {r["day"]: r for r in db.execute("SELECT * FROM snapshots")}
                # Fingeravtrykk gjør at rettede historiske filer leses på nytt.
                todo = [i for i in items if (p := prior.get(i["day"].isoformat())) is None
                        or p["object_key"] != i["Key"] or p["etag"] != i["ETag"]
                        or p["modified"] != str(i["LastModified"])]
                done = len(items) - len(todo)
                _set_state(db, done=done, expected=len(items), latest=items[0]["day"].isoformat())
                errors = 0
                for i in todo:
                    try:
                        metrics = read_snapshot(s3, bucket, i)
                        day = i["day"].isoformat()
                        with db:
                            db.execute("DELETE FROM metrics WHERE day=?", (day,))
                            db.executemany("""INSERT INTO metrics VALUES
                                (:day,:region,:total,:known,:median,:n90,:n180,:n365)""",
                                [dict(m, day=day) for m in metrics])
                            db.execute("INSERT OR REPLACE INTO snapshots VALUES (?,?,?,?)",
                                       (day, i["Key"], i["ETag"], str(i["LastModified"])))
                        done += 1
                    except Exception as exc:
                        errors += 1
                        print(f"[liggetid] {i['day']}: {type(exc).__name__}", flush=True)
                        # Ved f.eks. feil ved S3-tilgang, unngå hundrevis av mislykkede kall.
                        if errors >= 10 and done == len(items) - len(todo):
                            break
                    _set_state(db, done=done, errors=errors)
                _set_state(db, status="partial" if errors else "ready",
                           completed=time.time(), errors=errors, done=done)
            except Exception as exc:
                print(f"[liggetid] {type(exc).__name__}", flush=True)
                _set_state(db, status="error", error=type(exc).__name__)


_thread_lock = threading.Lock()
_thread = None


def _run():
    try:
        import boto3
        from config import AWS_KEY, AWS_SECRET, AWS_REGION, S3_BUCKET_NAME
        s3 = boto3.client("s3", region_name=AWS_REGION,
                          aws_access_key_id=AWS_KEY, aws_secret_access_key=AWS_SECRET)
        refresh(s3, S3_BUCKET_NAME)
    except Exception as exc:
        print(f"[liggetid] {type(exc).__name__}", flush=True)
        try:
            with closing(connect()) as db:
                _set_state(db, attempt=time.time(), status="error", error=type(exc).__name__)
        except Exception:
            pass


def ensure_refresh():
    global _thread
    with _thread_lock:
        if _thread is not None and _thread.is_alive():
            return
        with closing(connect()) as db:
            state = _state(db)
            if state.get("status") != "running" and time.time() - float(state.get("attempt", "0")) < REFRESH_SECONDS:
                return
        _thread = threading.Thread(target=_run, name="bolig-liggetid-refresh", daemon=True)
        _thread.start()


def dashboard(directory=None):
    """Kun små, lokale aggregater, uten S3-kall i HTTP-ruten."""
    with closing(connect(directory)) as db:
        state = _state(db)
        rows = [dict(r) for r in db.execute("SELECT * FROM metrics ORDER BY day,region")]
    for row in rows:
        known = row["known"]
        for threshold in (90, 180, 365):
            row[f"p{threshold}"] = round(100 * row[f"n{threshold}"] / known, 4) if known else None
        row["coverage"] = round(100 * known / row["total"], 4) if row["total"] else None
    return {"rows": rows, "state": state}


if __name__ == "__main__":
    import boto3
    from config import AWS_KEY, AWS_SECRET, AWS_REGION, S3_BUCKET_NAME
    refresh(boto3.client("s3", region_name=AWS_REGION,
                         aws_access_key_id=AWS_KEY, aws_secret_access_key=AWS_SECRET),
            S3_BUCKET_NAME, force=True)
