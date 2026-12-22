"""Lesekontroll av publiseringsdato og liggetid i boligkartet. Ingen S3-skriving."""
import io
import re
from datetime import datetime

import boto3
import pandas as pd

from config import AWS_KEY, AWS_SECRET, AWS_REGION, S3_BUCKET_NAME
from helpers import find_latest_file_in_s3
from bolig_routes import _resolve_days_on_market
from bolig_historikk_service import _parse_datetime_series

PREFIX = "raw/bolig-daglig/"
PATTERN = r"bolig_X_(\d{2}-\d{2}-\d{4})\.csv$"
DATE_COLS = ("publisert_dato", "published_date", "published", "dato_første")
DAY_COLS = ("dager_paa_markedet", "dager_på_markedet", "Dager på markedet", "days_on_market")
s3 = boto3.client("s3", region_name=AWS_REGION,
                  aws_access_key_id=AWS_KEY, aws_secret_access_key=AWS_SECRET)

selected = find_latest_file_in_s3(s3, S3_BUCKET_NAME, PREFIX, PATTERN)
files = []
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=S3_BUCKET_NAME, Prefix=PREFIX):
    for item in page.get("Contents", []):
        match = re.search(PATTERN, item["Key"])
        if match:
            try:
                files.append((datetime.strptime(match.group(1), "%d-%m-%Y"), item))
            except ValueError:
                pass
if not files or not selected:
    raise SystemExit("Fant ingen boligfil.")
snapshot_date, newest = max(files, key=lambda a: a[0])
print("Antall dagsfiler:", len(files))
print("Boligkartet velger:", selected)
print("Faktisk nyeste fil:", newest["Key"], "lastet opp", newest["LastModified"])
if selected != newest["Key"]:
    print("ADVARSEL: Boligkartet velger ikke nyeste fil!")

obj = s3.get_object(Bucket=S3_BUCKET_NAME, Key=selected)
df = pd.read_csv(io.BytesIO(obj["Body"].read()), sep=";", encoding="utf-16", on_bad_lines="skip")
df.columns = df.columns.str.strip()
print("\nRader:", len(df))
if "finnkode" in df:
    print("Dupliserte FINN-koder:", int(df["finnkode"].dropna().duplicated().sum()))

live = _resolve_days_on_market(df)
print("\nDatokilder:")
now = pd.Timestamp.now("UTC").tz_convert(None)
for col in DATE_COLS:
    if col not in df:
        print(col, "mangler")
        continue
    raw = df[col].astype("string").str.strip()
    dates = _parse_datetime_series(df[col], normalize=False)
    days = (now - dates).dt.days
    print(col, "utfylt", int(raw.fillna("").ne("").sum()), "tolket", int(dates.notna().sum()),
          "over 365 dager", int(days.ge(365).sum()), "fremtidig dato", int(days.lt(0).sum()))
    both = live.notna() & days.notna()
    print("  Avvik fra kartets verdi (> 7 dager):", int((both & live.sub(days).abs().gt(7)).sum()),
          "mangler i kartet, men dato finnes:", int((live.isna() & days.ge(0)).sum()))
for col in DAY_COLS:
    if col in df:
        print("Ferdigberegnet:", col, "gyldige", int(pd.to_numeric(df[col], errors="coerce").notna().sum()))

def summarize(label, values):
    values = pd.to_numeric(values, errors="coerce")
    valid = values.dropna()
    print("\n", label, sep="")
    print("Totalt", len(values), "mangler", int(values.isna().sum()), "negative", int(values.lt(0).sum()))
    if not valid.empty:
        for threshold in (30, 90, 180, 365, 730):
            n = int(valid.ge(threshold).sum())
            print(f">= {threshold} dager: {n} ({n / len(valid):.1%} av de med kjent liggetid)")
        print("Median / 80-persentil / maks:", valid.median(), valid.quantile(0.8), valid.max())

summarize("Liggetid i dagens boligkart, alle annonser i valgt dagsfil", live)
if "NY/Brukt" in df.columns:
    for group, sub in df.groupby("NY/Brukt", dropna=False):
        summarize(str(group), live.loc[sub.index])

print("\n15 annonser med lengst beregnet liggetid (for manuell kontroll):")
cols = [col for col in ("finnkode", "fylke", "NY/Brukt", *DATE_COLS) if col in df.columns]
top = df.assign(kart_dager=live).sort_values("kart_dager", ascending=False).head(15)
print(top[cols + ["kart_dager"]].to_string(index=False))
print("\nMerk: En gammel publiseringsdato kan være riktig, men viser ikke nødvendigvis en sammenhengende salgsperiode.")
