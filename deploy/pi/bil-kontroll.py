"""Read-only comparison with the newest existing daily car aggregate."""
import io
import pandas as pd
from scripts import bygg_daglig_aggregat as b

s3 = b._s3_client()
day = max(b.list_eksisterende_aggregat_dager(s3))
print("Kontrollerer", day, flush=True)
(_, obj), = b.velg_dager_aa_kjore(s3, day, False, True)
catalog = b.last_variantkatalog()
print("Varianter:", len(catalog), flush=True)
raw = b.les_csv_fra_s3(s3, obj["Key"])
print("Bilannonser:", len(raw), flush=True)
actual = b.bygg_aggregat(b.klargjor_for_aggregering(raw, catalog), day)
key = f"{b.AGGREGAT_PREFIX}dato={day}/data.parquet"
stored = pd.read_parquet(io.BytesIO(s3.get_object(Bucket=b._bucket(), Key=key)["Body"].read()))
print("Grupper på Pi:", len(actual), "i S3:", len(stored))
if actual.empty or set(actual.columns) != set(stored.columns):
    raise SystemExit("Tomt resultat eller ulike kolonner")
def ordered(df):
    cols = sorted(df.columns)
    return df[cols].sort_values(cols).reset_index(drop=True)
try:
    pd.testing.assert_frame_equal(ordered(actual), ordered(stored), check_dtype=False, rtol=1e-9, atol=1e-9)
except AssertionError as exc:
    raise SystemExit("Avvik: " + str(exc).splitlines()[0])
print("OK: Pi og S3 samsvarer. Ingen data skrevet.")
