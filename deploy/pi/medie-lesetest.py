"""Compare a read-only source sample with the S3 archive."""
import io,os,logging,sys,importlib.util
from pathlib import Path
from dotenv import dotenv_values
logging.disable(logging.CRITICAL)
def main():
    import media_arkiv as m, media_sources as src
    import pandas as pd
    bucket,key=m._s3_config()
    obj=m._s3_client().get_object(Bucket=bucket,Key=key)
    df=pd.read_parquet(io.BytesIO(obj["Body"].read()))
    print("Direkte fra S3:",len(df),"rader. Sist lagret:",obj["LastModified"])
    if df.empty: sys.exit("Tomt arkiv")
    print("Siste registrering:",pd.to_datetime(df.first_seen_at,utc=True,errors="coerce").max())
    print("YouTube i arkivet:",int(df.url.fillna("").str.contains(r"youtube\.com|youtu\.be",case=False).sum()))
    names=("ANTHROPIC_API_KEY","YOUTUBE_API_KEY")
    for label,file in [("Mediejobb",".config/prisanalyse-jobs/media-arkiv-robert-naess.env"),("Regnskap","projects/regnskap/.env")]:
        vals=dotenv_values(Path.home()/file,interpolate=False)
        print(label,{k:bool(vals.get(k)) for k in names})
    print("Python-pakker:",{k:bool(importlib.util.find_spec(k)) for k in ("anthropic","bs4")})
    for k in names: os.environ.pop(k,None)
    print("Tester tre døgn uten X, YouTube og AI ...",flush=True)
    items,_,errors=src.fetch_all_sources(3,include_x=False)
    unique=src.dedupe_articles(items)
    combined,added=m.merge_articles(df.copy(),unique)
    print("Treff:",len(items),"etter dublettkontroll:",len(unique),"nye:",added,"simulert totalt:",len(combined))
    print("Kilder med unntak:",[e.split(":")[0] for e in errors if e.startswith("fetch_")])
    print("Ingen lagring eller utsending.")
try: main()
except Exception as exc: sys.exit("Feil: "+type(exc).__name__)
