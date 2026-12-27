"""Run: python tests/test_rain_capture.py. Exercises actual source functions."""
from pathlib import Path
import ast
from datetime import datetime,timedelta,timezone
from typing import Optional,Any
from zoneinfo import ZoneInfo
source=Path(__file__).resolve().parents[1]/"scripts/vaer_varsel.py"
def _local(value):return value.astimezone(ZoneInfo("Europe/Oslo"))
def yr_hours(rows):return []
def _google_index(rows):return {}
ns=globals()
tree=ast.parse(source.read_text())
names={"_num","_parse_time","rain_preview_reference","reference_forecast","build_today"}
exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names],type_ignores=[]),str(source),"exec"),ns)
midnight=datetime.fromisoformat("2026-12-27T00:00:00+01:00").astimezone(timezone.utc)
def row(provider,capture,start,rain,run=None):
    return dict(place="bergen",provider=provider,fetched_at=capture,valid_start=start,run_hour=run or midnight.isoformat(),rain=rain,temp=1)
def stamp(t):return t.isoformat()
rows=[]
for h in range(4):
    start=stamp(midnight+timedelta(hours=h))
    rows += [row("yr",stamp(midnight+timedelta(minutes=20)),start,2),row("google",stamp(midnight+timedelta(minutes=80)),start,3)]
# Older provider-specific capture only for Google. Un-timestamped/misleading rows ignored.
rows += [row("google",stamp(midnight-timedelta(minutes=10)),stamp(midnight+timedelta(hours=h)),1,stamp(midnight-timedelta(hours=1))) for h in range(4)]
rows += [row("yr",None,stamp(midnight+timedelta(hours=h)),999) for h in range(4)]
run,ref=reference_forecast(rows,"bergen",midnight)
today=build_today([],[],{midnight+timedelta(hours=h):{"rain":h} for h in range(4)},ref,midnight+timedelta(hours=4,minutes=10))
assert run==midnight
assert "yr" not in today[0]["rain_preview"]
assert today[1]["rain_preview"]["yr"]["rain"]==2
assert today[1]["rain_preview"]["yr"]["captured_at"]==stamp(midnight+timedelta(minutes=20))
assert all(x["rain_preview"]["google"]["rain"]==1 for x in today[:4])
assert today[0]["rain_preview"]["google"]["captured_at"]==stamp(midnight-timedelta(minutes=10))
assert today[4]["past"] is False and "rain_preview" not in today[4]
assert rain_preview_reference([row("yr",None,stamp(midnight),999),row("yr","garbage",stamp(midnight),999),row("yr","2026-12-26T23:00:00",stamp(midnight),999)],midnight)=={}
# DST fallback: two different 02 hours; late capture after first but before second.
midnight=datetime.fromisoformat("2026-10-25T00:00:00+02:00").astimezone(timezone.utc)
start1=datetime.fromisoformat("2026-10-25T02:00:00+02:00").astimezone(timezone.utc)
start2=datetime.fromisoformat("2026-10-25T02:00:00+01:00").astimezone(timezone.utc)
capture=stamp(start1+timedelta(minutes=20))
rows=[row("yr",capture,stamp(start1),1),row("yr",capture,stamp(start2),2)]
v=rain_preview_reference(rows,midnight)
assert start1 not in v and v[start2]["yr"]["rain"]==2
# Conflicting duplicates do not become a valid value.
v=rain_preview_reference(rows+[row("yr",capture,stamp(start2),99)],midnight)
assert v[start2]["yr"]["rain"] is None
print("Backend entrypoint: independent captures, late fallback, missing timestamp, future hour, DST, conflicting duplicate OK.")
