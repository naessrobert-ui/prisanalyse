import io
from datetime import date
from tempfile import TemporaryDirectory
import unittest

import pandas as pd
from bolig_liggetid_service import aggregate_snapshot, dashboard, refresh, list_snapshots, publication_dates

def frame(rows):
    return pd.DataFrame(rows, columns=["finnkode","fylke","NY/Brukt","publisert_dato","published_date"])

class FakeS3:
    def __init__(self, entries):
        self.entries = entries
        self.downloads = []
    def get_paginator(self, name):
        assert name == "list_objects_v2"
        class Pager:
            def paginate(inner, **kw):
                for day, (etag, df) in self.entries.items():
                    yield {"Contents":[{"Key":f"raw/bolig-daglig/bolig_X_{day}.csv","ETag":etag,"LastModified":etag}]}
        return Pager()
    def get_object(self, Bucket, Key, IfMatch):
        day = Key.rsplit("_",1)[1][:-4]
        etag, df = self.entries[day]
        assert IfMatch == etag
        self.downloads.append(day)
        return {"Body":io.BytesIO(df.to_csv(sep=";",index=False).encode("utf-16"))}

class TestLiggetid(unittest.TestCase):
    def test_ages_and_denominator(self):
        data = frame([
            ["1","Vestland","Brukt","2026-09-19",""],
            ["2","Vestland","Brukt","2026-06-21",""],
            ["3","Trondelag","Brukt","","18.12.2025"],
            ["4","Vestland","Brukt","2030-01-01",""],
            ["5","Vestland","Brukt","",""],
            ["6","Oslo","Nybygg","2020-01-01",""],
            ["1","Vestland","Brukt","2020-01-01",""],
            ["7","Møre og Romsdal","Brukt","18.12.2026 06:00",""],
        ])
        metrics={r["region"]:r for r in aggregate_snapshot(data,date(2026,12,18))}
        self.assertEqual(metrics["Hele Norge"],dict(region="Hele Norge",total=6,known=4,median=135.,n90=3,n180=2,n365=1))
        self.assertEqual(metrics["Vestland"]["known"],2)
        self.assertEqual(metrics["Trøndelag"]["n365"],1)
        self.assertEqual(metrics["Møre og Romsdal"]["median"],0)
        self.assertNotIn("Oslo",metrics)
    def test_bad_dates(self):
        self.assertTrue(publication_dates(pd.Series(["","no","31.02.2024",None])).isna().all())
    def test_empty_and_missing_dates(self):
        df=frame([["1","Oslo","Nybygg","2020-01-01",""]])
        self.assertEqual(aggregate_snapshot(df,date(2026,12,18))[0]["known"],0)
        df=frame([["2","Oslo","Brukt","",""]])
        self.assertIsNone(aggregate_snapshot(df,date(2026,12,18))[0]["median"])
    def test_cache_and_real_daily_membership(self):
        one=frame([["1","Vestland","Brukt","2026-01-01",""]])
        two=frame([["2","Vestland","Brukt","2026-12-17",""]])
        s3=FakeS3({"17-12-2026":("old",one),"18-12-2026":("a",two)})
        with TemporaryDirectory() as folder:
            refresh(s3,"test",folder,force=True)
            self.assertEqual(s3.downloads,["18-12-2026","17-12-2026"])
            rows=[r for r in dashboard(folder)["rows"] if r["region"]=="Hele Norge"]
            self.assertEqual([r["p180"] for r in rows],[100.0,0.0])
            self.assertEqual([r["total"] for r in rows],[1,1])
            refresh(s3,"test",folder,force=True)
            self.assertEqual(len(s3.downloads),2)
            s3.entries["18-12-2026"]=("b",one)
            refresh(s3,"test",folder,force=True)
            self.assertEqual(s3.downloads[-1],"18-12-2026")
            self.assertEqual(len(s3.downloads),3)
            self.assertEqual(dashboard(folder)["rows"][-1]["p180"],100.0)

if __name__=="__main__":
    unittest.main()
