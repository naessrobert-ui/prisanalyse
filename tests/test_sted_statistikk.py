"""Synthetic tests: run python -m unittest discover -s tests -p 'test_sted_statistikk.py'."""
from datetime import date
import unittest
from scripts.sted_statistikk import dates, parse_frost, period, payload

class PlaceStatsTests(unittest.TestCase):
    def test_periods(self):
        rows={}
        for y in range(1991,2027):
            for i in range(1,4):
                rows[date(y,1,i)]={"rain":2.0 if y!=2026 else 4.0, "temp":3.0 if y!=2026 else 5.0}
        p=period(rows,date(2026,1,1),date(2026,1,3),True)
        self.assertEqual(p["metrics"]["rain"]["current"]["value"],12)
        self.assertEqual(p["metrics"]["rain"]["last"]["value"],6)
        self.assertEqual(p["metrics"]["rain"]["normal"],{"value":6.0,"years":30,"period":"1991–2020"})
        self.assertEqual(p["metrics"]["temp"]["current"]["value"],5.0)
        del rows[date(2026,1,2)]
        p=period(rows,date(2026,1,1),date(2026,1,3),True)
        self.assertFalse(p["metrics"]["rain"]["current"]["complete"])
        self.assertEqual(p["metrics"]["rain"]["current"]["days"],2)

    def test_leap(self):
        self.assertEqual(len(dates(date(2024,2,28),date(2024,3,1))),2)

    def test_conflicting_observations(self):
        d=parse_frost([{"referenceTime":"2026-12-10T00:00:00Z","observations":[{"elementId":"sum(precipitation_amount P1D)","value":2},{"elementId":"sum(precipitation_amount P1D)","value":3},{"elementId":"mean(air_temperature P1D)","value":0}]}])
        self.assertEqual(d[date(2026,12,10)],{"temp":0})

    def test_outside_norway(self):
        self.assertEqual(payload({"id":"x","name":"X","norge":False},date(2026,12,27))["status"],"unavailable")
