import unittest
from datetime import date
from unittest.mock import patch
from pathlib import Path
import time

import pandas as pd
from flask import Flask
from scripts import vaeravis


class AvisTest(unittest.TestCase):
    def test_arkiv(self):
        df = pd.DataFrame(dict(stasjon="SN50540", rr=10., tmax=6., tmin=-2.),
                          index=pd.to_datetime([f"{y}-12-31" for y in range(2000, 2026)]))
        df.loc["2025-12-31", "tmin"] = -5
        df.loc["2024-12-31", "rr"] = float("nan")
        df.loc["2001-12-31", "stasjon"] = "annen"
        dag = date(2026, 1, 1)
        ut, fasit, fakta = vaeravis.arkiv(df, dag)
        self.assertEqual(fakta["antall"], 23)
        self.assertIn("Tangering", ut[0]["status"])
        self.assertIn("Ny topp", ut[-1]["status"])
        self.assertNotIn("2024-12-31", fasit)
        self.assertEqual(fasit["2025-12-31"], [6., -5., 10.])
        self.assertFalse(vaeravis.arkiv(df.tail(20), dag)[0])

    def test_datoer(self):
        p = dict(varm=dict(sted="Bergen", v=10), kald=dict(sted="Oslo", v=-4))
        self.assertIn("14,0", vaeravis.sak("neste", p)[0])
        p["datoer"] = dict(varm="01.01.", kald="02.01.")
        self.assertIn("ulike døgn", vaeravis.sak("sist", p)[1])

    def test_utdatert(self):
        app = Flask(__name__, template_folder=str(Path(__file__).resolve().parents[1]/"templates"))
        data = {"neste": {"lead": "Gammelt varsel"}, "_oppdatert": {"neste": time.time()-20000}}
        with app.test_request_context(), patch("scripts.klima_norge.hent", return_value=data), \
                patch("scripts.historikk.hent", return_value=pd.DataFrame(index=pd.DatetimeIndex([]),columns=["stasjon","rr","tmin","tmax"])):
            html = vaeravis.vis().get_data(as_text=True)
            self.assertNotIn("Gammelt varsel", html)
            self.assertIn("Værquiz", html)
