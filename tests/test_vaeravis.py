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

    def test_avis_paa_vaerdomene(self):
        from scripts.vaer_varsel import vaer_varsel
        from vaer_domene import VaerDomeneMiddleware
        app = Flask(__name__, template_folder=str(Path(__file__).resolve().parents[1]/"templates"))
        app.register_blueprint(vaer_varsel)
        app.wsgi_app = VaerDomeneMiddleware(app.wsgi_app, sitemap_sider=[], robots_disallow=[])
        data = {"neste": {"lead": "Yr test", "vind": {"sted": "Finse", "v": 32, "topp": []}},
                "_oppdatert": {"neste": time.time()}}
        with patch("scripts.klima_norge.hent", return_value=data), \
                patch("scripts.historikk.hent", return_value=pd.DataFrame(index=pd.DatetimeIndex([]),columns=["stasjon","rr","tmin","tmax"])):
            response = app.test_client().get("/avis", headers={"Host": "blirdetfint.no"})
            self.assertEqual(response.status_code, 200)
            self.assertIn("Vindkast på 32,0 m/s i Finse", response.get_data(as_text=True))

    def test_redaksjon(self):
        data = dict(varm=dict(sted="Tafjord", v=10), kald=dict(sted="Røros", v=-20),
                    sol=dict(sted="Oslo", v=6), vaat=dict(sted="Bergen", v=25))
        sider = {k: (data, "", "", "12.00") for k in ("neste","sist","uke")}
        saker = vaeravis.nyheter(sider)
        self.assertEqual([s["type"] for s in saker], ["kald","vaat","sol"])
        self.assertIn("30,0", saker[0]["title"])
        self.assertEqual(vaeravis.nyheter({}), [])
        data["vind"] = dict(sted="Finse", v=33)
        self.assertEqual(vaeravis.nyheter(sider)[0]["type"], "vind")
