# -*- coding: utf-8 -*-
"""Smeltekalkulatoren for gull skal ligge åpent på blirdetfint.no/gull."""
from flask import Flask
from werkzeug.test import Client

from scripts.ver_routes import ver
from vaer_domene import VaerDomeneMiddleware

NAV = {"Sec-Fetch-Dest": "document", "Accept": "text/html"}


def _client():
    app = Flask(__name__)
    app.register_blueprint(ver, url_prefix="/ver")
    app.wsgi_app = VaerDomeneMiddleware(app.wsgi_app)
    return Client(app)


def test_gull_pa_vaerdomenet():
    r = _client().get("/gull", headers={"Host": "blirdetfint.no", **NAV})
    assert r.status_code == 200
    assert "Smelteverdi for gullsmykker" in r.get_data(as_text=True)
    assert r.headers["X-Robots-Tag"] == "noindex"
    assert r.mimetype == "text/html"
