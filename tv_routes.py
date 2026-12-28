# -*- coding: utf-8 -*-
"""prisanalyse.no/tv - nye serier og filmer på strømmetjenestene.

Siden bygges av scripts/tv_serier.py (nattlig timer, deploy/pi/install-tv.sh)
og ligger utenfor git. IMDb-dataene er kun til personlig bruk, så ruten er
stengt også hvis tilgangskoden for nettstedet skulle bli slått av.
"""
from __future__ import annotations

import os

from flask import Blueprint, Response, abort, send_file, session

from scripts import tv_serier

tv_bp = Blueprint("tv", __name__, url_prefix="/tv")


def _har_tilgang() -> bool:
    return bool(os.environ.get("SITE_ACCESS_CODE", "").strip()) and (
        session.get("access_granted") is True
    )


@tv_bp.route("/", strict_slashes=False)
def tv_side():
    if not _har_tilgang():
        abort(403)
    if tv_serier.SIDE.is_file():
        svar = send_file(tv_serier.SIDE, mimetype="text/html", conditional=True, max_age=0)
    else:
        svar = Response(
            "<!doctype html><html lang=nb><meta charset=utf-8><title>Nye serier og filmer</title>"
            "<p>Serier og filmer er ikke hentet ennå. Kjør deploy/pi/install-tv.sh på Pi-en.</p>",
            status=503, mimetype="text/html")
    svar.headers["Cache-Control"] = "private, no-cache"
    svar.headers["X-Robots-Tag"] = "noindex"
    return svar
