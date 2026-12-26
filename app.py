# -*- coding: utf-8 -*-
"""Main Flask entrypoint for prisanalyse."""

import os
import secrets
import threading
import time
from datetime import timedelta
from html import escape
from typing import Optional

try:
    from dotenv import load_dotenv
except ModuleNotFoundError:
    load_dotenv = None
from flask import (
    Flask,
    render_template,
    redirect,
    request,
    abort,
    jsonify,
    Response,
    session,
    url_for,
)
from flask_session import Session
from site_remember_access import REMEMBER_DAYS, RememberAccess
from vaer_domene import REDIRECT_FRA_HOVED, VaerDomeneMiddleware

# Blueprints
from handler_routes import handler_bp, upload_token_valid
from bolig_routes import bolig_bp
from fritidsbolig_routes import fritids_bp
from bil_routes import bil_bp, bil_innbytte_side, start_bilradar_warmup
from bil_prisanalyse_routes import bil_prisanalyse_bp
from bil_import import bil_import_bp
from import_radar_routes import import_radar_bp
from gemini_routes import gemini_bp
from scripts.ver_routes import ver
from scripts.weather_comparison import weather_comparison
from scripts.vaer_varsel import vaer_varsel
from scripts.station_metrics_cache import start_warmup as start_station_metrics_warmup
from scripts.klima_norge import start_warmup as start_klima_norge_warmup
from scripts.historikk import start_warmup as start_historikk_warmup
from regnskap_routes import regnskap_bp
from portfolio_rebalancer_routes import portfolio_rebalancer_bp
from dash_apps.strom import create_dash_app
from scripts.kvamskogen_routes import kvamskogen_bp
from scripts.kvamskogen_sommer_routes import kvamskogen_sommer_bp
from scripts.sno_routes import sno_bp, start_warmup
from scripts.kart_routes import kart_bp
from scripts.hormuz_routes import hormuz_bp
from scripts.flypriser_routes import flypriser_bp
from aksjonaer_routes import aksjonaer_bp
from shipping_routes import shipping_bp, start_shipping_streamlit
from media_mentions_routes import media_mentions_bp
from ferie_routes import ferie_bp
from innbytte_leads import innbytte_leads_bp
from newsweb_routes import newsweb_bp
from skatt_routes import skatt_bp
from tv_routes import tv_bp





if load_dotenv is not None:
    load_dotenv()

BLOCKED_BOTS = [
    'SemrushBot', 'AhrefsBot', 'MJ12bot', 'DotBot',
    'BLEXBot', 'PetalBot', 'Bytespider',
]

# =========================================================
# Tilgangskode (felles kode som deles ut til utvalgte brukere)
# =========================================================
# Alternativ 2: forsiden er offentlig, ALT annet krever kode.
# Koden settes som miljøvariabel `SITE_ACCESS_CODE` (f.eks. i Render).
# Er den ikke satt, er tilgangssperren AV (siden fungerer som før),
# slik at ingen blir låst ute før du bevisst aktiverer den.
SITE_ACCESS_CODE = (os.environ.get("SITE_ACCESS_CODE", "") or "").strip()

# Kontakt-e-post som vises på innloggingssiden.
SITE_ACCESS_CONTACT = (
    os.environ.get("SITE_ACCESS_CONTACT", "naessrobert@gmail.com") or ""
).strip()

# Stier som alltid er åpne uten kode.
# Forsiden "/" er med her (Alternativ 2). Fjern "/" for å stenge alt.
_PUBLIC_PATHS = {
    "/",
    "/innbytte",
    "/innbytte/",
    "/innbytte/lead",
    "/login",
    "/logout",
    "/robots.txt",
    "/sitemap.xml",
    "/favicon.ico",
    # Sammenligningen brukes også på den offentlige værsiden på Visitkvamskogen.
    "/ver/sammenlign",
    "/ver/api/sammenlign",
    # Uten denne havner "/ver" på innloggingssiden, fordi Flask sin redirect
    # til "/ver/" skjer etter at before_request har kjørt.
    "/ver",
}
# Alt under disse prefiksene er åpent.
#   /static/, /assets/ - filene forsiden trenger
#   /ver/              - hele værseksjonen er åpen for alle. Den inneholder
#                        bare værverktøy, ingen skriveoperasjoner. Merk at
#                        kart- og API-endepunktene der henter live data fra
#                        Frost og Yr, og derfor er rate-limitet nedenfor.
_PUBLIC_PREFIXES = ("/static/", "/assets/", "/ver/")


# Kanonisk adresse, brukt i robots.txt og sitemap.xml. Kan ikke leses fra
# request.url_root, for da ville et treff via Render sin interne adresse gi et
# sitemap fullt av URL-er ingen kan åpne.
SITE_BASE_URL = (
    os.environ.get("SITE_BASE_URL", "https://prisanalyse.no") or ""
).strip().rstrip("/")

# Sidene som skal ligge i sitemap.xml.
#
# Dette er en bevisst liste og ikke en automatisk uttrekk fra url_map. Et
# forsøk på det siste ga 20 treff der 5 var feil: /ver/ferieplanlegger/korttid
# og /langtid er JSON, /ver/skiloyper-kvamskogen/stats er JSON, /ver/vind-popup
# er et kartfragment, og /ver/byvarsel er et søkeendepunkt som redirecter til
# /ver/ uten ?q=. Et sitemap er en påstand om hvilke sider folk skal lande på,
# så her er det bedre å liste dem enn å gjette.
#
# Legger du til en ny offentlig side: legg den inn her også.
_SITEMAP_SIDER = (
    "/",
    "/innbytte",
    "/ver/",
    "/ver/oversikt",
    "/ver/aktivt-varsel",
    "/ver/ferieplanlegger",
    "/ver/min-temp",
    "/ver/nedbor",
    "/ver/normaler",
    "/ver/skiloyper-kvamskogen",
    "/ver/sno",
    "/ver/solskinn",
    "/ver/temp-sammenlign",
    "/ver/varsel-kvamskogen",
    "/ver/vind",
    # /ver/sammenlign er utelatt med vilje: den er laget for å bygges inn i
    # iframe på den offentlige værsiden til Visitkvamskogen, og har ingen
    # navigasjon. Flytt den hit hvis den skal kunne nås fra søk.
)

# Kart-endepunktene under /ver/ leveres i iframe og er ikke noe folk skal
# lande på fra Google. Brukes i robots.txt.
_VER_KART_DISALLOW = [
    "Disallow: /ver/nedbor-kart",
    "Disallow: /ver/snomengde-kart",
    "Disallow: /ver/solskinn-kart",
    "Disallow: /ver/min-temp-kart",
    "Disallow: /ver/vind-kart",
    "Disallow: /ver/temp-sammenlign-kart",
    "Disallow: /ver/skiloyper-kvamskogen/tiles/",
    # Kartfragment for vindmarkørene. Uten gyldige parametere svarer den 500,
    # så en crawler som finner den vil bare produsere feil i loggen.
    "Disallow: /ver/vind-popup",
]


def _is_public_path(path: str) -> bool:
    p = path or "/"
    if p in _PUBLIC_PATHS:
        return True
    return p.startswith(_PUBLIC_PREFIXES)


def _safe_next(target: str | None) -> str | None:
    """Kun lokale stier tillates som redirect-mål (unngår open redirect)."""
    if not target:
        return None
    if target.startswith("/") and not target.startswith("//"):
        return target
    return None

# Enkel in-memory rate-limit for tunge endepunkt.
# Nøkkel: "<ip>|<gruppe>" -> liste med request-tidspunkter (sekunder).
_RATE_LIMIT_BUCKETS: dict[str, list[float]] = {}
_RATE_LIMIT_LOCK = threading.Lock()
_HEAVY_RATE_LIMIT_RULES = [
    # Mange bots prøver /bolig/priser-sted i loop med ulike query-parametere.
    {"prefix": "/bolig/priser-sted/", "window_sec": 60, "max_requests": 35},
    # Den offentlige innbyttekalkulatoren gjør SVV-oppslag og historikksøk.
    {"prefix": "/innbytte", "window_sec": 60, "max_requests": 20},
    # Datatung beregning som kan trigges gjentatte ganger av samme klient.
    {"prefix": "/handler-oslo-bors/api/beste-investorer/run", "window_sec": 60, "max_requests": 8},
    # Værseksjonen er åpen uten kode. Kartendepunktene bygger folium-HTML med
    # live Frost-oppslag per request, så de er det som koster mest hvis noen
    # looper dem. Grensene er satt godt over normal bruk: et kart lastes én
    # gang per sidevisning, pluss én gang for hvert valg brukeren endrer.
    {"prefix": "/ver/nedbor-kart", "window_sec": 60, "max_requests": 30},
    {"prefix": "/ver/snomengde-kart", "window_sec": 60, "max_requests": 30},
    {"prefix": "/ver/solskinn-kart", "window_sec": 60, "max_requests": 30},
    {"prefix": "/ver/min-temp-kart", "window_sec": 60, "max_requests": 30},
    {"prefix": "/ver/vind-kart", "window_sec": 60, "max_requests": 30},
    {"prefix": "/ver/temp-sammenlign-kart", "window_sec": 60, "max_requests": 30},
    {"prefix": "/ver/api/", "window_sec": 60, "max_requests": 90},
    # Oppslag utenom de faste stedene går live mot Earth Engine (kvote).
    {"prefix": "/ver/api/weathernext", "window_sec": 60, "max_requests": 15},
    # Løypekartet proxyer en ekstern tile-tjeneste, og et slippy map henter
    # gjerne 30-40 fliser per utsnitt. Grensen må derfor være høy.
    {"prefix": "/ver/skiloyper-kvamskogen/tiles/", "window_sec": 60, "max_requests": 400},
]


def create_app() -> Flask:
    """Opprett og konfigurer Flask-appen."""
    app = Flask(__name__)

    # Sessions / konfig
    app.config["SECRET_KEY"] = os.environ.get(
        "FLASK_SECRET_KEY",
        "dev-secret-change-me",
    )
    app.config["SESSION_PERMANENT"] = False
    app.config["SESSION_TYPE"] = "filesystem"
    app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(days=REMEMBER_DAYS)
    upload_limit_raw = (os.environ.get("HANDLER_DB_UPLOAD_MAX_MB", "300") or "300").strip()
    try:
        upload_limit_mb = int(upload_limit_raw)
    except ValueError:
        upload_limit_mb = 300
    app.config["MAX_CONTENT_LENGTH"] = max(1, upload_limit_mb) * 1024 * 1024

    Session(app)

    # --- Bot-blokkering (kjører før ALLE requests) ---
    @app.before_request
    def block_bots():
        ua = request.headers.get('User-Agent', '')
        if any(bot in ua for bot in BLOCKED_BOTS):
            abort(403)

        # Begrens spikete trafikk mot tunge ruter for å unngå CPU/RAM-spikes.
        req_path = request.path or ""
        for rule in _HEAVY_RATE_LIMIT_RULES:
            if not req_path.startswith(rule["prefix"]):
                continue
            ip = (request.headers.get("X-Forwarded-For", "") or request.remote_addr or "unknown").split(",")[0].strip()
            bucket_key = f"{ip}|{rule['prefix']}"
            now = time.time()
            cutoff = now - float(rule["window_sec"])
            with _RATE_LIMIT_LOCK:
                hits = _RATE_LIMIT_BUCKETS.get(bucket_key, [])
                hits = [t for t in hits if t >= cutoff]
                if len(hits) >= int(rule["max_requests"]):
                    abort(429)
                hits.append(now)
                _RATE_LIMIT_BUCKETS[bucket_key] = hits

    # Gjenopprett tilgang også når lokale sesjonsfiler forsvinner ved deploy.
    # Registreres etter bot-sjekken, men før tilgangssperren.
    remembered_access = RememberAccess(
        app, SITE_ACCESS_CODE, secure=SITE_BASE_URL.startswith("https://")
    )

    # --- Tilgangskode: forsiden er åpen, alt annet krever kode ---
    @app.before_request
    def require_access_code():
        # Sperren er av hvis ingen kode er konfigurert.
        if not SITE_ACCESS_CODE:
            return None
        # Allerede innlogget i denne sesjonen.
        if session.get("access_granted"):
            return None
        # Maskin-til-maskin: slipp gjennom gyldig opplastings-token
        # (den automatiske jobben har ingen sesjon/innlogging).
        if upload_token_valid():
            return None
        # Åpne stier (forside, login, statiske filer osv.).
        if _is_public_path(request.path or "/"):
            return None
        # API-kall fra en side (fetch) kan ikke følge en redirect til innloggingen; da ville
        # de fått HTML og trodd det gikk bra. Svar 401 med JSON i stedet. Skjer typisk etter en
        # utlogging eller utløpt innlogging.
        if request.method != "GET" and "/api/" in (request.path or ""):
            return jsonify({"error": "Du er logget ut. Last siden på nytt, logg inn og prøv igjen."}), 401
        # Send til innlogging, og husk hvor brukeren egentlig skulle.
        nxt = (request.full_path or request.path or "/").rstrip("?")
        return redirect(url_for("login", next=nxt))

    # --- robots.txt for å be botter holde seg unna ---
    @app.route("/robots.txt")
    def robots_txt():
        lines = [
            "User-agent: SemrushBot",
            "Disallow: /",
            "",
            "User-agent: AhrefsBot",
            "Disallow: /",
            "",
            "User-agent: MJ12bot",
            "Disallow: /",
            "",
            "User-agent: *",
            "Disallow: /bolig/priser-sted/",
            "Disallow: /bolig/priser-gate/",
            # Værsidene er åpne og bør indekseres, men *-kart-endepunktene er
            # bare iframe-innhold: de har ingen verdi som søketreff, og hvert
            # treff koster et Frost-oppslag. Tile-proxyen likedan.
            *_VER_KART_DISALLOW,
            "",
            "User-agent: Googlebot",
            "Allow: /",
            # Googlebot ignorerer "*"-gruppa når den har sin egen, så
            # sperrene må gjentas her for å ha effekt på den største crawleren.
            *_VER_KART_DISALLOW,
            "",
            f"Sitemap: {SITE_BASE_URL}/sitemap.xml",
        ]
        return Response("\n".join(lines), mimetype="text/plain")

    # --- sitemap.xml over sidene som faktisk er offentlige ---
    @app.route("/sitemap.xml")
    def sitemap_xml():
        """Sitemap over de offentlige sidene.

        ``_is_public_path`` kjøres som sikkerhetsnett, så en side som er bak
        tilgangskoden aldri kan havne i sitemapet ved en feil - da ville vi
        invitert Google til en lang rekke redirects til /login.

        Bare <loc> tas med. Google ignorerer <changefreq> og <priority>, og
        en <lastmod> vi ikke kan regne ut riktig er verre enn ingen.
        """
        linjer = ['<?xml version="1.0" encoding="UTF-8"?>',
                  '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">']
        for sti in _SITEMAP_SIDER:
            if not _is_public_path(sti):
                continue
            # Værsidene har eget sitemap på værdomenet (se vaer_domene.py).
            if REDIRECT_FRA_HOVED and (sti == "/ver" or sti.startswith("/ver/")):
                continue
            linjer.append(f"  <url><loc>{escape(SITE_BASE_URL + sti)}</loc></url>")
        linjer.append("</urlset>")
        return Response("\n".join(linjer), mimetype="application/xml")

    # Registrer seksjonene (blueprints)
    app.register_blueprint(bolig_bp)
    app.register_blueprint(fritids_bp)
    app.register_blueprint(bil_bp)
    app.register_blueprint(innbytte_leads_bp)
    # Offentlig alias som gjenbruker nøyaktig samme beregningsmotor som /bil/innbytte.
    app.add_url_rule(
        "/innbytte",
        endpoint="public_innbytte",
        view_func=bil_innbytte_side,
        methods=["GET", "POST"],
        strict_slashes=False,
    )
    app.register_blueprint(bil_prisanalyse_bp)
    app.register_blueprint(bil_import_bp, url_prefix="/bil/import")
    app.register_blueprint(import_radar_bp)
    app.register_blueprint(gemini_bp)
    app.register_blueprint(ver)
    app.register_blueprint(weather_comparison)
    app.register_blueprint(vaer_varsel)
    app.register_blueprint(handler_bp)
    app.register_blueprint(regnskap_bp)
    app.register_blueprint(portfolio_rebalancer_bp)
    app.register_blueprint(kvamskogen_bp)
    app.register_blueprint(kvamskogen_sommer_bp)
    app.register_blueprint(sno_bp)
    app.register_blueprint(kart_bp)
    app.register_blueprint(hormuz_bp)
    app.register_blueprint(flypriser_bp)
    app.register_blueprint(aksjonaer_bp)
    app.register_blueprint(shipping_bp)
    app.register_blueprint(media_mentions_bp)
    app.register_blueprint(newsweb_bp)
    app.register_blueprint(ferie_bp)
    app.register_blueprint(skatt_bp)
    app.register_blueprint(tv_bp)

    # Start bakgrunnsjobb som prefetcher snødybde for hele Norge
    start_warmup()

    # Forhåndsberegn vær-stasjonsmetrikker i bakgrunnen for å gjøre
    # /ver/min-temp (og senere /ver/vind, /ver/nedbor) raskt.
    start_station_metrics_warmup()

    # "Norge i tall" på /ver/klima: rekordene for hele landet hentes i
    # bakgrunnen (målinger hver halvtime, varsel hver time).
    start_klima_norge_warmup()
    from scripts.snow_grid import register as register_snow_grid
    register_snow_grid(app)

    # Lange serier (Bergen siden 1861): nye dager og temperatur bakover fra Frost.
    start_historikk_warmup()

    # Bilradar-warmup deaktivert midlertidig: 150 MB-modellen forårsaket
    # OOM-loop på 2 GB-instansen. Aktiveres igjen når modellen er retrent
    # med høyere MIN_OBS_L1 og lavere max_iter (~30-40 MB komprimert).
    # start_bilradar_warmup()



    # -----------------------
    # Forside / generelle sider
    # -----------------------
    @app.route("/")
    def forside():
        return render_template("landing_page.html")

    @app.route("/login", methods=["GET", "POST"])
    def login():
        # Ingen kode konfigurert => ingen sperre, send til forsiden.
        if not SITE_ACCESS_CODE:
            return redirect("/")
        if session.get("access_granted"):
            return redirect(_safe_next(request.args.get("next")) or "/")

        error = None
        next_url = _safe_next(request.values.get("next")) or ""
        if request.method == "POST":
            code = (request.form.get("code") or "").strip()
            if code and secrets.compare_digest(code, SITE_ACCESS_CODE):
                return remembered_access.logged_in(
                    redirect(_safe_next(request.form.get("next")) or "/"),
                    remember=request.form.get("remember") == "1",
                )
            error = "Feil kode. Prøv igjen."
        return render_template(
            "login.html",
            error=error,
            next_url=next_url,
            contact=SITE_ACCESS_CONTACT,
            remember_days=REMEMBER_DAYS,
        )

    @app.route("/logout")
    def logout():
        return remembered_access.logged_out(redirect("/"))

    @app.route("/jobb/")
    def jobb_side():
        return render_template("jobb_analyse.html")

    @app.route("/strom")
    def strom():
        return redirect("/stromdash/")


    # Dash-apper: init i bakgrunnen for å unngå treg oppstart/forside-timeout
    def _init_dash_async() -> None:
        try:
            create_dash_app(app)
        except Exception as exc:
            app.logger.exception("Dash-init feilet: %s", exc)

    threading.Thread(target=_init_dash_async, daemon=True).start()

    def _start_shipping_async() -> None:
        try:
            start_shipping_streamlit()
        except Exception as exc:
            app.logger.exception("Shipping Streamlit-oppstart feilet: %s", exc)

    threading.Thread(target=_start_shipping_async, daemon=True).start()

    # Værseksjonen på eget domene (blirdetfint.no). Ligger ytterst, slik at
    # tilgangssperre og rate-limit ser den interne /ver-stien.
    app.wsgi_app = VaerDomeneMiddleware(
        app.wsgi_app,
        sitemap_sider=_SITEMAP_SIDER,
        robots_disallow=_VER_KART_DISALLOW,
    )

    return app


app: Optional[Flask] = create_app()

if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", 5000)),
        debug=False,
        threaded=True,
    )
