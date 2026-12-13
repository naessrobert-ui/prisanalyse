"""Væravisen leser eksisterende mellomlagre. Alle datoer er norske."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from math import isfinite
from flask import current_app, render_template, make_response

OSLO = ZoneInfo("Europe/Oslo")
PERIODER = {"neste": "Neste døgn", "sist": "Siste målinger", "uke": "Neste uke",
            "mnd": "Denne måneden", "aar": "Hittil i år"}
FELT = {"varm": ("Varmest", "°C"), "kald": ("Kaldest", "°C"),
        "vaat": ("Mest nedbør", "mm"), "vind": ("Sterkeste kast", "m/s"),
        "sol": ("Mest sol", "t"), "sno": ("Snødybde", "cm")}


def tall(x):
    return f"{x:.1f}".replace(".", ",").replace("-", "−")


def sak(k, p):
    frem = k in ("neste", "uke")
    a, b, r, w = (p.get(i) for i in ("varm", "kald", "vaat", "vind"))
    if k == "sist" and len(set(p.get("datoer", {}).get(i) for i in ("varm", "kald", "vaat", "vind") if p.get(i))) > 1:
        return "De siste målingene fra Norge", "Stasjonene har levert tall for ulike døgn. Se datoene i topplistene."
    tittel = "Været i Norge"
    tekst = []
    if a and b:
        diff = a["v"] - b["v"]
        tittel = f"{tall(diff)} grader mellom ytterpunktene"
        verb = "ventes" if frem else "ble det målt"
        tekst.append(f"I {a['sted']} {verb} {tall(a['v'])} °C på det varmeste. "
                     f"I {b['sted']} {verb} {tall(b['v'])} °C på det kaldeste.")
    if r and r["v"] > 0:
        if frem:
            tekst.append(f"Mest nedbør er ventet i {r['sted']}, med {tall(r['v'])} mm.")
        else:
            tekst.append(f"{r['sted']} fikk mest nedbør med {tall(r['v'])} mm.")
        if k in ("neste", "sist") and r["v"] >= 40:
            tittel = f"{tall(r['v'])} mm {'ventet' if frem else 'målt'} i {r['sted']}"
    if w:
        tekst.append(f"Sterkeste vindkast {'ventes' if frem else 'ble målt'} i "
                     f"{w['sted']}, med {tall(w['v'])} m/s.")
        if k in ("neste", "sist") and w["v"] >= 30:
            tittel = f"Vindkast på {tall(w['v'])} m/s i {w['sted']}"
    return tittel, " ".join(tekst)


def arkiv(df, dag):
    """Sammenlign gårsdagen med tidligere år ved samme stasjon."""
    dato = dag - timedelta(days=1)
    ut = []
    samme = df[(df.index.month == dato.month) & (df.index.day == dato.day)
               & (df.index.year <= dato.year)]
    for kol, navn, enhet, fortegn in [('rr', 'Mest nedbør', 'mm', 1),
                                      ('tmax', 'Varmest', '°C', 1),
                                      ('tmin', 'Kaldest', '°C', -1)]:
        serie = samme.loc[samme.stasjon == 'SN50540', kol].dropna()
        serie = serie[serie.map(isfinite)]
        tidligere = serie[serie.index.year < dato.year]
        if tidligere.index.year.nunique() < 20:
            continue
        beste = (tidligere * fortegn).idxmax()
        verdi = tidligere.loc[beste]
        siste = serie[serie.index.year == dato.year]
        status = "Venter på måling"
        if len(siste):
            x = siste.iloc[0]
            endring = round((x - verdi) * fortegn, 1)
            status = ("Ny topp i serien" if endring > 0 else
                      "Tangering" if endring == 0 else "Ingen ny topp")
            status += f" · {tall(x)} {enhet}"
        ut.append(dict(navn=navn, verdi=tall(verdi), enhet=enhet, aar=beste.year,
                       antall=len(tidligere), status=status))
    fasit = {}
    for tid, rad in df.tail(45).iterrows():
        if tid.date() < dag and rad.stasjon == 'SN50540':
            verdier = [rad[k] for k in ('tmax', 'tmin', 'rr')]
            if all(isfinite(v) for v in verdier):
                fasit[tid.date().isoformat()] = [round(float(x), 1) for x in verdier]
    regn = samme.loc[samme.stasjon == "SN50540", "rr"].dropna()
    regn = regn[regn.index.year < dato.year]
    fakta = None
    if len(regn) >= 20:
        fakta = {"antall": len(regn), "vaate": int((regn >= 1).sum()),
                 "fra": int(regn.index.year.min()), "til": int(regn.index.year.max())}
    return ut, fasit, fakta


def vis():
    from scripts import klima_norge, historikk
    naa = datetime.now(OSLO)
    dag = naa.date()
    data, historiske, fasit, fakta = {}, [], {}, None
    try:
        data = klima_norge.hent()
    except Exception:
        current_app.logger.exception("Mangler nasjonale værdata")
    try:
        historiske, fasit, fakta = arkiv(historikk.hent("bergen"), dag)
    except Exception:
        current_app.logger.exception("Mangler Bergen-serien")
    sider = {}
    for k in PERIODER:
        p = data.get(k)
        ts = (data.get("_oppdatert") or {}).get(k)
        if not p or not ts:
            continue
        alder = naa.timestamp() - ts
        if alder > dict(neste=4, uke=6, sist=12, mnd=24, aar=48)[k]*3600:
            continue
        sider[k] = (p, *sak(k, p), datetime.fromtimestamp(ts, OSLO).strftime("%d.%m kl. %H.%M"))
    svar = make_response(render_template("ver/vaeravis.html", sider=sider, felt=FELT,
        perioder=PERIODER, tall=tall, dag=dag, igaar=dag-timedelta(days=1),
        maal=dag+timedelta(days=1 if naa.hour < 21 else 2), fasit=fasit,
        historie=historiske, fakta=fakta, avvik=data.get("uvanlig", []) if "mnd" in sider else []))
    svar.headers["Cache-Control"] = "no-store"
    return svar
