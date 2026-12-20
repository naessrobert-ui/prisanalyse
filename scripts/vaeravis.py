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


def nyheter(sider):
    """Velg ulike vinkler på varsel, observasjoner og ukesutsikter."""
    saker = []
    brukt = set()
    for k in ("neste", "sist", "uke"):
        if k not in sider:
            continue
        p, _, tekst, tid = sider[k]
        frem = k != "sist"
        def verdi(felt):
            return (p.get(felt) or {}).get("v", 0)
        valg = []
        if verdi("vind") >= 30:
            valg.append("vind")
        if verdi("vaat") >= (100 if k == "uke" else 40):
            valg.append("vaat")
        if k == "neste" and p.get("varm") and p.get("kald") and verdi("varm")-verdi("kald") >= 15:
            valg.append("kald")
        valg += {"neste": ["sol", "varm", "vaat"], "sist": ["vaat", "vind", "kald"],
                 "uke": ["sol", "sno", "varm"]}[k] + list(FELT)
        kandidater = [i for i in valg if p.get(i) and (i in ("varm", "kald") or verdi(i)>0)]
        if not kandidater:
            continue
        felt = next((i for i in kandidater if i not in brukt), kandidater[0])
        brukt.add(felt)
        x = p[felt]
        sted = x["sted"]
        navn, enhet = FELT[felt]
        if x.get("nysno"):
            navn = "Mest nysnø"
        v = tall(x["v"])
        verb = "kan få" if frem else "fikk"
        title = {
            "varm": f"Varmest i {sted} med {v} grader",
            "kald": f"Ned i {v} grader i {sted}",
            "vind": f"Vindkast på {v} m/s i {sted}",
            "vaat": f"{sted} {verb} {v} mm nedbør",
            "sol": f"{sted} {verb} {v} timer med sol",
            "sno": f"{sted} kan få {v} cm nysnø" if frem else f"{v} cm snø på bakken i {sted}",
        }[felt]
        rader = [(sted, x["v"])] + [(t[0], t[1]) for t in x.get("topp", [])]
        intro = p.get("lead", "")
        if felt == "kald" and k == "neste" and p.get("varm") and verdi("varm")-verdi("kald") >= 15:
            title = f"{tall(verdi('varm')-verdi('kald'))} graders forskjell mellom {sted} og {p['varm']['sted']}"
            intro = (f"Mens temperaturen kan synke til {v} grader i {sted}, "
                     f"kan den nå {tall(verdi('varm'))} grader i {p['varm']['sted']} de neste 24 timene.")
            tekst = " ".join(tekst.split(". ")[2:]) or p.get("lead", "")
        elif len(rader) > 1:
            intro = (f"{sted} ligger øverst på listen for «{navn.lower()}». "
                     f"På neste plass følger {rader[1][0]} med {tall(rader[1][1])} {enhet}.")
        if felt=="sol" and frem:
            tekst = "Soltimene er beregnet fra varslet skydekke. " + tekst
        dato = p.get("datoer", {}).get(felt, "")
        saker.append(dict(id="sak-"+k, type=felt, period=k, title=title, intro=intro,
                          label=f"Døgnmåling {dato}" if not frem and dato else PERIODER[k], time=tid, heading=navn+" "+dato,
                          text=tekst, rows=rader, unit=enhet, note=p.get("lead",""),
                          source="Yr" if frem else "Frost"))
    return saker


KILDE = {"neste": "Yr", "uke": "Yr", "sist": "Frost", "mnd": "Frost", "aar": "Frost", "live": "nedbørskartet"}


def fra_redaksjon(red):
    """Gjør redaksjonens saker om til formen malen bruker."""
    from scripts.vaer_redaksjon import PERIODER as RP

    def mal(sid):
        s = red["saker"][sid]
        label = RP.get(s["periode"], "")
        if s.get("landsdel"):
            label += " · " + s["landsdel"]
        return dict(id="sak-" + sid, type=s.get("scene") or "vaat", period=s["periode"] if s["periode"] in PERIODER else "sist",
                    title=s["overskrift"], intro=s["ingress"], text=s.get("tekst", ""), rows=s.get("rader") or [],
                    unit=s.get("enhet", ""), heading=s.get("heading") or "", note="", label=label,
                    time=red.get("laget_tekst", ""), source=KILDE.get(s["periode"], "Yr og Frost"),
                    desk=s["desk"], landsdel=s.get("landsdel", ""), by=s.get("by"))
    saker = [mal(i) for i in red.get("rekkefolge", []) if i in red.get("saker", {})]
    rundt = [(d, mal(i)) for d, i in red.get("landet_rundt", {}).items() if i in red.get("saker", {})]
    alle = {s["id"]: s for s in saker + [m for _, m in rundt]}
    strom = [dict(x, lenke="#sak-" + x["id"] if "sak-" + x["id"] in alle else "#tall")
             for x in red.get("strom", [])[:12]]
    return saker, rundt, list(alle.values()), strom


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
    regn = data.get("regn24")
    if regn and 0 <= naa.timestamp() - regn["slutt"] < 5400:
        regn = dict(regn, tid=datetime.fromtimestamp(regn["slutt"], OSLO).strftime("%d.%m. kl. %H"))
    else:
        regn = None
    saker, rundt, lesbare, strom, red = nyheter(sider), [], None, [], {}
    try:
        from scripts import vaer_redaksjon
        red = vaer_redaksjon.forside(data) if sider else {}
        if red.get("rekkefolge"):
            saker, rundt, lesbare, strom = fra_redaksjon(red)
    except Exception:
        current_app.logger.exception("Værredaksjonen feilet, bruker enkel forside")
    svar = make_response(render_template("ver/vaeravis.html", sider=sider, regn=regn, saker=saker, felt=FELT,
        rundt=rundt, lesbare=lesbare or saker, strom=strom, byer=red.get("byer") or [],
        red_kilde=red.get("kilde"), red_tid=red.get("laget_tekst"),
        perioder=PERIODER, tall=tall, dag=dag, igaar=dag-timedelta(days=1),
        maal=dag+timedelta(days=1 if naa.hour < 21 else 2), fasit=fasit,
        historie=historiske, fakta=fakta, avvik=data.get("uvanlig", []) if "mnd" in sider else []))
    svar.headers["Cache-Control"] = "no-store"
    return svar
