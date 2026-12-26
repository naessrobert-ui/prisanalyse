"""Prisanalyse: existing 2025 salary/pension decomposition, reused for portal rows.
Same parameters and inverse-tax algorithm as the existing Skatt model.
No tax data written. No estimate from ownership alone.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from math import isfinite
@dataclass
class Aar:
    alm_sats: float                    # skatt på alminnelig inntekt (kommune+fylke+felles)
    personfradrag: int                 # klasse 1
    trinn: list                        # [(innslagspunkt, sats), ...]
    trygd_lonn: float                  # mellomsats
    trygd_pensjon: float               # lav sats (også lønn for <17 og >69 år)
    trygd_nedre_grense: int
    mf_lonn_sats: float                # minstefradrag lønn
    mf_lonn_maks: int
    mf_pensjon_sats: float             # minstefradrag pensjon
    mf_pensjon_maks: int
    formue_bunnfradrag: int
    formue_sats: float                 # samlet kommune + stat, trinn 1
    formue_trinn2_grense: float | None = None
    formue_trinn2_sats: float | None = None
    utbytte_faktor: float = 1.0        # oppjusteringsfaktor for utbytte
    usikker: list = field(default_factory=list)  # parametre som bør dobbeltsjekkes


P = {
    2025: Aar(0.22, 108_550, [(217_400, 0.017), (306_050, 0.040), (697_150, 0.137), (942_400, 0.167), (1_410_750, 0.177)],
              0.077, 0.051, 99_650, 0.46, 92_000, 0.40, 73_150,
              1_760_000, 0.010, 20_700_000, 0.011, utbytte_faktor=1.72),
}
PENSJONSFRADRAG = {2025: (36_000, 276_400, 0.167, 422_950, 0.06)}

def pensjonsfradrag(pi: float, aar: int) -> float:
    maks, g1, s1, g2, s2 = PENSJONSFRADRAG[aar]
    ned = s1 * max(0.0, min(pi, g2) - g1) + s2 * max(0.0, pi - g2)
    return max(0.0, maks - ned)


# ---------------------------------------------------------------------------
# Skattefunksjoner
# ---------------------------------------------------------------------------

def formuesskatt(formue: float, p: Aar) -> float:
    if formue <= p.formue_bunnfradrag:
        return 0.0
    if p.formue_trinn2_grense and formue > p.formue_trinn2_grense:
        return ((p.formue_trinn2_grense - p.formue_bunnfradrag) * p.formue_sats
                + (formue - p.formue_trinn2_grense) * p.formue_trinn2_sats)
    return (formue - p.formue_bunnfradrag) * p.formue_sats


def trinnskatt(pi: float, p: Aar) -> float:
    skatt = 0.0
    for i, (grense, sats) in enumerate(p.trinn):
        neste = p.trinn[i + 1][0] if i + 1 < len(p.trinn) else float("inf")
        if pi > grense:
            skatt += (min(pi, neste) - grense) * sats
    return skatt


def trygdeavgift(pi: float, sats: float, p: Aar) -> float:
    if pi <= p.trygd_nedre_grense:
        return 0.0
    return min(pi * sats, 0.25 * (pi - p.trygd_nedre_grense))


def skatt_personinntekt(pi: float, sats: float, p: Aar) -> float:
    return trygdeavgift(pi, sats, p) + trinnskatt(pi, p)


def minstefradrag(pi: float, pensjon: bool, p: Aar) -> float:
    if pensjon:
        return min(pi * p.mf_pensjon_sats, p.mf_pensjon_maks)
    return min(pi * p.mf_lonn_sats, p.mf_lonn_maks)


def marginal_personinntekt(pi: float, sats: float, p: Aar) -> float:
    """Marginal skatt på personinntekt (trygd + trinn) - brukes til å vise følsomhet."""
    return (skatt_personinntekt(pi + 1000, sats, p) - skatt_personinntekt(pi, sats, p)) / 1000


def los_personinntekt(rest: float, sats: float, p: Aar, aar: int | None = None,
                      pensjon: bool = False) -> float:
    """Finn personinntekt slik at trygdeavgift + trinnskatt (- pensjonsfradrag) = rest.
    Funksjonen er stigende i personinntekt, så løsningen er entydig (bisection)."""
    def g(pi):
        v = skatt_personinntekt(pi, sats, p)
        return v - pensjonsfradrag(pi, aar) if pensjon else v
    if rest <= g(0.0):
        return 0.0
    lo, hi = 0.0, 1e11
    for _ in range(200):
        mid = (lo + hi) / 2
        if g(mid) < rest:
            lo = mid
        else:
            hi = mid
        if hi - lo < 0.5:
            break
    return (lo + hi) / 2


# ---------------------------------------------------------------------------
# Dekomponering av én observasjon
# ---------------------------------------------------------------------------

def dekomponer(aar: int, alder: int | None, formue: float, inntekt: float, skatt: float,
               pensjon_fra_alder: int = 67, utbytteandel: float = 1.0) -> dict:
    """
    VIKTIG: Skattelistenes "inntekt" er alminnelig inntekt FØR oppjustering av utbytte og
    aksjegevinster (testet mot data: skatt/inntekt for kapitaleiere = 22 % x faktor fra 2016).
    Modellert skatt er derfor
        formuesskatt + sats*(inntekt - personfradrag)
        + sats*(faktor-1)*utbytteandel*max(0, netto kapital)      <- oppjusteringen
        + trygdeavgift + trinnskatt (- pensjonsfradrag)
    der netto kapital = inntekt - personinntekt + minstefradrag.
    utbytteandel = andel av netto kapitalinntekt som er utbytte/aksjegevinst (default 1,0).
    Fra 2016 er funksjonen ikke alltid stigende i personinntekt, så det kan finnes flere
    løsninger. Alle finnes; valgt løsning: minste for pensjonister, største ellers.
    """
    if aar not in P:
        raise ValueError(f"Inntektsår {aar} mangler parametre (støttet: {min(P)}-{max(P)})")
    p = P[aar]
    flagg = []

    pensjon = alder is not None and alder >= pensjon_fra_alder
    lav_sats = pensjon or (alder is not None and (alder < 17 or alder > 69))
    trygd_sats = p.trygd_pensjon if lav_sats else p.trygd_lonn
    if pensjon:
        flagg.append(f"alder>={pensjon_fra_alder}: personinntekt tolket som pensjon")
    if alder is None:
        flagg.append("alder mangler: antatt lønnstaker 17-69 år")

    f_skatt = formuesskatt(formue, p)
    alm_skatt = p.alm_sats * max(0.0, inntekt - p.personfradrag)
    ekstra_sats = p.alm_sats * (p.utbytte_faktor - 1) * utbytteandel

    def deler(pi):
        mf = minstefradrag(pi, pensjon, p)
        kap = inntekt - pi + mf
        utb = ekstra_sats * max(0.0, kap)
        pers = skatt_personinntekt(pi, trygd_sats, p)
        pfr = pensjonsfradrag(pi, aar) if pensjon else 0.0
        return mf, kap, utb, pers, pfr

    def d(pi):
        _, _, utb, pers, pfr = deler(pi)
        return f_skatt + alm_skatt + utb + pers - pfr - skatt

    def bisect(lo, hi, dlo):
        for _ in range(60):
            mid = (lo + hi) / 2
            dm = d(mid)
            if (dm < 0) == (dlo < 0):
                lo, dlo = mid, dm
            else:
                hi = mid
            if hi - lo < 1:
                break
        return (lo + hi) / 2

    # Rutenett der funksjonen kan snu, deretter stigende (bisection) over det
    gmax = 1_200_000.0
    rutenett = [0.0] + [25_000.0 * i for i in range(1, 49)] if ekstra_sats > 0 else [0.0, gmax]
    rotter = []
    forrige_p, forrige_d = rutenett[0], d(rutenett[0])
    d0 = forrige_d
    for x in rutenett[1:]:
        dx = d(x)
        if (dx < 0) != (forrige_d < 0):
            rotter.append(bisect(forrige_p, x, forrige_d))
        forrige_p, forrige_d = x, dx
    if forrige_d < 0:
        hi = max(gmax * 2, skatt / 0.08 + 1_000_000)
        while d(hi) < 0:
            hi *= 2
        rotter.append(bisect(gmax, hi, forrige_d))

    if not rotter and utbytteandel > 0 and ekstra_sats > 0:
        # Skatten er lavere enn om all kapitalinntekt var utbytte, selv med lønn = 0.
        # Finn hvor stor andel utbytte som gir riktig skatt med lønn = 0.
        mf0, kap0, utb0, pers0, pfr0 = deler(0.0)
        andel = (skatt - f_skatt - alm_skatt - pers0 + pfr0) / (ekstra_sats / utbytteandel * max(kap0, 1.0))
        if 0.5 <= andel < utbytteandel - 1e-9 and not pensjon:
            d2 = dekomponer(aar, alder, formue, inntekt, skatt, pensjon_fra_alder, min(1.0, andel))
            d2["flagg"] = ((d2["flagg"] + " | ") if d2["flagg"] else "") + \
                f"lønn ca. 0: skatten tilsvarer at {andel:.0%} av kapitalinntekten er utbytte/gevinst"
            d2["utbytteandel_brukt"] = round(min(1.0, andel), 3)
            return d2
        # Ellers: kapitalinntekten er trolig mest renter o.l. (typisk pensjonister med bankinnskudd)
        d2 = dekomponer(aar, alder, formue, inntekt, skatt, pensjon_fra_alder, 0.0)
        d2["flagg"] = ((d2["flagg"] + " | ") if d2["flagg"] else "") + \
            "skatten passer ikke med utbytte: kapitalinntekt antatt å være renter o.l."
        return d2
    if not rotter:
        pi = 0.0
        flagg.append("skatt lavere enn modellert (kreditfradrag for utenlandsk skatt, ektefelle, "
                     "Finnmark, BSU, lavere utbytteandel e.l.): personinntekt satt til 0")
    else:
        pi = min(rotter) if pensjon else max(rotter)
        if max(rotter) - min(rotter) > 50_000:
            flagg.append(f"flere løsninger: personinntekt {round(min(rotter)):,}-{round(max(rotter)):,}"
                         .replace(",", " "))
    if 0 < pi <= p.trygd_nedre_grense * 1.5:
        flagg.append("lav personinntekt: usikkert estimat")

    mf, kapital, utb, pers, pfr = deler(pi)
    avvikende = kapital < -(1_000_000 + 0.2 * max(inntekt, 0))
    if avvikende:
        flagg.append("AVVIKENDE: skatten er langt høyere enn inntekt og formue tilsier "
                     "(etterberegning, utflyttingsskatt e.l.)")
    elif kapital < -10_000:
        flagg.append("negativ netto kapital/andre poster: renter/fradrag > kapitalinntekt")

    helning = abs(d(pi + 1000) - d(pi)) / 1000
    if helning < 0.03:
        flagg.append("svak identifikasjon: lønn og utbytte skattlegges nesten likt her")
    kontroll = f_skatt + alm_skatt + utb + pers - pfr

    return {
        "formuesskatt": round(f_skatt),
        "skatt_alminnelig_inntekt": round(alm_skatt),
        "skatt_oppjustering_utbytte": round(utb),
        "rest_skatt_personinntekt": round(skatt - f_skatt - alm_skatt - utb),
        "personinntekt_est": round(pi),
        "utbytteandel_brukt": utbytteandel,
        "personinntekt_min": round(min(rotter)) if rotter else 0,
        "personinntekt_maks": round(max(rotter)) if rotter else 0,
        "trygdeavgift_est": round(trygdeavgift(pi, trygd_sats, p)),
        "trinnskatt_est": round(trinnskatt(pi, p)),
        "minstefradrag_est": round(mf),
        "pensjonsfradrag_est": round(pfr),
        "netto_kapital_og_andre_poster": round(kapital),
        "utbytte_faktor": str(p.utbytte_faktor).replace(".", ","),  # komma for norsk Excel
        # inntekt i skattelisten er før oppjustering, så kapitalposten er i faktiske kroner
        "utbytte_hvis_alt_er_utbytte": round(kapital) if kapital > 0 else 0,
        # 1 000 kr uforklart skatt gir så mye feil i personinntekt:
        "folsomhet_pi_per_1000_skatt": round(1000 / helning) if helning > 0 else "",
        # Hvor stor del av skatten som forklares av lønn/pensjon. Under 10 % = lønnsestimatet
        # bestemmes av små avvik og er lite pålitelig.
        "andel_skatt_fra_personinntekt": round((pers - pfr) / skatt, 3) if skatt > 0 else None,
        # 1 = lønnsestimatet er rimelig sikkert (>=10 % av skatten fra lønn, ikke avvikende)
        "lonn_palitelig": int(skatt > 0 and (pers - pfr) / skatt >= 0.10 and not avvikende),
        "kontroll_modellskatt": round(kontroll),
        "avvik_mot_utlignet": round(skatt - kontroll),
        "flagg": " | ".join(flagg),
    }

def select_wage(birth, stored, owner_wages, rows, ambiguous=False):
    """Preserve existing model values; fill remaining only from coherent tax data."""
    if ambiguous:
        return None, "Flere kandidater; lønn ikke estimert.", "missing"
    official = {round(float(x)) for x in stored if x is not None}
    if len(official) == 1:
        return next(iter(official)), "Eksisterende skattelistemodell (personinntekt, inkl. eventuell pensjon).", "stored"
    if len(official) > 1:
        return None, "Motstridende lønnsestimater i skattelistene.", "conflict"
    wages = {round(float(x)) for x in owner_wages if x is not None}
    if len(wages) == 1:
        return next(iter(wages)), "Eksisterende eiermodell (personinntekt).", "stored"
    if len(wages) > 1:
        return None, "Motstridende lønnsestimater i personindeksen.", "conflict"
    # Do not splice a complete tax record from unrelated partial or conflicting rows.
    fields = ("income", "wealth", "tax")
    values = [{r.get(k) for r in rows if r.get(k) is not None} for k in fields]
    if any(len(v) > 1 for v in values):
        return None, "Motstridende skattelistetall; ikke beregnet.", "conflict"
    triple = next((tuple(r.get(k) for k in fields) for r in rows
                   if all(r.get(k) is not None for k in fields)), None)
    if triple is None:
        return None, "Mangler komplett inntekt, formue og skatt; lønn kan ikke utledes.", "missing"
    income, wealth, tax = map(float, triple)
    if not all(isfinite(x) for x in (income, wealth, tax)) or tax < 0:
        return None, "Ugyldig skattegrunnlag.", "missing"
    age = 2025 - birth if birth is not None else None
    d = dekomponer(2025, age, wealth, income, tax)
    note = "Beregnet fra inntekt, formue og fastsatt skatt i 2025 med eksisterende skatteinversjon. Personinntekt (lønn/pensjon), ikke dokumentert lønn."
    if d['flagg']:
        note += " " + d['flagg']
    if birth is None or not d['lonn_palitelig'] or abs(d['avvik_mot_utlignet']) > 100 or 'flere løsninger' in d['flagg']:
        note += " Usikkert anslag."
        method = "uncertain"
    else:
        method = "calculated"
    return d['personinntekt_est'], note, method
