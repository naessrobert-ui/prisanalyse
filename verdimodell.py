"""Verdimodell for unoterte aksjeposter (eiertall på /skatt).

Aksjeverdi for et selskap:

    verdi = max(bokført EK, m x normalisert driftsresultat - netto rentebærende gjeld
                            + sum(eierandel x verdi av eide selskaper))

* Driftsresultatet er medianen av inntil tre år (valgt år og de to før), og
  valgt år må finnes. Medianen gjør at ett år med engangsgevinst ikke slår
  gjennom. Negativt driftsresultat gir driftsverdi 0.
* Netto rentebærende gjeld er anslått som langsiktig gjeld - bankinnskudd -
  kortsiktige investeringer. Brreg skiller ikke rentebærende gjeld fra annen
  gjeld, så utsatt skatt og pensjoner telles med.
* Eide selskaper (fra aksjonærregisteret, eier med orgnr) verdsettes på samme
  måte, nedenfra og opp. Holdingselskaper får dermed verdien av det de eier,
  ikke bare aksjene til kostpris. Sirkulært eierskap brytes.
* Banker og forsikring verdsettes til bokført EK, fordi gjelden der er
  innskudd og forsikringsforpliktelser, ikke finansiering.
* Holding- og investeringsselskaper (næringskode 64 og 66) får ingen
  driftsverdi: driftsresultatet der er ofte gevinster på investeringer.
  De verdsettes til bokført EK eller det de eier via gjennomlys.
* Bokført EK er gulv. Det overvurderer selskaper som taper penger, men gir en
  forsiktig rangering.

Konservariant (bruk_konsern=True): har et selskap konsernregnskap, verdsettes
det på konserntallene, og gjennomlyset stopper der, fordi datterselskapene
allerede er med. Medeieres andel av datterselskaper eid over 50 % og under
100 % trekkes fra (minoritet), og tilknyttede selskaper (eid 50 % eller
mindre, ikke konsolidert) legges til med eierandel. Bare direkte eide
selskaper i det norske aksjonærregisteret er med i disse justeringene.

Enhetskontroll: Noen regnskap hos Brreg har ett år med tall som er 1000
ganger for store (rapportert i kroner der det skulle vært tusen kroner, eller
omvendt). Er EK over ENHETSGRENSE og 300-3000 ganger større enn året før, eller
enn konsernets EK samme år, deles alle tall for det året på 1000. Se
skaler_enhetsfeil().

Modulen har ingen databasekall og kan testes alene.
"""
from __future__ import annotations

from dataclasses import dataclass, field

MULTIPPEL_STANDARD = 7.0
# Næringskode (prefiks) -> EV/EBIT. Lengste prefiks vinner. None = bare bokført EK.
MULTIPPEL_NAERING: dict[str, float | None] = {
    "68": 14.0,      # eiendom: historisk kost i balansen, driftsresultat før renter
    "64": 0.0,       # holding og investering: ingen driftsverdi, bare EK/gjennomlys
    "66": 0.0,       # finansiell tjenesteyting/forvaltning: som over
    "64.1": None,    # banker
    "65": None,      # forsikring og pensjon
}
# Verdsettelsesrabatt for aksjer i formuesskatten (andel som trekkes fra).
SKATTERABATT_AKSJER = {2023: 0.20, 2024: 0.20, 2025: 0.20}
MAKS_DYBDE = 8
NORMALISERINGSAAR = 3
ENHETSGRENSE = 10e9          # EK over 10 mrd vurderes for enhetsfeil
ENHETSFAKTOR = (300, 3000)   # forhold til året før / konsernet som tyder på 1000x


def multippel(naeringskode: str | None) -> float | None:
    kode = (naeringskode or "").strip()
    treff = [p for p in MULTIPPEL_NAERING if kode.startswith(p)]
    if not treff:
        return MULTIPPEL_STANDARD
    return MULTIPPEL_NAERING[max(treff, key=len)]


@dataclass
class Regnskap:
    aar: int
    driftsinntekter: float | None = None
    driftsresultat: float | None = None
    aarsresultat: float | None = None
    egenkapital: float | None = None
    bank: float | None = None
    investeringer: float | None = None
    langsiktig_gjeld: float | None = None
    kortsiktig_gjeld: float | None = None
    finansinntekt: float | None = None
    finanskostnad: float | None = None

    @property
    def netto_gjeld(self) -> float | None:
        if self.langsiktig_gjeld is None:
            return None
        return self.langsiktig_gjeld - (self.bank or 0) - (self.investeringer or 0)


def _tall(obj, *keys):
    for k in keys:
        if not isinstance(obj, dict):
            return None
        obj = obj.get(k)
    if isinstance(obj, dict):
        obj = obj.get("beloep")
    if isinstance(obj, bool) or obj is None:
        return None
    try:
        return float(obj)
    except (TypeError, ValueError):
        return None


def fra_brreg(post: dict) -> tuple[str, Regnskap] | None:
    """(regnskapstype, Regnskap) fra én post i Brregs regnskaps-API.

    Bare kalenderårsregnskap i NOK. Ellers None.
    """
    if not isinstance(post, dict):
        return None
    if str(post.get("valuta") or "NOK").strip().upper() != "NOK":
        return None
    periode = post.get("regnskapsperiode") or {}
    fra, til = str(periode.get("fraDato") or ""), str(periode.get("tilDato") or "")
    if not (len(fra) >= 10 and len(til) >= 10 and fra[5:10] == "01-01" and til[5:10] == "12-31"
            and fra[:4] == til[:4] and fra[:4].isdigit()):
        return None
    if post.get("avviklingsregnskap") is True:
        return None
    eg, res, eie = post.get("egenkapitalGjeld") or {}, post.get("resultatregnskapResultat") or {}, post.get("eiendeler") or {}
    r = Regnskap(
        aar=int(til[:4]),
        driftsinntekter=_tall(res, "driftsresultat", "driftsinntekter", "sumDriftsinntekter"),
        driftsresultat=_tall(res, "driftsresultat", "driftsresultat"),
        aarsresultat=_tall(res, "aarsresultat"),
        egenkapital=_tall(eg, "egenkapital", "sumEgenkapital"),
        bank=_tall(eie, "sumBankinnskuddOgKontanter"),
        investeringer=_tall(eie, "sumInvesteringer"),
        langsiktig_gjeld=_tall(eg, "gjeldOversikt", "langsiktigGjeld", "sumLangsiktigGjeld"),
        kortsiktig_gjeld=_tall(eg, "gjeldOversikt", "kortsiktigGjeld", "sumKortsiktigGjeld"),
        finansinntekt=_tall(res, "finansresultat", "finansinntekt", "sumFinansinntekter"),
        finanskostnad=_tall(res, "finansresultat", "finanskostnad", "sumFinanskostnad"),
    )
    # Mangler langsiktig gjeld, men sum gjeld og kortsiktig gjeld finnes: regn den ut.
    if r.langsiktig_gjeld is None:
        sum_gjeld = _tall(eg, "gjeldOversikt", "sumGjeld")
        if sum_gjeld is not None and r.kortsiktig_gjeld is not None:
            r.langsiktig_gjeld = sum_gjeld - r.kortsiktig_gjeld
    return str(post.get("regnskapstype") or "").strip().upper(), r


def _skaler(r: Regnskap, faktor: float) -> Regnskap:
    felt = {k: (v / faktor if isinstance(v, (int, float)) and k != "aar" else v) for k, v in vars(r).items()}
    return Regnskap(**felt)


def skaler_enhetsfeil(regnskap: dict[str, dict[int, Regnskap]],
                      konsern: dict[str, dict[int, Regnskap]] | None = None) -> set[str]:
    """Deler år med trolig 1000x enhetsfeil på 1000. Endrer regnskap og returnerer orgnr."""
    lav, hoy = ENHETSFAKTOR
    rettet = set()
    for org, historikk in regnskap.items():
        for aar in sorted(historikk):
            r = historikk[aar]
            if r.egenkapital is None or abs(r.egenkapital) < ENHETSGRENSE:
                continue
            sammenlign = []
            forrige = historikk.get(aar - 1)
            if forrige is not None and forrige.egenkapital:
                sammenlign.append(forrige.egenkapital)
            k = (konsern or {}).get(org, {}).get(aar)
            if k is not None and k.egenkapital:
                sammenlign.append(k.egenkapital)
            if any(lav <= abs(r.egenkapital / x) <= hoy for x in sammenlign):
                historikk[aar] = _skaler(r, 1000)
                rettet.add(org)
    return rettet


def normalisert_driftsresultat(historikk: dict[int, Regnskap], aar: int) -> float | None:
    if aar not in historikk or historikk[aar].driftsresultat is None:
        return None
    verdier = sorted(historikk[a].driftsresultat for a in range(aar - NORMALISERINGSAAR + 1, aar + 1)
                     if a in historikk and historikk[a].driftsresultat is not None)
    n = len(verdier)
    return verdier[n // 2] if n % 2 else (verdier[n // 2 - 1] + verdier[n // 2]) / 2


@dataclass
class Verdi:
    verdi: float
    ek: float                 # max(0, bokført EK)
    metode: str               # "EK", "drift" eller "gjennomlys"
    driftsverdi: float | None = None
    netto_gjeld: float | None = None
    eide: float = 0.0         # sum eierandel x verdi av eide selskaper
    eide_mangler: int = 0     # eide selskaper uten grunnlag


@dataclass
class Verdsetter:
    """Verdsetter selskaper med gjennomlys av eide selskaper.

    regnskap: orgnr -> {år: Regnskap} (selskapsregnskap)
    eide: orgnr -> [(eid orgnr, eierandel 0-1)] fra aksjonærregisteret
    naering: orgnr -> næringskode
    """
    regnskap: dict[str, dict[int, Regnskap]]
    eide: dict[str, list[tuple[str, float]]] = field(default_factory=dict)
    naering: dict[str, str] = field(default_factory=dict)
    aar: int = 2025
    konsern: dict[str, dict[int, Regnskap]] = field(default_factory=dict)
    bruk_konsern: bool = False
    _cache: dict = field(default_factory=dict, repr=False)

    def verdi(self, org: str) -> Verdi | None:
        return self._verdi(org, ())

    def _verdi(self, org: str, sti: tuple[str, ...]) -> Verdi | None:
        if org in self._cache:
            return self._cache[org]
        if org in sti or len(sti) >= MAKS_DYBDE:
            return None
        konsern = (self.konsern.get(org) or {}) if self.bruk_konsern else {}
        rk = konsern.get(self.aar)
        if rk is not None and rk.egenkapital is not None:
            res = self._beregn_konsern(org, rk, konsern, sti + (org,))
            self._cache[org] = res
            return res
        historikk = self.regnskap.get(org) or {}
        r = historikk.get(self.aar)
        if r is None or r.egenkapital is None:
            res = None
        else:
            res = self._beregn(org, r, historikk, sti + (org,))
        # Resultater som er beregnet mens en sirkel var åpen, caches likevel:
        # sirkelen bidrar da bare med 0 fra den ene siden.
        self._cache[org] = res
        return res

    def _beregn(self, org, r, historikk, sti) -> Verdi:
        ek = max(0.0, r.egenkapital)
        m = multippel(self.naering.get(org))
        if m is None:
            return Verdi(verdi=ek, ek=ek, metode="EK")
        eide, mangler = 0.0, 0
        for eid_org, andel in self.eide.get(org, ()):
            v = self._verdi(eid_org, sti)
            if v is None:
                mangler += 1
            else:
                eide += andel * v.verdi
        ebit = normalisert_driftsresultat(historikk, self.aar)
        ng = r.netto_gjeld
        driftsverdi = max(0.0, m * ebit) if ebit is not None else None
        if driftsverdi is None or ng is None:
            # Uten driftsresultat eller gjeld: bare gjennomlys kan løfte over EK.
            modell = None
        else:
            modell = driftsverdi - ng + eide
        if modell is None or modell <= ek:
            return Verdi(verdi=ek, ek=ek, metode="EK", driftsverdi=driftsverdi,
                         netto_gjeld=ng, eide=eide, eide_mangler=mangler)
        metode = "gjennomlys" if eide > max(driftsverdi, 0) else "drift"
        return Verdi(verdi=modell, ek=ek, metode=metode, driftsverdi=driftsverdi,
                     netto_gjeld=ng, eide=eide, eide_mangler=mangler)


    def _beregn_konsern(self, org, rk, historikk, sti) -> Verdi:
        m = multippel(self.naering.get(org))
        min_verdi = min_ek = tilknyttet = 0.0
        mangler = 0
        for eid_org, andel in self.eide.get(org, ()):
            if andel >= 1 or (andel <= 0.5 and m is None):
                continue
            v = self._verdi(eid_org, sti)
            if v is None:
                mangler += 1
            elif andel > 0.5:
                min_verdi += (1 - andel) * v.verdi
                min_ek += (1 - andel) * v.ek
            else:
                tilknyttet += andel * v.verdi
        ek = max(0.0, rk.egenkapital - min_ek)
        if m is None:
            return Verdi(verdi=ek, ek=ek, metode="konsern", eide_mangler=mangler)
        ebit = normalisert_driftsresultat(historikk, self.aar)
        ng = rk.netto_gjeld
        driftsverdi = max(0.0, m * ebit) if ebit is not None else None
        if driftsverdi is None or ng is None:
            modell = None
        else:
            modell = driftsverdi - ng - min_verdi + tilknyttet
        verdi = ek if modell is None or modell <= ek else modell
        return Verdi(verdi=verdi, ek=ek, metode="konsern", driftsverdi=driftsverdi,
                     netto_gjeld=ng, eide=tilknyttet - min_verdi, eide_mangler=mangler)


def eierandel(poster: list[tuple]) -> float | None:
    """Eierandel fra rader (aksjer, totalt) for én eier i ett selskap.

    Flere rader (aksjeklasser eller duplikater) gir None, fordi nevneren kan
    være klassespesifikk.
    """
    if len(poster) != 1:
        return None
    n, t = poster[0]
    try:
        n, t = float(n), float(t)
    except (TypeError, ValueError):
        return None
    if not (t > 0 and 0 < n <= t):
        return None
    return n / t


def merverdi(andel: float, v: Verdi, aar: int) -> float:
    """Aksjeverdi utover det skatteformuen allerede inneholder for posten.

    Skatteformuen har aksjen til (1 - rabatt) x skattemessig verdi. Bokført EK
    brukes som anslag på skattemessig verdi.
    """
    rabatt = SKATTERABATT_AKSJER.get(aar, 0.0)
    return andel * (v.verdi - (1 - rabatt) * v.ek)
