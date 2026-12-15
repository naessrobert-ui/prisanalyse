# Norwegian prisindeks & booking-proxy (investor)

Investor-vinklet analyse av flyprisdata som et **ledende signal** for Norwegian
(Oslo Børs: NAS), på `/flypriser/norwegian`.

## Idé

Vi henter billigste priser på tvers av Norwegians viktigste ruter (begge
retninger) og bruker flyselskapskoden (`DY` = Norwegian) til å skille
Norwegians egne priser fra konkurrentene. Ut av det bygger vi:

| Komponent | Hva det viser |
|-----------|---------------|
| **Norwegian prisindeks** | Prisnivå over tid (basis 100), Norwegian vs. markedet. To linjer: **laveste** (inngangspris, renest signal) og **median** (typisk billettpris, yield-proxy). |
| **Prisspredning** | Gap mellom median og laveste pris. Krympende gap = de billigste billettene selges ut → prispress/høy etterspørsel. |
| **Prisavvik** | Ruter der prisen plutselig avviker unormalt fra egen basislinje (median tidligere) – flagg opp/ned. |
| **Konkurrent-gap** | Norwegians pris vs. billigste konkurrent (SAS/Wizz/Ryanair …) per rute. |
| **Booking-kurve** | Hvordan billigste pris stiger mot avreise – proxy for etterspørsel/fyllingsgrad. |
| **Trafikktall** | Norwegians offisielle månedlige børstall (kabinfaktor/RPK/passasjerer). |

> ⚠️ **Forbehold:** prisdataene er cachede *laveste* priser, ikke offisielle
> booking-/kabinfaktortall. En **indikasjon** på prispress, ikke fasit.
> Signalene blir meningsfulle etter noen dagers innsamlet historikk.

## Datainnsamling

`scripts/flypriser_bergen.py` henter nå hele rutenettet (grupper: `bergen`,
`innenriks`, `norwegian_intl`), begge retninger, og lagrer **alle** tilbud
(ikke bare billigste) slik at flyselskap kan skilles ut i analysen:

- `data/flypriser_historikk.csv` – full historikk (append, én rad per tilbud)
- `data/flypriser_beste.csv` – billigste pr. rute+måned ved siste kjøring

Analysen ligger i `scripts/flypriser_analyse.py` (rene funksjoner, ingen IO
utover CSV) og eksponeres via `/flypriser/norwegian/api`.

## Offisielle trafikktall (fase 2)

`scripts/norwegian_trafikk.py` leser `data/norwegian_trafikk.csv` og beregner
endring måned-over-måned og år-over-år. Modulen **finner ikke opp tall** – du
fyller inn verifiserte tall fra den offisielle rapporten.

### Hvor finner du rapporten
Norwegian publiserer «Traffic figures / Trafikktall» rundt den 5. hver måned:

- Oslo Børs NewsWeb: <https://newsweb.oslobors.no> (søk «Norwegian Air Shuttle»)
- Norwegian IR: <https://www.norwegian.com/no/about/company/investor-relations/>

### Slik legger du inn
Én rad per måned i `data/norwegian_trafikk.csv`:

```csv
maaned,passasjerer,ask_mill,rpk_mill,kabinfaktor_pst,punktlighet_pst,kilde
2026-07,2200000,4300,3900,90.7,83,https://newsweb.oslobors.no/...
```

Tomme felt er greit – panelet viser det som finnes. Automatisk henting fra
NewsWeb/IR er en mulig senere utvidelse (kilden er PDF/børsmelding, så det
krever egen parser).

## E-postvarsel (kun ved signal)

`scripts/flypris_varsel.py` kjøres av workflowen etter hver innsamling og
sender e-post **kun** når modellen finner noe av betydning. Målet er 1-2 varsler i uka:

- netto-retningen snur: |ruter opp − ruter ned| ≥ 12 og motsatt retning av forrige gang
  den var over terskelen (samme retning dag etter dag varsles ikke), eller
- Norwegian-prisindeksen har flyttet seg ≥ 15 poeng siste 7 dager, eller
- prisspredningen (median−laveste) har endret seg ≥ 11 prosentpoeng siste 7 dager,

og det er minst 3 dager siden forrige varsel. Forrige varsel og netto-retningen lagres i
`data/flypris_varsel_state.json`, som workflowen committer.

Tersklene er kalibrert på historikken august-desember 2026: om lag ett varsel i uka, aldri
mer enn to. De gamle reglene (dagsendringer ≥ 3 poeng / 5 pp og netto ≥ 10 hver dag) ga
varsel 89 av 122 dager. Terskler kan justeres med miljøvariablene `FLYPRIS_NETTO_TERSKEL`,
`FLYPRIS_INDEKS_UKE`, `FLYPRIS_DISPERSJON_UKE` og `FLYPRIS_PAUSE_DAGER`.

### Oppsett
Gjenbruker appens SMTP-oppsett. Legg til som repo-secrets:

| Secret | Beskrivelse |
|--------|-------------|
| `SMTP_HOST`, `SMTP_USER`, `SMTP_PASSWORD` | SMTP-server (samme som media-digesten) |
| `FLYPRIS_VARSEL_TIL` | **Mottaker(e), kommaseparert** – f.eks. `meg@firma.no, kollega@firma.no` |
| `FLYPRIS_VARSEL_FRA` | Avsender (valgfritt, default `SMTP_USER`) |

Er `SMTP_HOST` eller `FLYPRIS_VARSEL_TIL` ikke satt, hopper steget stille over.

**Resend som SMTP:** `SMTP_HOST=smtp.resend.com`, `SMTP_PORT=587`,
`SMTP_USER=resend`, `SMTP_PASSWORD=<API-nøkkel re_…>`. Avsender
(`FLYPRIS_VARSEL_FRA`) må ligge på et domene verifisert i Resend.

**Verifiser oppsettet:** kjør workflowen manuelt (Actions → *Run workflow*)
med **`test_epost = true`** – da sendes én «oppsettet virker»-e-post uten
å hente priser. Lokalt: `python -m scripts.flypris_varsel --test`.
Test uten å sende: `python -m scripts.flypris_varsel --dry-run`.

## Prishorisont

Innsamlingen henter nå **9 måneder** framover (var 6) for et lengre
booking-vindu. Justeres med `--months` eller workflow-input.

## Justere rutenettet

Rutene ligger i `_RUTER_RAW` øverst i `scripts/flypriser_bergen.py` som
`(A, B, gruppe)` og hentes automatisk i begge retninger. Legg til/fjern par
etter behov. Flyselskapsnavn styres av `SELSKAP`-tabellen samme sted.
