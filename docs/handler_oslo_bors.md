# Handler Oslo Børs fra prisanalyse.no

Du trenger **ikke** kopiere filene fra `handler` inn i `prisanalyse`.

Anbefalt oppsett er at `handler` kjører som egen Streamlit-app (egen prosess/port), og at `prisanalyse` peker til den via miljøvariabel.

## 1) Kjør handler-appen separat
Eksempel (på server):

```bash
cd /path/to/handler
streamlit run app.py --server.port 8501 --server.address 0.0.0.0
```

## 2) Pek prisanalyse til handler
Sett miljøvariabel på prisanalyse-tjenesten (primært):

```bash
HANDLER_OSLO_BORS_URL=https://din-host/handler
```

eller direkte til streamlit-port (kun internt/enkeltoppsett):

```bash
HANDLER_OSLO_BORS_URL=http://127.0.0.1:8501
```

Deretter restart prisanalyse.

Alternative navn som også støttes: `HANDLER_OSLO_BORS_APP_URL`, `HANDLER_URL`, `STREAMLIT_HANDLER_URL`.

Hvis ingen env er satt, vises en oppsettside med tydelig beskjed i UI.

## 3) Hvordan brukeren åpner appen
- Meny: **Bil → Handler Oslo Børs**
- URL: `/handler-oslo-bors/`

Standard er redirect til `HANDLER_OSLO_BORS_URL` (anbefalt for Streamlit).

## 4) Deep links (undersider/parametre)
Hvis du trenger sti eller parametre, støttes dette:

```text
/handler-oslo-bors/rapport/dag?symbol=EQNR.OL
```

Dette videresendes til handler-appen.

## 5) Midlertidig test uten env-var
Du kan teste direkte:

```text
/handler-oslo-bors/?app_url=https://din-app.example.com
```

## 6) Når må du kopiere filer?
Kun hvis du bevisst vil slå sammen prosjektene til én app.
I normal drift anbefales **ikke** kopiering; hold `handler` som separat repo/tjeneste.


## 7) Starte handler "direkte" via prisanalyse
Ja, med disse endringene kan brukeren åpne handler direkte fra prisanalyse-menyen.

Hvis du også vil at prisanalyse skal forsøke å starte handler-prosessen automatisk når den ikke kjører,
kan du sette:

```bash
HANDLER_OSLO_BORS_AUTOSTART_CMD="streamlit run app.py --server.port 8501 --server.address 0.0.0.0"
HANDLER_OSLO_BORS_AUTOSTART_CWD="/path/to/handler"
# valgfritt: hvor lenge prisanalyse venter etter startforsøk (sekunder)
HANDLER_OSLO_BORS_AUTOSTART_WAIT="2.5"
```

Da vil første kall til `/handler-oslo-bors/` forsøke å starte handler (kun når `app_url` ikke sendes i query).


## 8) Database: lokal vs S3
Kort svar:
- **Raskest i drift**: lokal disk på server (f.eks. `/tmp/topchanges_sqlite_work/topchanges.db`).
- **Best for distribusjon/backup**: S3 som kilde, og appen henter filen ned lokalt ved oppstart.

Nye miljøvariabler for Flask-varianten av Handler:

```bash
# Lokal sti (brukes direkte hvis filen finnes)
HANDLER_LOCAL_DB_PATH=/tmp/topchanges_sqlite_work/topchanges.db

# Valgfritt: fallback til S3 hvis lokal fil mangler
HANDLER_DB_S3_URI=s3://mitt-bucket/topchanges/topchanges.db
HANDLER_DB_S3_REGION=eu-west-1
HANDLER_DB_S3_AUTO_DOWNLOAD=1
```

Hvordan det fungerer:
1. Appen sjekker `HANDLER_LOCAL_DB_PATH`.
2. Hvis filen mangler og `HANDLER_DB_S3_URI` er satt, lastes DB ned til lokal sti automatisk.
3. Deretter kjører alle spørringer mot lokal fil (lavere latency enn å lese direkte fra nett).

> Merk: Appen kan ikke hente filer direkte fra din private PC uten at du først laster dem opp et sted (S3, SCP, rsync, osv.).


## 9) Hvor legger jeg inn eksakt lokal filsti?
Legg den i miljøvariabelen `HANDLER_LOCAL_DB_PATH` på **serveren der Flask-appen kjører** (ikke på din egen PC).

Vanligst er å bruke `.env` i prosjektroten (samme sted som `app.py`):

```env
HANDLER_LOCAL_DB_PATH=/tmp/topchanges_sqlite_work/topchanges.db
```

Eksempel på Windows-server:

```env
HANDLER_LOCAL_DB_PATH=C:\topchanges_sqlite_work\topchanges.db
```

Etter at du har lagret `.env`, restart appen/Gunicorn.


## 10) Ja — på Render skal dette settes i **Environment Variables**
Ja, du skal sette dette i Render under tjenesten din:

1. Gå til Render → **Web Service** (prisanalyse).
2. Velg **Environment**.
3. Legg til variabel:
   - Key: `HANDLER_LOCAL_DB_PATH`
   - Value: full sti til DB-filen på serveren (eksempel: `/tmp/topchanges_sqlite_work/topchanges.db`)
4. (Valgfritt) legg til S3 fallback:
   - `HANDLER_DB_S3_URI=s3://bucket/path/topchanges.db`
   - `HANDLER_DB_S3_REGION=eu-west-1`
5. Trykk **Save / Deploy** og restart tjenesten.

Viktig:
- Dette er **ikke** en egen setting inne i "Render template" i appen.
- Det er en vanlig miljøvariabel i Render, som leses av `load_dotenv`/`os.getenv` i appen.


## 11) Hvordan lese Render-loggen for denne feilen
Linjene du sendte er hovedsakelig **access logs** (HTTP 200/503), ikke detaljert app-feil.

Når DB feiler nå, logger appen også en egen warning med diagnostikk, f.eks.:

```text
Handler DB utilgjengelig: {'path': '/tmp/topchanges_sqlite_work/topchanges.db', 'path_exists': False, 'parent_exists': True, 's3_uri_configured': False, ...}
```

Tolkning:
- `path_exists: False` => filen finnes ikke på den stien.
- `parent_exists: False` => mappen finnes ikke (feil sti eller ikke opprettet).
- `s3_uri_configured: False` => ingen S3 fallback er satt.

Hvis du får 503 på `/handler-oslo-bors/api/search-investors`, er årsaken nesten alltid at DB-filen ikke ligger på `HANDLER_LOCAL_DB_PATH`, eller at S3 fallback ikke er konfigurert/tilgjengelig.


## 12) Vanlig misforståelse: filen ligger på din PC, ikke på Render
Hvis du ser filen i Windows under f.eks.:

```text
C:\Users\<deg>\AppData\Local\Temp\topchanges_sqlite_work\topchanges
```

så er den **kun på din egen maskin**. Render kan ikke lese den direkte.

I tillegg: i skjermbildet ditt heter filen `topchanges` (uten `.db`).
Hvis du vil bruke lokal sti på Render må du peke til nøyaktig filnavn som finnes der, f.eks.:

```env
HANDLER_LOCAL_DB_PATH=/tmp/topchanges_sqlite_work/topchanges
```

Men siden Render ikke har tilgang til PC-filen din, må du først kopiere databasen til Render (f.eks. via S3 fallback) og så peke `HANDLER_LOCAL_DB_PATH` til filen som faktisk finnes i Render-miljøet.


## 13) Kan appen laste opp fra din lokale PC til S3?
Kort svar: **ikke direkte** fra Render-appen.

- Render kjører i skyen og har ikke tilgang til filene på PC-en din.
- Men du kan kjøre et lite opplastingsskript **lokalt på din PC** for å laste DB til S3.

Skript i repoet:

```bash
python scripts/upload_handler_db_to_s3.py \
  --source "C:/Users/<deg>/AppData/Local/Temp/topchanges_sqlite_work/topchanges" \
  --bucket ditt-bucket-navn \
  --key topchanges/topchanges.db \
  --region eu-west-1
```

Deretter setter du i Render:

```env
HANDLER_DB_S3_URI=s3://ditt-bucket-navn/topchanges/topchanges.db
HANDLER_DB_S3_REGION=eu-west-1
HANDLER_DB_S3_AUTO_DOWNLOAD=1
HANDLER_LOCAL_DB_PATH=/tmp/topchanges_sqlite_work/topchanges.db
```

Når appen starter og lokal fil mangler, lastes DB automatisk ned fra S3 til `HANDLER_LOCAL_DB_PATH`.


## 14) Hvor i S3 er filplasseringen definert?
Den er definert i miljøvariabelen `HANDLER_DB_S3_URI`.

Format (anbefalt):

```env
HANDLER_DB_S3_URI=s3://<bucket>/<key>
```

Det støttes også uten prefiks:

```env
HANDLER_DB_S3_URI=<bucket>/<key>
```

Eksempel:

```env
HANDLER_DB_S3_URI=s3://prisanalyse-data/topchanges/topchanges.db
```

- `bucket` = S3-bucketnavn.
- `key` = full sti/filnavn inne i bucket.

Hvis `HANDLER_DB_S3_URI` ikke er satt, finnes det ingen definert S3-plassering for DB-filen.


### Hvis du setter en mappe/prefix i stedet for fil
Hvis verdien slutter med `/` (f.eks. `s3://prisanalyse-data/calc/`), prøver appen automatisk:
- `.../topchanges.db`
- `.../topchanges`
- samt lokalt filnavn fra `HANDLER_LOCAL_DB_PATH`

Dette gjør oppsettet mer tolerant hvis du bare har satt en prefix først.


## 15) Tving appen til å bruke S3-kopi først
Hvis du vil at appen alltid skal hente fra S3 ved oppstart (og overskrive lokal kopi), sett:

```env
HANDLER_DB_S3_PREFER=1
```

Dette er nå standard. Oppførsel:
1. Hvis `HANDLER_DB_S3_URI` er satt, forsøker appen først å laste ned fra S3 én gang per oppstartsprosess.
2. Hvis nedlasting lykkes, brukes den lokale kopien som ble hentet fra S3.
3. Hvis nedlasting feiler, brukes eksisterende lokal fil hvis den finnes.

For å slå av denne prioriteringen (lokal først), sett:

```env
HANDLER_DB_S3_PREFER=0
```


### Hvis du vil tvinge ny nedlasting fra S3 hver gang
Sett:

```env
HANDLER_DB_S3_FORCE_DOWNLOAD=1
```

Da forsøker appen å hente DB fra S3 på hver sjekk, og overskriver lokal kopi når nedlasting lykkes.
Dette er nyttig hvis du oppdaterer DB ofte i S3 og vil unngå at en gammel lokal cache blir brukt.


## 16) Listefiler (Beste/Viktige) fra S3
Nå kan appen også hente listefiler (`.csv`) fra S3, ikke bare databasen.

Sett i Render:

```env
HANDLER_LIST_S3_PREFIX=s3://prisanalyse-data/calc/lister
# valgfritt (bruk samme region som bucket)
HANDLER_DB_S3_REGION=eu-west-1
```

Oppførsel:
- Appen sjekker først lokal `HANDLER_LIST_DIR`.
- Hvis filen ikke finnes lokalt, prøver den S3-prefix fra `HANDLER_LIST_S3_PREFIX`.
- Dette gjelder både:
  - `Beste.csv` / `Viktige.csv` i **Handler de beste / viktige**
  - CSV-filtre i **Beste investorer**.

Tips: last opp filene til samme prefix, f.eks.:
- `s3://prisanalyse-data/calc/lister/Beste.csv`
- `s3://prisanalyse-data/calc/lister/Viktige.csv`


## Handelsdato vs. oppgjørsdato (T+2)
En TopChanges-fil merket D viser beholdning i VPS etter **oppgjør** D. `Kurs idag` er
sluttkurs D og `Kurs igaar` sluttkurs forrige handelsdag, men selve handelen ble gjort
**to handelsdager før D** (helger og Oslo Børs-helligdager hoppes over).

Ved innlesing lagres derfor:
- `date_today` = handelsdato (D minus to handelsdager), `date_yesterday` = handelsdagen før,
- `settle_date` = filens dato (oppgjørsdato),
- `price_today` / `price_yesterday` = sluttkurs på handelsdagen og dagen før, hentet fra
  tabellen `security_close` som samler alle sluttkursene filene inneholder.

Data lest inn før denne endringen (rader uten `settle_date`) flyttes automatisk ved neste
CSV-opplasting, etter at originalen er lagret som `topchanges.for_handelsdato.db` i S3.
Vil du gjøre det med en gang:

```bash
python scripts/flytt_til_handelsdato.py --s3
```

Merk: EU går over til T+1 11. oktober 2027. Da må `OPPGJOR_HANDELSDAGER` i
`handler_data.py` gjøres datoavhengig.

## Støyfilter i e-postvarselet

Etter at signalene er funnet (`handler_varsel.finn_signaler`), renses de i `_rens_stoy`:

- **Meglerkonti** («MEGLERKONTO …») regnes som nominee og utelates i «Flinke investorer» og
  «Topp 10-eier selger», på linje med depot- og nomineekonti (`handler_data_beste.NOMINEE_MONSTRE`).
  Enkeltkonti legges i `Ekskluder.csv`.
- **Selskapshendelser**: når minst 3 eiere går helt ut av samme aksje samme dag, og de eide minst
  30 % av aksjene (`security.issued_shares`), regnes det som oppkjøp, innløsning, fusjon o.l. Signalene
  flyttes til en egen del, «Trolige selskapshendelser». Viktige-investorene blir stående, med merknad.
  Uten kjent aksjeantall kreves minst 5 eiere ute.
- **Motparter / blokkhandler**: for hvert signal finnes investorer som handlet motsatt vei i samme aksje i
  samme periode, med ¼ til 4 ganger antallet. Dekker de minst 80 %, merkes signalet «Blokkhandel med …»,
  ellers «Motpart: …». AI-oppsummeringen får beskjed om å skrive slike som én handel.

Tersklene er konstanter øverst i støyfilter-delen av `handler_varsel.py`. Endres logikken, øk
`_SIG_VERSJON` så lagrede signaler regnes ut på nytt.
