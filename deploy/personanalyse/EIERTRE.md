# Klikkbart eiertre på /skatt

Eierskap-fanen i installert personanalyse lar brukeren åpne et selskap og deretter
selskapene det eier. Eierskapsår er felles med personsøk. Direkte andel er andelen
til nærmeste eier; effektiv andel er produktet av andeler langs den viste stien.
Samme virksomhet kan ligge under flere grener. Verdier på ulike nivåer er ikke
additive; dette er ikke et nytt formuesscenario. Grener stoppes ved
sirkeleierskap eller åtte ledd, og ukjente eierandeler vises uten gjetning.

Endepunktet under den eksisterende tilgangskontrollerte /skatt-blueprinten
henter ett nivå ved behov, maksimalt 100 grupperte selskaper per side, med
år og orgnr som parametriserte søk. Ingen import eller databasemigrering
startes. Modellen fra eksisterende eiertall-kopi vises der den finnes for
valgt eierår; ellers vises entydig selskapsregnskaps bokførte positive EK
som en tydelig merket reserve. Ved manglende grunnlag vises strek. Data for
utenlandske selskaper og andre eiendeler inngår ikke.

## Verifisering og installasjon

På Pi, fra den **installerte Prisanalyse-prosjektroten** med personanalyse,
eiertall og verdimodell, kontroller først at installerte filer ikke har
uventede endringer. Hent den godkjente kodeversjonen uten å erstatte den lokale,
installerte skatteløsningen.

```sh
.venv/bin/python -m pytest -q deploy/personanalyse/test_eiertre.py deploy/personanalyse/test_verdimodell.py
.venv/bin/python deploy/personanalyse/oppdater_eiertre.py --check
```

`--check` leser og validerer installert mal/rute uten å endre noe. Når dette
er kontrollert, kan eiertreet installeres med:

```sh
.venv/bin/python deploy/personanalyse/oppdater_eiertre.py --apply
```

Installatøren tar sikkerhetskopi, validerer ruten, starter bare webtjenesten
på nytt og sjekker at API-et fortsatt er bak tilgangskontrollen; ved feil
rulles filene tilbake. Sjekk etterpå et kjent holdingselskap innlogget i
/skatt, både direkte eierandel, effektiv eierandel og valgt år. Ved
utilgjengelige data eller treg spørring kontrolleres faktisk søkedekning og
databaseindekser før eventuelle databaseendringer. Ingen verdimodell,
regnskapsimport eller rangering endres av denne installasjonen.
