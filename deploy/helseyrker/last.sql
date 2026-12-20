BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL search_path=pg_catalog,pg_temp;
SELECT pg_advisory_xact_lock(51252026);
CREATE TEMP TABLE inn(v text) ON COMMIT DROP;
COPY inn FROM stdin;
@RAW@\.
CREATE TABLE IF NOT EXISTS skatt.yrke_parti2_kilder AS SELECT convert_from(decode(v,'base64'),'UTF8')::jsonb data FROM inn;
TRUNCATE inn;
COPY inn FROM stdin;
@LINKS@\.
CREATE TABLE IF NOT EXISTS skatt.yrke_helseroller AS SELECT convert_from(decode(v,'base64'),'UTF8')::jsonb data FROM inn;
REVOKE ALL ON skatt.yrke_helseroller,skatt.yrke_parti2_kilder FROM PUBLIC;
TRUNCATE inn;
COPY inn FROM stdin;
@GROUPS@\.
CREATE TABLE IF NOT EXISTS skatt.yrke_parti2 AS
SELECT (row_number() OVER ()+100000)::bigint AS id,
 (j->>'y')::int AS aar,j->>'job' yrke,j->>'n' navn_sok,j->>'navn' navn,(j->>'b')::int fodselsaar,
 (j->'nums'->>0)::bigint inntekt,(j->'nums'->>1)::bigint formue,(j->'nums'->>2)::bigint skatt,
 j->>'firma' firma,j->>'kommune' kommune,j->>'kilde' kilder,
 (j->>'koblet')::boolean koblet,(j->>'avvik')::boolean avvik,(j->>'antall')::bigint rader
FROM (SELECT convert_from(decode(v,'base64'),'UTF8')::jsonb j FROM inn) s;
REVOKE ALL ON skatt.yrke_parti2 FROM PUBLIC;
GRANT SELECT ON skatt.yrke_parti2 TO :"webrole";
CREATE INDEX IF NOT EXISTS yrke_parti2_aar ON skatt.yrke_parti2(aar,yrke,navn_sok);
INSERT INTO skatt.yrkesoek_2025(id,yrke,navn_sok,navn,fodselsaar,inntekt,formue,skatt,firma,rolle,kilder,koblet,avvik,rader)
 SELECT p.id,p.yrke,p.navn_sok,p.navn,p.fodselsaar,p.inntekt,p.formue,p.skatt,p.firma,NULL,p.kilder,p.koblet,p.avvik,p.rader
 FROM skatt.yrke_parti2 p WHERE p.aar=2025 AND NOT EXISTS
 (SELECT 1 FROM skatt.yrkesoek_2025 t WHERE t.id=p.id OR (t.yrke=p.yrke AND t.navn_sok=p.navn_sok
 AND (t.fodselsaar=p.fodselsaar OR t.fodselsaar IS NULL OR p.fodselsaar IS NULL)
 AND t.inntekt IS NOT DISTINCT FROM p.inntekt AND t.formue IS NOT DISTINCT FROM p.formue AND t.skatt IS NOT DISTINCT FROM p.skatt));
CREATE OR REPLACE VIEW skatt.yrker_med_aar AS
 SELECT t.*,2025 AS aar,p.kommune FROM skatt.yrkesoek_2025 t LEFT JOIN skatt.yrke_parti2 p ON p.id=t.id
 UNION ALL SELECT id,yrke||' · '||aar,navn_sok,navn,fodselsaar,inntekt,formue,skatt,firma,NULL,kilder,koblet,avvik,rader,aar,kommune
 FROM skatt.yrke_parti2 WHERE aar<>2025;
REVOKE ALL ON skatt.yrker_med_aar FROM PUBLIC;
GRANT SELECT ON skatt.yrker_med_aar TO :"webrole";
DO $$ BEGIN
 IF (SELECT count(*) FROM skatt.yrke_parti2_kilder)<>7339 OR (SELECT count(*) FROM skatt.yrke_helseroller)<>5688
 OR (SELECT sum(rader) FROM skatt.yrke_parti2)<>7339
 OR (SELECT count(*) FROM skatt.yrker_med_aar WHERE yrke='lege · 2024')<>2000
 OR (SELECT count(*) FROM skatt.yrker_med_aar WHERE yrke='tannlege · 2024')<>634
 OR (SELECT count(*) FROM skatt.yrker_med_aar WHERE yrke='tannlege · 2023')<>562
 OR (SELECT count(*) FROM skatt.yrker_med_aar WHERE yrke='fastlege')<>25
 OR (SELECT count(*) FROM skatt.yrker_med_aar WHERE yrke='forvalter')<>218
 THEN RAISE EXCEPTION 'Uventet antall, import avbrutt'; END IF;
END $$;
COMMIT;
