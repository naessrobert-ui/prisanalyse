BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL search_path=pg_catalog,pg_temp;
CREATE TABLE IF NOT EXISTS skatt.yrkesoek_2025 AS
WITH base AS (
 SELECT id, data->>'status' AS status, data->'row' AS r FROM skatt.yrke_kilder_2025
), poster AS (
 SELECT id,status,r->>'job' yrke,r->>'navn' navn,r->>'n' n,(r->>'b')::int f,
 (r->'amounts'->>0)::bigint i,(r->'amounts'->>1)::bigint v,(r->'amounts'->>2)::bigint s,
 nullif(r->>'firma','') firma,nullif(r->>'rolle','') rolle,r->>'kilde' kilde
 FROM base WHERE r->>'year'='2025'
), kontroll AS (
 SELECT yrke,n,count(distinct f)>1 OR count(distinct i)>1 OR count(distinct v)>1 OR count(distinct s)>1 AS avvik
 FROM poster GROUP BY yrke,n
)
SELECT min(id) id,yrke,n AS navn_sok,min(navn) navn,max(f) fodselsaar,
 max(i) inntekt,max(v) formue,max(s) skatt,
 string_agg(DISTINCT firma,' / ' ORDER BY firma) firma,
 string_agg(DISTINCT rolle,' / ' ORDER BY rolle) rolle,
 string_agg(DISTINCT kilde,', ' ORDER BY kilde) kilder,
 bool_or(status='Sterkt treff') AND NOT avvik AS koblet,
 avvik,count(*) AS rader
FROM poster JOIN kontroll USING (yrke,n)
GROUP BY yrke,n,avvik,CASE WHEN avvik THEN id END;
REVOKE ALL ON skatt.yrkesoek_2025 FROM PUBLIC;
GRANT SELECT ON skatt.yrkesoek_2025 TO :"webrole";
CREATE INDEX IF NOT EXISTS yrkesoek_2025_idx ON skatt.yrkesoek_2025(yrke,inntekt DESC);
DO $$ BEGIN
 IF (SELECT sum(rader) FROM skatt.yrkesoek_2025) IS DISTINCT FROM 8816
 OR (SELECT count(*) FROM skatt.yrkesoek_2025 WHERE yrke='forvalter')<>218
 THEN RAISE EXCEPTION 'Avvik i yrkesgrunnlaget'; END IF;
END $$;
COMMIT;
