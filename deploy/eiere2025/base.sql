CREATE TEMP TABLE raw ON COMMIT DROP AS
SELECT btrim(orgnr) org, selskap title, upper(btrim(aksjeklasse)) cls,
 lower(regexp_replace(btrim(shareholder_name),'[[:space:]]+',' ','g')) n,
 btrim(shareholder_birth_year_or_orgnr) ident,
 upper(regexp_replace(btrim(coalesce(postcode_place,'')),'[[:space:]]+',' ','g')) place,
 upper(btrim(coalesce(country_code,''))) country,
 shares_count qty,company_shares_count tot
FROM public.shareholder_orgnr_import WHERE aar=2025;
ANALYZE raw;
CREATE TEMP TABLE issues ON COMMIT DROP AS
SELECT org,min(title) title,
 CASE WHEN min(tot)>0 AND min(tot)=max(tot) AND sum(qty)<=max(tot)
 AND count(qty)=count(*) AND count(tot)=count(*) AND min(qty)>=0 THEN max(tot) END denominator,
 count(distinct cls) classes
FROM raw GROUP BY org;
CREATE UNIQUE INDEX ON issues(org);
CREATE TEMP TABLE candidates ON COMMIT DROP AS
SELECT n,ident,place,country,org,sum(qty) qty,count(*) lines,
 count(distinct cls) different_classes
FROM raw WHERE ident ~ '^(18|19|20)[0-9]{2}$' AND ident<='2025'
 AND n<>'' AND (qty>0 OR qty IS NULL)
GROUP BY n,ident,place,country,org;
CREATE TABLE eierskap.person_2025 AS
WITH places AS (SELECT DISTINCT n,ident,place,country FROM candidates)
SELECT row_number() over (order by n,ident,place,country) id,n,ident,place,country,
 count(*) over(partition by n,ident) locations FROM places;
ALTER TABLE eierskap.person_2025 ADD PRIMARY KEY(id);
CREATE INDEX ON eierskap.person_2025(n,ident,place,country);
ANALYZE eierskap.person_2025;
CREATE TABLE eierskap.poster_2025 AS
SELECT p.id,c.org,i.title,c.qty,i.denominator,
 CASE WHEN i.denominator>0 AND c.lines=c.different_classes AND c.qty>0 AND c.qty<=i.denominator
 THEN c.qty::numeric/i.denominator END share,
 i.classes, c.lines,
 h.org IS NOT NULL AS owns_other
FROM candidates c JOIN eierskap.person_2025 p USING(n,ident,place,country)
LEFT JOIN issues i ON i.org=c.org
LEFT JOIN (SELECT distinct ident org FROM raw WHERE ident ~ '^[0-9]{9}$' AND qty>0 AND ident<>org) h ON h.org=c.org;
CREATE INDEX ON eierskap.poster_2025(id);
CREATE INDEX ON eierskap.poster_2025(org);
ANALYZE eierskap.poster_2025;
CREATE TABLE eierskap.kilde_2025 AS SELECT now() built,count(*) nrows FROM raw;
