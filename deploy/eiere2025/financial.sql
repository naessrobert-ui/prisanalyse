CREATE TEMP TABLE fin ON COMMIT DROP AS
WITH base AS (
 SELECT h.orgnr::text org,extract(year from h.regnskapsperiode_til)::int y,
 nullif(coalesce(j->>'aarsresultat',j->>'arsresultat',j->>'årsresultat'),'')::numeric profit,
 h.sum_egenkapital::numeric equity,h.sum_driftsinntekter::numeric sales,h.driftsresultat::numeric ebit,
 nullif(coalesce(j->>'utbytte',j->>'avsatt_utbytte',j->>'sum_utbytte'),'')::numeric divs
 FROM regnskap_v2.entydige h
 CROSS JOIN LATERAL (SELECT to_jsonb(h) j) a
 WHERE regnskapsperiode_til BETWEEN date '2023-01-01' AND date '2025-12-31'
 AND upper(trim(h.regnskapstype::text)) IN ('SELSKAP','SELSKAPSREGNSKAP','SELSKAPSREGNSKAP (S)')
 AND upper(trim(h.valuta::text))='NOK'
 AND to_char(h.regnskapsperiode_fra,'MMDD')='0101'
 AND to_char(h.regnskapsperiode_til,'MMDD')='1231'
 AND extract(year from h.regnskapsperiode_fra)=extract(year from h.regnskapsperiode_til)
), unique_years AS (
 SELECT org,y,max(profit) profit,max(equity) equity,max(sales) sales,max(ebit) ebit,max(divs) divs,count(*) cnt
 FROM base GROUP BY org,y
), latest AS (
 SELECT orgnr::text org,max(aarsresultat)::numeric profit,max(sum_egenkapital)::numeric equity,
 max(sum_driftsinntekter)::numeric sales,max(driftsresultat)::numeric ebit
 FROM public.regnskap_siste WHERE regnskapsaar::text='2025' GROUP BY orgnr HAVING count(*)=1
), merged AS (
 SELECT coalesce(a.org,l.org) org,coalesce(a.profit,l.profit) profit,coalesce(a.equity,l.equity) equity,
 coalesce(a.sales,l.sales) sales,coalesce(a.ebit,l.ebit) ebit,a.divs
 FROM (SELECT * FROM unique_years WHERE y=2025) a FULL JOIN latest l USING(org)
 WHERE coalesce(a.cnt,1)=1
)
SELECT m.*,CASE WHEN h.past IS NOT NULL THEN (m.profit+h.past)/3 END avg3
FROM merged m LEFT JOIN (SELECT org,sum(profit) past FROM unique_years WHERE y IN (2023,2024)
AND cnt=1 GROUP BY org HAVING count(profit)=2) h USING(org);
CREATE UNIQUE INDEX ON fin(org);
ANALYZE fin;
CREATE TABLE eierskap.ny_verdi AS
SELECT *,CASE WHEN equity IS NOT NULL AND profit IS NOT NULL THEN greatest(0,equity,10*profit) END val,
CASE WHEN equity IS NOT NULL AND avg3 IS NOT NULL THEN greatest(0,equity,10*avg3) END val3
FROM fin;
ALTER TABLE eierskap.ny_verdi ADD PRIMARY KEY(org);
ANALYZE eierskap.ny_verdi;
CREATE TEMP TABLE taxmatch ON COMMIT DROP AS
WITH combined AS (
 SELECT navn_sok n,fodselsaar::text ident,inntekt income,formue wealth,skatt tax,personinntekt_est wage,NULL::text post
 FROM skatt.skatt_vg WHERE aar=2025
 UNION ALL
 SELECT navn_sok,fodselsaar::text,inntekt,formue,skatt,personinntekt_est,lpad(postnummer::text,4,'0')
 FROM skatt.skatt_ba WHERE aar=2025
)
SELECT n,ident,max(income) income,max(wealth) wealth,max(wage) wage,max(post) post FROM combined
GROUP BY n,ident HAVING count(distinct (income,wealth,tax))=1 AND count(distinct post)<=1 AND count(distinct wage)<=1;
ANALYZE taxmatch;
