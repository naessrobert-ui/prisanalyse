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
CREATE TEMP TABLE checked ON COMMIT DROP AS
-- Manuell kontroll 20.12.2026. Sammenlign med uttrekkets presisjon
-- (0,1 mill. kr), men del alltid originalbeløpet i kroner.
WITH reviewed(org,profit_ref,equity_ref) AS (VALUES
 ('988293628',-343419300000,535991700000),
 ('933987515',-4522400000,498551700000),
 ('993245887',20316200000,94457100000),
 ('927020556',-658300000,165080600000),
 ('927115778',1588000000,46216200000),
 ('934407032',207800000,100000),
 ('926647725',-2027000000,2025000000),
 ('931806556',0,2000000000),
 ('926304682',12200000,1701400000),
 ('934052358',200000,1473900000),
 ('923763295',-163895000000,-627210000000)
)
SELECT f.*,
 CASE WHEN f.org='931198920' AND profit=12771767000 AND equity IN (43205037000,43205037) THEN 1000
      WHEN r.org IS NOT NULL AND round(profit/100000.0)=r.profit_ref/100000
       AND (r.profit_ref<>0 OR round(equity/100000.0)=r.equity_ref/100000) THEN 1000
      ELSE 1 END pf,
 CASE WHEN f.org='931198920' AND equity=43205037000 AND profit IN (12771767000,12771767) THEN 1000
      WHEN r.org IS NOT NULL AND round(equity/100000.0)=r.equity_ref/100000 THEN 1000
      ELSE 1 END ef
FROM fin f LEFT JOIN reviewed r ON r.org=f.org;
CREATE TABLE eierskap.ny_verdi AS
WITH adjusted AS (
 SELECT org,profit/pf AS profit,equity/ef AS equity,sales,
 CASE WHEN org='931198920' AND ebit=-97153000 AND (pf=1000 OR ef=1000) THEN NULL ELSE ebit END ebit,
 divs,CASE WHEN pf=1 THEN avg3 ELSE (avg3*3-profit+profit/pf)/3 END avg3,
 (pf=1000 OR ef=1000) AS enhetsjustert
 FROM checked
)
SELECT *,CASE WHEN equity IS NOT NULL AND profit IS NOT NULL THEN greatest(0,equity,10*profit) END val,
CASE WHEN equity IS NOT NULL AND avg3 IS NOT NULL THEN greatest(0,equity,10*avg3) END val3
FROM adjusted;
ALTER TABLE eierskap.ny_verdi ADD PRIMARY KEY(org);
ANALYZE eierskap.ny_verdi;
CREATE TEMP TABLE taxmatch ON COMMIT DROP AS
WITH combined AS (
 SELECT navn_sok n,fodselsaar::text ident,inntekt income,formue wealth,skatt tax,personinntekt_est wage,NULL::text post,lpad(nullif(trim(kommune::text),''),4,'0') municipality
 FROM skatt.skatt_vg WHERE aar=2025
 UNION ALL
 SELECT navn_sok,fodselsaar::text,inntekt,formue,skatt,personinntekt_est,lpad(postnummer::text,4,'0'),NULL::text
 FROM skatt.skatt_ba WHERE aar=2025
)
SELECT n,ident,max(income) income,max(wealth) wealth,max(tax) tax,max(wage) wage,max(post) post,
 max(municipality) municipality,count(distinct municipality)<=1 valid_geo,
 (count(distinct (income,wealth,tax))=1 AND count(distinct post)<=1 AND count(distinct wage)<=1) valid_old
 FROM combined GROUP BY n,ident;
ANALYZE taxmatch;
CREATE TABLE eierskap.ny_avvik AS
WITH quality AS (
 SELECT r.orgnr::text org,r.regnskapsperiode_til period_end,
 r.aarsresultat::numeric result_last,r.sum_egenkapital::numeric equity_last,
 r.sum_eiendeler::numeric assets,r.sum_egenkapital_gjeld::numeric balance,
 r.regnskapsperiode_til IS NOT NULL AND extract(year FROM r.regnskapsperiode_til)<>2025 AS wrong_year,
 abs(r.sum_eiendeler::numeric) BETWEEN 900*abs(r.sum_egenkapital_gjeld::numeric) AND 1100*abs(r.sum_egenkapital_gjeld::numeric)
 AND abs(r.sum_egenkapital_gjeld::numeric)>=1000 AS scale_balance
 FROM public.regnskap_siste r WHERE r.regnskapsaar::text='2025'
), flags AS (
 SELECT q.*,f.profit result_used,f.equity equity_used,v.val,v.enhetsjustert,
 (abs(q.result_last)>=1000000 AND abs(f.profit)>=1000 AND abs(q.result_last-1000*f.profit)<=500000
 AND abs(q.result_last-1000*f.profit)<=0.01*abs(q.result_last))
 OR (abs(q.equity_last)>=1000000 AND abs(f.equity)>=1000 AND abs(q.equity_last-1000*f.equity)<=500000
 AND abs(q.equity_last-1000*f.equity)<=0.01*abs(q.equity_last)) AS scale_source,
 (abs(f.equity)>=1000000000 AND abs(q.balance)>0 AND abs(f.equity)>100*abs(q.balance)) AS large_jump
 FROM quality q LEFT JOIN fin f USING(org) LEFT JOIN eierskap.ny_verdi v USING(org)
)
SELECT * FROM flags WHERE wrong_year OR scale_balance OR scale_source OR large_jump OR enhetsjustert;
