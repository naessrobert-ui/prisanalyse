CREATE TABLE eierskap.ny_personsum AS
WITH sums AS (
 SELECT o.id,count(*) posts,count(share) known,max(share) biggest,
 bool_or(owns_other) indirect,
 METRICS
 FROM eierskap.poster_2025 o LEFT JOIN eierskap.ny_verdi v USING(org)
 GROUP BY o.id
)
SELECT s.*,p.n,p.ident,p.place,p.country,p.locations,
 t.income,t.wealth,t.wage,
 CASE WHEN t.n IS NULL THEN NULL WHEN t.post IS NOT NULL THEN 'Navn, år og postnummer' ELSE 'Navn og år' END taxmatch,
 CASE WHEN s.n_gain=s.posts THEN t.wealth+s.gain END scenario,
 CASE WHEN s.n_profit=s.posts THEN t.wage+s.profit END wageplus
FROM sums s JOIN eierskap.person_2025 p USING(id)
LEFT JOIN taxmatch t ON t.n=p.n AND t.ident=p.ident AND p.locations=1
 AND (t.post IS NULL OR substring(p.place,1,4)=t.post);
ALTER TABLE eierskap.ny_personsum ADD PRIMARY KEY(id);
CREATE INDEX ON eierskap.ny_personsum(n text_pattern_ops);
CREATE TABLE eierskap.ny_status AS
SELECT now() updated,count(*) persons,count(*) FILTER(WHERE biggest>=0.5) majority,
 count(*) FILTER(WHERE biggest=1) sole,count(*) FILTER(WHERE indirect) via,
 count(*) FILTER(WHERE locations>1) ambiguous,count(*) FILTER(WHERE taxmatch IS NOT NULL) skatt,
 count(*) FILTER(WHERE n_val=posts) complete,count(*) FILTER(WHERE n_val>0 AND n_val<posts) partial,
 count(*) FILTER(WHERE n_val3=posts) three_years,
 count(*) FILTER(WHERE n_profit=posts) earnings,sum(posts) positions,sum(known) known_positions,
 (SELECT count(distinct org) FROM eierskap.poster_2025) companies,
 (SELECT count(distinct org) FROM eierskap.poster_2025 JOIN eierskap.ny_verdi USING(org) WHERE val IS NOT NULL) covered
FROM eierskap.ny_personsum;
