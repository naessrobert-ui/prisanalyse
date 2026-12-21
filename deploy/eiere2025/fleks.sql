CREATE TABLE eierskap.ny_fleks AS
SELECT p.* FROM eierskap.ny_personsum p JOIN alternatives a USING(id)
WHERE p.taxmatch IS NULL;
ALTER TABLE eierskap.ny_fleks ADD PRIMARY KEY(id);
UPDATE eierskap.ny_fleks AS p SET
 tier=a.tier,taxmatch=a.method,tax_name=t.n,income=t.income,wealth=t.wealth,wage=t.wage,
 scenario=CASE WHEN p.n_gain=p.posts THEN t.wealth+p.gain END,
 wageplus=CASE WHEN p.n_profit=p.posts THEN t.wage+p.profit END
FROM alternatives a JOIN taxmatch t USING(n,ident)
WHERE p.id=a.id;
ANALYZE eierskap.ny_fleks;
