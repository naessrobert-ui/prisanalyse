"""Kjør kjernen med små, syntetiske data. PostgreSQL-spesifikke uttrykk tilpasses SQLite."""
import sqlite3,re
from job import ROOT,metrics
db=sqlite3.connect(':memory:')
db.row_factory=sqlite3.Row
db.create_function('regexp',2,lambda p,s:bool(re.search(p,s or '')))
db.create_function('greatest',-1,lambda *vs:max(v for v in vs if v is not None))
db.executescript("""
attach ':memory:' as eierskap;
create table raw(org,title,cls,n,ident,place,country,qty,tot);
insert into raw values
('1','AS1','A','a','1970','1000 X','NO',30,100),
('1','AS1','B','a','1970','1000 X','NO',20,100),
('1','AS1','A','b','1970','1000 X','NO',50,100),
('2','AS2','A','b','1970','1000 X','NO',10,10),
('3','AS3','A','c','1972','1000 X','NO',1,1),
('4','AS4','A','d','1973','1000 X','NO',100,100),
('5','AS5','A','e','1970','1000 X','NO',1,1),
('6','AS6','A','e','1970','2000 Y','NO',1,1),
('7','AS7','A','f','1970','2000 Y','NO',1,1),
('7','AS7','A','f','1970','2000 Y','NO',1,1),
('8','AS8','A','g','1970','1000 X','NO',5,10),
('8','AS8','B','h','1970','1000 X','NO',30,50),
('123456789','Hold','A','i','1960','5000 X','NO',100,100),
('9','AS9','A','hold','123456789','5000 X','NO',100,100);
create table fin(org,profit,equity,sales,ebit,divs,avg3);
insert into fin values('1',1000000,2000000,4000000,500000,0,100000),('3',-600,-50,0,-450,NULL,NULL),('4',5,100,50,0,NULL,NULL);
create table taxmatch(n,ident,income,wealth,wage,post);
insert into taxmatch values('a','1970',500000,3000000,700000,'1000'),('e','1970',3,4,5,NULL),('d','1973',3,4,5,'3000');
""")
sql='CREATE TEMP TABLE issues'+(ROOT/'base.sql').read_text().split('CREATE TEMP TABLE issues')[1].split('CREATE TABLE eierskap.kilde')[0]
sql+='CREATE TEMP TABLE checked'+(ROOT/'financial.sql').read_text().split('CREATE TEMP TABLE checked')[1].split('CREATE TEMP TABLE taxmatch')[0]
sql+=(ROOT/'totals.sql').read_text().replace('METRICS',metrics())
sql=re.sub(r'(?m)^(?:CREATE (?:UNIQUE )?INDEX|ALTER TABLE|ANALYZE).*?$','',sql)
sql=sql.replace(' ON COMMIT DROP','').replace(' ~ ',' REGEXP ').replace('::numeric','*1.0').replace('now()','CURRENT_TIMESTAMP')
sql=sql.replace("bool_or(","max(")
db.executescript(sql)
r={x['n']:dict(x) for x in db.execute('select * from eierskap.ny_personsum')}
assert r['a']['val']==5000000 and r['a']['val3']==1000000 and r['a']['profit']==500000
assert r['a']['equity']==1000000 and r['a']['scenario']==7000000 and r['a']['wageplus']==1200000
assert r['b']['n_val']==1 and r['b']['posts']==2 and r['b']['val']==5000000 and r['b']['wageplus']==None
assert r['c']['val']==0 and r['c']['profit']==-600 and r['c']['val3']==None
assert r['d']['val']==100 and r['d']['taxmatch']==None and r['e']['taxmatch']==None
assert all(r[n]['known']==0 for n in 'fgh')
assert r['i']['indirect'] and 'hold' not in r
assert db.execute('select persons from eierskap.ny_status').fetchone()[0]==10
print('OK: 10 personkandidater, verdier, dekning, indirekte eierskap og skattetreff.')
# Skaler bare ved kjent avvik i 2025. En senere riktig leveranse skal gå uendret gjennom.
part=sql[sql.index('CREATE TEMP TABLE checked'):sql.index('CREATE TABLE eierskap.ny_personsum')]
for org,profit,eq,expected in [
 ('931198920',12771767000,43205037000,127717670),
 ('931198920',12771767,43205037,127717670),
 ('931198920',12771767,43205037000,127717670),
 ('931198920',12771767000,43205037,127717670),
 ('931198920',12771768,43205037,127717680),
 ('999999999',12771767000,43205037000,127717670000)]:
    db.executescript("DROP TABLE checked; DROP TABLE eierskap.ny_verdi; DELETE FROM fin;")
    db.execute("insert into fin values(?,?,?,NULL,-97153000,NULL,NULL)",(org,profit,eq))
    db.executescript(part)
    v=db.execute('select * from eierskap.ny_verdi').fetchone()
    assert v['val']==expected and v['val3'] is None
    if expected==127717670:
        assert v['equity']==43205037 and v['profit']==12771767
print('OK: skala, blandede kilder, senere leveranser, annet organisasjonsnummer.')
