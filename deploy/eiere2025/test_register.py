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
from kobling import match
before,after=sql.split("CREATE TABLE eierskap.ny_personsum AS")
db.executescript(before)
taxes=[dict(t,valid_old=True,valid_geo=True,municipality=None) for t in db.execute('select * from taxmatch')]
links,_=match(taxes,db.execute("SELECT * FROM eierskap.person_2025"),{})
db.execute("CREATE TABLE links25(id,n,ident,method)")
db.executemany("INSERT INTO links25 VALUES(?,?,?,?)",links)
db.execute("CREATE TABLE taxlinks AS SELECT l.id,l.method,t.n,t.income,t.wealth,t.wage FROM links25 l JOIN taxmatch t USING(n,ident)")
db.executescript("CREATE TABLE eierskap.ny_personsum AS"+after)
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

# Beløp i kroner. Test ny kjøring med rettede kildetall og uendrede unntak.
reviewed = [
    ('988293628', -343419300000, 535991700000),
    ('933987515', -4522400000, 498551700000),
    ('993245887', 20316200000, 94457100000),
    ('927020556', -658300000, 165080600000),
    ('927115778', 1588000000, 46216200000),
    ('934407032', 207800000, 100000),
    ('926647725', -2027000000, 2025000000),
    ('931806556', 0, 2000000000),
    ('926304682', 12200000, 1701400000),
    ('934052358', 200000, 1473900000),
    ('923763295', -163895000000, -627210000000),
]
for corrected in (False, True):
    db.executescript("DROP TABLE checked; DROP TABLE eierskap.ny_verdi; DELETE FROM fin;")
    for org,p,e in reviewed:
        profit=(p+12000)/1000.0
        equity=(e+17000)/1000.0
        factor=1 if corrected else 1000
        db.execute("insert into fin values(?,?,?,300,200,100,?)",
                   (org,profit*factor,equity*factor,(profit*factor+600)/3))
    for org in ('930348163','932615118'):
        db.execute("insert into fin values(?,14906000,1125415000,0,0,NULL,NULL)",(org,))
    db.executescript(part)
    vals={v['org']:v for v in db.execute('select * from eierskap.ny_verdi')}
    assert len(vals)==13
    for org,p,e in reviewed:
        v=vals[org]
        profit=(p+12000)/1000.0
        equity=(e+17000)/1000.0
        assert v['profit']==profit and v['equity']==equity and v['val']==max(0,equity,10*profit)
        assert abs(v['avg3']-(profit+600)/3)<0.001
        assert (v['sales'],v['ebit'],v['divs'])==(300,200,100)
        assert bool(v['enhetsjustert'])!=corrected
    for org in ('930348163','932615118'):
        assert not vals[org]['enhetsjustert'] and vals[org]['val']==1125415000
print('OK: 11 nye justeringer, treårssnitt, behold og tom vurdering.')
