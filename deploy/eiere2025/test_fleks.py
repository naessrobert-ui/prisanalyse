from test_register import db,ROOT,re
from api import source25
import api,sys
sys.modules['norges_eiere_2025']=api
db.executescript("""create table alternatives(id,n,ident,method,tier);
insert into alternatives select id,n,ident,'Sannsynlig',1 from eierskap.ny_personsum where n='d';
insert into taxmatch values('alias','1972',0,0,1000,'5003');
insert into alternatives select id,'alias',ident,'Mulig',2 from eierskap.ny_personsum where n='c';""")
db.executescript(re.sub(r'(?m)^(ALTER TABLE|ANALYZE).*?$','',(ROOT/'fleks.sql').read_text()))
db.executescript('alter table eierskap.ny_personsum rename to person_arsdata_2025;alter table eierskap.ny_fleks rename to fleks_2025;')
from skattesum import enrich25
for level in [0,1,2]:
 rows=db.execute('select * from '+source25(level)+' order by wageplus desc nulls last,id').fetchall()
 assert len(set(x['id'] for x in rows))==len(rows)==10
 assert sum(x['taxmatch']!=None for x in rows)==1+level
 assert [x['wageplus'] for x in rows if x['wageplus'] is not None]==[[1200000],[1200000,10],[1200000,400,10]][level]
 def query(sql,args):
  sql=sql.replace('=ANY(?::text[])','=?')
  return [dict(x) for x in db.execute(sql,tuple(v[0] for v in args))]
 tax=[dict(navn='alias',fodselsaar=1972,postnummer='5003')]
 enrich25(tax,query,level=level)
 assert tax[0]['sum25']==(400 if level==2 else None)
print('OK: ingen dubletter, nivåer, sortering og tilbakekobling')
