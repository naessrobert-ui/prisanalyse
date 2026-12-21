from utenaar import proposals
from skattesum import enrich25

areas={'4601':['Bergen',['5019']],'0301':['Oslo',['0101']]}
row=dict(id=1,yrke='test',navn='Test Navnesen',aar=2025,fodselsaar=None,kommune='Bergen',
         inntekt=100,formue=0,skatt=30)
owner=dict(n='test navnesen',ident='1980',place='5019 BERGEN',locations=1,country='NO',
           tax_name=None,n_profit=1,posts=1,profit=50)
tax=dict(n=owner['n'],ident='1980',income=100,wealth=0,tax=30,municipality='4601',
         post='5019',valid_old=True,valid_geo=True,wage=120)

def run(rows=[row],ts=[tax],os=[owner]):
    return list(proposals(rows,ts,os,areas))

assert run()[0][-3:]==('1980',120,50)
assert run(ts=[])[0][7]==1
assert run([dict(row,kommune=None)],[])[0][7]==2
assert run(ts=[dict(tax,tax=None)])[0][-3:]==(None,None,50)
assert run(os=[dict(owner,n_profit=0)])[0][-2:]==(120,None)
assert run(os=[dict(owner,profit=0)])[0][-1]==0
assert run([dict(row,navn='Test Midt Navnesen')])[0][-2:]==(120,50)
assert not run([dict(row,navn='Test Midt Navnesen')],[])
for changes in [dict(avvik=True),dict(aar=2024),dict(kommune='Oslo'),dict(fodselsaar=1981),dict(skatt=31)]:
    assert not run([dict(row,**changes)])
assert not run(ts=[tax,dict(tax,ident='1981')])
assert not run(ts=[],os=[owner,dict(owner,ident='1981')])
assert not run([row,dict(row,id=2,fodselsaar=1980)])
assert not run([row,dict(row,id=2)])
assert not run(ts=[dict(tax,valid_old=False)])
assert not run(ts=[dict(tax,post='0101')])
def query(sql,args):
    assert args==('test',0)
    return [dict(zip('rid yrke n income wealth tax town level25 method year25 wage profit'.split(),run()[0]))]
r=row.copy()
enrich25([r],query,occupation=True)
assert r['sum25'] is None
enrich25([r],query,occupation=True,missing_job='test')
assert r['sum25']==170 and not r['fodselsaar'] and r['aar_est']=='1980'
r=dict(row,formue=10)
enrich25([r],query,occupation=True,missing_job='test')
assert r['sum25'] is None
print('OK: treff uten år, tvetydighet, avvik, valgfri visning og endret kilde')
