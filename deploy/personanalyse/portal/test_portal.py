from pathlib import Path
from contextlib import contextmanager
from unittest.mock import patch
import json
from flask import Flask,Blueprint
import skatt_portal_api as m

def owner(id=1,**kw):
    return dict(id=id,n="test person",ident="1978",posts=2,n_val=2,val=100,taxmatch="ok",**kw)
def tax():
    return dict(navn="Test Person",navn_sok="test person",fodselsaar=1978)
def occ(linked):
    return {**tax(),"linked":linked}

def test():
    x=m.combine([owner()],[tax()],[occ(True)])
    assert len(x)==1 and x[0]["kind"]=="group" and x[0]["tax_key"]=="test person"
    x=m.combine([owner(),owner(2)],[tax()],[occ(False)])
    assert len(x)==1 and x[0]["owner_candidates"]==2 and x[0]["owner_id"] is None
    x=m.combine([{**owner(),"key_count":2}],[tax()],[])
    assert len(x)==1 and x[0]["owner_candidates"]==2
    x=m.combine([],[],[occ(False)])
    assert len(x)==1 and x[0]["kind"]=="group"
    assert m.exact_metrics([{"year":2025,"income":10,"wealth":0,"tax":5}],[])==(10,0,5)
    assert m.exact_metrics([{"year":2025,"income":10,"wealth":0,"tax":5},{"year":2025,"income":12,"wealth":0,"tax":6}],[])==(None,0,None)
    assert m.product(None,10) is None and m.product(1.1,10) is None and m.product(.5,10)==5
    assert m.graph_share(("1","X",2,10,20)) is None
    assert m.graph_share(("1","X",1,10,20))==.5
    roster=json.load(open("storting_2025_2029.json"))
    assert len(roster["rows"])==169 and sum(r["reg_interest"] for r in roster["rows"])==54
    assert any(r["storting_id"]=="NA" and "nikolai eivindssøn astrup" in r["aliases"] for r in roster["rows"])
    class Cursor:
        def fetchone(self):return {"updated":"v"}
        def fetchall(self):return []
    class Conn:
        def execute(self,*a):return Cursor()
        @contextmanager
        def transaction(self):yield
    vals={f"{i:09}":{"val":i,"val_naa":i*2} for i in range(1,206)}
    edges=[(f"{i:09}",f"Selskap {i}",1,1,2) for i in range(1,206)]
    with patch.object(m,"ranking",lambda c,o:vals),patch.object(m,"raw_accounts",lambda o:[]):
        p=m.eiertre(Conn(),"000000999",0,"2025",edges)
        p2=m.eiertre(Conn(),"000000999",100,"2025",edges)
        assert p["children"][0]["org"]=="000000205" and p["next"]=="100"
        assert p2["children"][0]["org"]=="000000105" and len(p2["children"])==100
    app=Flask("test",template_folder=str(Path.cwd()))
    bp=Blueprint("skatt",__name__,url_prefix="/skatt")
    m.register(bp);app.register_blueprint(bp)
    c=app.test_client()
    assert c.get("/skatt/api/portal/sok?q=1978").json["hits"]==[]
    assert c.get("/skatt/api/portal/person?kind=owner&id=0&birth=1978").status_code==400
    assert c.post("/skatt/api/portal/eiertre",json={"org":"bad"}).status_code==400
    assert c.post("/skatt/api/portal/eiertre",json={"org":"123456789","after":"43"}).status_code==400
    assert c.get("/skatt/api/portal/sok?q=1978").headers["Cache-Control"]=="private, no-store"
    print("Portal backend: 18 assertions, including exact/ambiguous matches, occupational fallback, null/zero, tax conflict, global value sorting and validation passed.")
if __name__=="__main__":test()
