from contextlib import contextmanager
from unittest.mock import patch
from flask import Flask,Blueprint
import skatt_portal_api as m

def owner(id=1,**kw):
    return {**dict(id=id,n="test person",ident="1978",posts=2,n_val=2,val=100,taxmatch=None,from_owner=True,income=None,wealth=None),**kw}
def tax():return dict(navn="Test Person",navn_sok="test person",fodselsaar=1978)
def occ(linked=False):return {**tax(),"linked":linked}
def test():
    a=m.combine([owner()],[tax()],[occ()])
    assert len(a)==1 and a[0]["kind"]=="group" and "Skatt" in a[0]["source"] and "Yrke" in a[0]["source"]
    a=m.combine([owner(),owner(2)],[tax()],[occ()])
    assert len(a)==1 and a[0]["owner_candidates"]==2 and a[0]["owner_id"] is None
    a=m.combine([owner(marks=["NHH · førsteamanuensis"])],[],[])
    assert len(a)==1 and "NHH · førsteamanuensis" in a[0]["source"]
    a=m.combine([owner(from_owner=False,posts=0,marks=["NHH · Professor"],ident="")],[],[])
    assert len(a)==1 and a[0]["kind"]=="group" and a[0]["birth"] is None and not a[0]["owner_id"]
    assert m.exact_metrics([dict(year=2025,income=1,wealth=0,tax=2,source="VG"),dict(year=2025,income=3,wealth=0,tax=4,source="BA")],[])==(None,0,None)
    assert m.exact_metrics([dict(year=2025,income=1,wealth=0,tax=2,source="VG"),dict(year=2025,income=3,wealth=4,tax=4,source="E24")],[])==(1,0,2)
    class Cursor:
        def fetchone(self):return {"updated":"version"}
    class Conn:
        def execute(self,*a):return Cursor()
    c=Conn();occrow=dict(yrke="Kjøpmann",firma="Butikk",rolle=None,kilder="E24",koblet=False,avvik=False,inntekt=500,formue=200,skatt=150)
    with patch.object(m.nhh_matching,"load",lambda *a:{}),patch.object(m,"indexed_people",lambda c,n,b:[owner(marks=["NHH · førsteamanuensis"])]),patch.object(m,"tax_for",lambda *a:[]),patch.object(m,"occupations_for",lambda *a:[occrow]),patch.object(m,"holdings",lambda *a:([{"org":"123456789"}],False)):
        result=m.person(c,"group","test person",1978)
        assert result["metrics"]==dict(income=500,wealth=200,tax=150,share_value=100,real_wealth=100)
        assert result["holdings"] and len(result["occupations"])==2 and "NHH" in result["source"]
    with patch.object(m.nhh_matching,"load",lambda *a:{}),patch.object(m,"indexed_people",lambda c,n,b:[owner(),owner(2)]),patch.object(m,"tax_for",lambda *a:[]),patch.object(m,"occupations_for",lambda *a:[occrow]):
        result=m.person(c,"group","test person",1978)
        assert result["metrics"]["share_value"] is None and len(result["owner_candidates"])==2 and not result["holdings"]
    with patch.object(m.nhh_matching,"load",lambda *a:{}),patch.object(m,"indexed_people",lambda c,n,b:[owner(from_owner=False,posts=0,income=100,wealth=0,marks=["NHH · Professor"])]),patch.object(m,"tax_for",lambda *a:[]),patch.object(m,"occupations_for",lambda *a:[]):
        result=m.person(c,"group","test person",1978)
        assert result["metrics"]==dict(income=100,wealth=0,tax=None,share_value=None,real_wealth=0)
    o=owner(wealth=1000,gain=250,val=600)
    assert m.real_wealth([o],[o],1000)[0]==1250
    assert m.real_wealth([o,owner(2)],[o],1000)[0] is None
    assert m.real_wealth([owner(wealth=None,val=600)],[o],1000)[0]==600
    assert m.real_wealth([],[],0)[0]==0
    alias=("test p.",None);canonical=("test person",1978)
    alias_occ={**occrow,"yrke":"professor","firma":"NHH","inntekt":500,"formue":200,"skatt":150}
    with patch.object(m.nhh_matching,"load",lambda *a:{alias:canonical}),patch.object(m,"indexed_people",lambda c,n,b:[owner(marks=["NHH · Professor"])] if b==1978 else []),patch.object(m,"tax_for",lambda *a:[]),patch.object(m,"occupations_for",lambda c,n,b:[alias_occ] if b is None else []),patch.object(m,"holdings",lambda *a:([{"org":"123456789"}],False)):
        result=m.person(c,"group","test p.",None)
        assert result["birth"]==1978 and result["metrics"]["tax"]==150 and result["metrics"]["share_value"]==100
        assert "navnevariant" in result["match_note"] and len(result["occupations"])==2
    app=Flask("test");bp=Blueprint("skatt",__name__,url_prefix="/skatt");m.register(bp);app.register_blueprint(bp)
    # No-year group request is supported; invalid owner still rejected.
    assert app.test_client().get("/skatt/api/portal/person?kind=owner&id=0&birth=1978").status_code==400
    print("Unified search: one card, ambiguity, NHH/without shares, real data precedence and null/zero passed.")
if __name__=="__main__":test()
