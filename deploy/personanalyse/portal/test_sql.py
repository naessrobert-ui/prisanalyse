import json,subprocess,re
import skatt_portal_api as m
import search_table as t
class Cursor:
    def __init__(self,rows):self.rows=rows
    def fetchall(self):return self.rows
    def fetchone(self):return self.rows[0] if self.rows else None
class Conn:
    def __init__(self):
        self.p=subprocess.Popen(["node","synthetic_db.cjs"],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
        assert json.loads(self.p.stdout.readline())["ready"]
    def execute(self,sql,params=()):
        i=iter(range(1,len(params)+1));sql=re.sub("%s",lambda _:f"${next(i)}",sql)
        self.p.stdin.write(json.dumps({"sql":sql,"params":params})+"\n");self.p.stdin.flush()
        result=json.loads(self.p.stdout.readline())
        if "error" in result:raise RuntimeError(result["error"]+"\n"+sql)
        return Cursor(result["rows"])
    def close(self):self.p.stdin.close();self.p.wait(timeout=20)
import os
c=Conn()
try:
    if os.environ.get("NHH_FIXTURES"):
        import nhh_matching
        aliases=nhh_matching.load(c,m)
        assert aliases=={("kari m. andersen",None):("kari marie andersen",1980)},aliases
        rows=t.table(c,m,["kari","andersen"],"name","asc",0)
        assert rows["total"]==2,rows
        merged=[r for r in rows["hits"] if r["birth"]==1980][0]
        assert merged["name"]=="Kari Marie Andersen" and merged["tax"]==10000 and merged["share_value"]==200000 and merged["real_wealth"]==540000
        assert "NHH-kildene" in merged["match_note"]
        rows=t.table(c,m,["kari","m."],"name","asc",0)
        assert rows["total"]==1 and rows["hits"][0]["birth"]==1980
        print("NHH SQL: verified amount + name alias merged, mismatch and ambiguous initials retained.")
        raise SystemExit(0)

    first=t.table(c,m,["nhh"],"share_value","desc",0)
    assert first["total"]==120 and len(first["hits"])==50 and first["more"]
    assert first["hits"][0]["name"]=="Test 119"
    assert first["hits"][0]["real_wealth"]==17850
    real=t.table(c,m,["nhh"],"real_wealth","desc",0)
    assert real["hits"][0]["name"]=="Test 119" and real["total"]==120
    second=t.table(c,m,["nhh"],"share_value","desc",1)
    assert second["hits"][0]["name"]=="Test 069"
    last=t.table(c,m,["nhh"],"share_value","asc",2)
    assert len(last["hits"])==20 and last["hits"][-1]["share_value"] is None and not last["more"]
    first=t.table(c,m,["nhh"],"wage","desc",0)
    assert first["hits"][0]["name"]=="Test 120" and first["hits"][0]["wage"]==120000
    x=t.table(c,m,["rema"],"income","desc",0)
    assert x["total"]==2 and x["hits"][0]["name"]=="Ukjent Eier" and x["hits"][0]["income"]==700
    x=t.table(c,m,["test","001"],"name","asc",0)
    assert x["hits"][0]["income"]==25 and x["hits"][0]["wealth"]==0 and x["hits"][0]["tax"]==10 and x["hits"][0]["wage"]==40
    x=t.table(c,m,["test","002"],"name","asc",0)
    assert x["total"]==1 and x["hits"][0]["share_value"] is None and x["hits"][0]["owner_candidates"]==2 and x["hits"][0]["real_wealth"] is None
    print("Real PostgreSQL (PGlite): 120 rows, globally sorted across 50-row pages, NHH no-share, REMA occupation, official source precedence, ambiguity and null/zero passed.")
finally:c.close()
