from pathlib import Path
import importlib.util
import sqlite3
import sys
from types import SimpleNamespace
from unittest.mock import patch as mock_patch
from flask import Flask, Blueprint
from psycopg import sql

from eiertre import direkte, gyldig, metadata, register, snapshot, svar, PAGE_SIZE
import oppdater_eiertre

ROOT = Path(__file__).resolve().parents[2]


def test_validation_and_api():
    assert gyldig({"org": "123456789", "year": 2025})
    for q in ({"org": "123' OR 1=1", "year": 2025},
              {"org": "123456789", "year": "2025"},
              {"org": "123456789", "year": True},
              {"org": "123456789", "year": 2025, "after": "x"}):
        assert not gyldig(q)
    calls = []
    app = Flask(__name__)
    bp = Blueprint("skatt", __name__, url_prefix="/skatt")
    def load(org, year, after):
        calls.append((org, year, after))
        return {"children": [], "next": None}
    register(bp, loader=load)
    app.register_blueprint(bp)
    client = app.test_client()
    assert client.post("/skatt/api/eiertre", json={"org": "abc", "year": 2025}).status_code == 400
    assert not calls
    response = client.post("/skatt/api/eiertre", json={"org": "123456789", "year": 2024})
    assert response.status_code == 200
    assert response.headers["Cache-Control"] == "private, no-store"
    assert calls == [("123456789", 2024, "")]
    assert response.get_json() == {"children": [], "next": None}


def test_share_and_paging():
    rows = [("111111111", "Drift", 1, 50, 100),
            ("222222222", "To aksjeklasser", 2, 50, 100),
            ("333333333", "Ugyldig", 1, 200, 100)]
    values = {"111111111": {"value": 1000, "method": "drift", "missing": 1},
              "222222222": {"equity": 500, "industry": "64.20"}}
    r = svar(rows, {"111111111": ("03.21", "Havbruk")}, values)
    assert r["children"][0]["share"] == .5
    assert r["children"][0]["value"] == 1000
    assert r["children"][0]["industry_name"] == "Havbruk"
    assert r["children"][0]["model_missing"] == 1
    assert r["children"][1]["share"] is None
    assert r["children"][1]["value_source"] == "bokfort_ek"
    assert r["children"][2]["share"] is None and r["children"][2]["value"] is None
    many = [(f"{i:09}", f"Selskap {i}", 1, 1, 2) for i in range(1, PAGE_SIZE+2)]
    result = svar(many, {}, {})
    assert len(result["children"]) == PAGE_SIZE
    assert result["next"] == f"{PAGE_SIZE:09}"
    assert svar(many[-1:], {}, {})["next"] is None


def test_snapshot_uses_matching_year_only(tmp_path):
    a, b = tmp_path/"account.sqlite", tmp_path/"model.sqlite"
    with sqlite3.connect(a) as c:
        c.execute("CREATE TABLE a(org TEXT,y INTEGER,equity REAL,industry TEXT)")
        c.executemany("INSERT INTO a VALUES (?,?,?,?)", [
            ("111111111",2025,10,"03"),("111111111",2024,9,"03"),
            ("222222222",2025,20,"68"),("222222222",2025,21,"68")])
    with sqlite3.connect(b) as c:
        c.execute("CREATE TABLE selskap(org TEXT,verdi INTEGER,metode TEXT,eide_mangler INTEGER)")
        c.execute("INSERT INTO selskap VALUES('111111111',100,'drift',2)")
    r=snapshot(["111111111","222222222"],2025,a,b)
    assert r["111111111"]["value"]==100
    assert r["111111111"]["equity"]==10
    assert "222222222" not in r
    r=snapshot(["111111111"],2024,a,b)
    assert r["111111111"]=={"industry":"03","equity":9}


def test_directe_query_parameters_and_grouping():
    class Conn:
        read_only=False
        def execute(self, stmt, params=None):
            if params:
                self.stmt, self.params=stmt.as_string(None),params
            return SimpleNamespace(fetchall=lambda:[("111111111","Drift",1,20,100)])
    mock=SimpleNamespace(SHAREHOLDER_TABLE="shareholders",
        _load_table_columns=lambda c,t:("public",{"aar","orgnr","shareholder_identifier","company_name","shares_count","company_total_shares"}),
        _qualified_table=lambda s,t:sql.Identifier(s,t))
    conn=Conn()
    with mock_patch.dict(sys.modules,{"aksjonaer_routes":mock}):
        rows=direkte(conn,"123456789",2025,"000000001")
    assert conn.read_only
    assert conn.params==("123456789",2025,"000000001",PAGE_SIZE+1)
    assert "GROUP BY orgnr::text" in conn.stmt and "count(*)" in conn.stmt
    assert "123456789" not in conn.stmt
    assert rows[0][0]=="111111111"


def installed_panel():
    """Bruk de faktiske eksisterende installeringsstegene, uten å skrive eller starte tjenester."""
    import install, utvid, eiertall, oppdater_verdimodell
    spec = importlib.util.spec_from_file_location("eier_auto", ROOT/"deploy/personanalyse/automatisk-valg.py")
    auto = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(auto)
    # install.prepare uses cwd; recreate its template insertion without modifying files.
    html=(ROOT/"templates/skatt.html").read_text()
    panel=(ROOT/"deploy/personanalyse/panel.js").read_text()
    anchor="  async function visPerson(navn, fodselsaar) {"
    html=html.replace(anchor,panel+"\n"+anchor).replace(
        "      if (persongraf) persongraf.destroy();",
        "      personPanel(m,p);\n      if (persongraf) persongraf.destroy();",1)
    html=utvid.patch(html)
    html=auto.patch(html)
    _,html=eiertall.patch((ROOT/"skatt_routes.py").read_text(),html)
    html,_=oppdater_verdimodell.html_patch(html)
    return html


def test_patch_real_panel():
    old=installed_panel()
    patched=oppdater_eiertre.patch(old)
    assert "Personens aksjeverdi" in patched
    assert patched.count("if(index===1)eierTreBind(pane,a);")==1
    assert patched.count("function eierTreBind(")==1
    assert oppdater_eiertre.patch(patched)==patched
    # Behold de andre fanene og valgfunksjonen.
    for marker in ("Eierår", "Inntjening", "Formue", "eierValgPerAar"):
        assert marker in patched
