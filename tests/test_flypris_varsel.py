"""Tester for flypris-varselet: ukeendringer, netto-retning som snur og pause mellom varsler."""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from scripts import flypris_varsel as fv  # noqa: E402


def _serie(verdier, felt="indeks", start_dag=1):
    return [{"dato": f"2026-12-{start_dag + i:02d}", felt: v} for i, v in enumerate(verdier)]


def _analyse(netto=0, idx=None, disp=None, dato="2026-12-10"):
    opp = max(netto, 0) + 5
    ned = opp - netto
    avvik = [{"retning": "opp"}] * opp + [{"retning": "ned"}] * ned
    return {
        "ok": True,
        "sammendrag": {"sist_hentet": dato},
        "avvik": avvik,
        "indeks": {"norwegian": idx or _serie([100] * 10)},
        "dispersjon": {"serie": disp or _serie([20] * 10, "gap_pst")},
    }


def test_ukeendring_bruker_maaling_minst_sju_dager_tilbake():
    serie = _serie([100, 101, 102, 103, 104, 105, 106, 107, 120])   # 1.-9. des.
    assert fv.ukeendring(serie, "indeks") == 120 - 101                  # 9. mot 2. des.
    assert fv.ukeendring(serie[:5], "indeks") is None                    # under en uke historikk


def test_samme_netto_retning_varsles_bare_naar_den_snur():
    varsel, state = fv.vurder(_analyse(netto=18), {"netto_regime": -1})
    assert varsel and "snudd" in varsel["grunner"][0] and state["netto_regime"] == 1
    varsel, state = fv.vurder(_analyse(netto=18), state)
    assert varsel is None and state["netto_regime"] == 1


def test_netto_under_terskel_endrer_ikke_retning():
    varsel, state = fv.vurder(_analyse(netto=-5), {"netto_regime": 1})
    assert varsel is None and state["netto_regime"] == 1


def test_dagsstoy_i_indeksen_varsler_ikke_men_ukefall_gjor():
    stoy = _serie([100, 104, 100, 104, 100, 104, 100, 104, 100, 104])
    assert fv.vurder(_analyse(idx=stoy), {})[0] is None
    fall = _serie([100, 100, 100, 98, 95, 92, 90, 88, 86, 84])
    varsel, _ = fv.vurder(_analyse(idx=fall), {})
    assert varsel and "siste uke" in varsel["grunner"][0]


def test_pause_mellom_varsler():
    fall = _serie([100, 100, 100, 98, 95, 92, 90, 88, 86, 80])
    assert fv.vurder(_analyse(idx=fall, dato="2026-12-10"), {"siste_varsel": "2026-12-08"})[0] is None
    assert fv.vurder(_analyse(idx=fall, dato="2026-12-10"), {"siste_varsel": "2026-12-07"})[0] is not None


def test_main_lagrer_tilstand_og_siste_varsel(monkeypatch, tmp_path):
    sti = tmp_path / "state.json"
    monkeypatch.setattr(fv, "STATE_PATH", sti)
    monkeypatch.setattr(fv, "full_analyse", lambda: _analyse(netto=-15, dato="2026-12-15"))
    sendt = []
    monkeypatch.setattr(fv, "send_epost", lambda v: sendt.append(v) or True)
    fv.main([])
    assert len(sendt) == 1
    assert fv.les_state(sti) == {"netto_regime": -1, "siste_varsel": "2026-12-15"}
    fv.main([])                                    # samme retning dagen etter: ingen ny e-post
    assert len(sendt) == 1


def test_dry_run_skriver_ikke_tilstand(monkeypatch, tmp_path):
    sti = tmp_path / "state.json"
    monkeypatch.setattr(fv, "STATE_PATH", sti)
    monkeypatch.setattr(fv, "full_analyse", lambda: _analyse(netto=-15))
    monkeypatch.setattr(fv, "send_epost", lambda v: (_ for _ in ()).throw(AssertionError("skal ikke sende")))
    fv.main(["--dry-run"])
    assert not sti.exists()
