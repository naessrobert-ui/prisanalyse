from datetime import datetime, timedelta, timezone
from scripts import temperaturkontroll as qc
from scripts import klima_norge as kn

DAY=datetime(2026,12,8,tzinfo=timezone.utc)
SID="SN60980"
META={SID:{"sted":"Fv5957 Giskebrua"}, "SN97251":{"sted":"Karasjok"}, "SN2":{"sted":"Rv92 Innland"}}


def rad(sid, el, t, v, **kw):
    return dict(id=sid,el=el,t=t.isoformat(),v=v,**kw)


def test_single_spike_dropped_real_cold_kept():
    day=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.9,offset="PT18H")
    real=rad("SN2",qc.DAY_ELEMENTS[0],DAY,-39.9,offset="PT18H")
    met=rad("SN97251",qc.DAY_ELEMENTS[0],DAY,-42)
    t=DAY+timedelta(hours=12)
    raw=[rad(SID,"air_temperature",t+timedelta(hours=h),v) for h,v in [(-1,3.1),(0,-39.9),(1,2.2)]]
    raw.extend(rad("SN2","air_temperature",t+timedelta(hours=h),v) for h,v in [(-1,-38.0),(0,-39.9),(1,-38.2)])
    qc._cache.clear()
    assert qc.filter_daily([day,real,met],META,lambda *a:raw,kn._dag)==[real,met]


def test_one_side_or_missing_data_not_evidence():
    d=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.9)
    t=DAY+timedelta(hours=12)
    qc._cache.clear()
    raw=[rad(SID,"air_temperature",t,-39.9),rad(SID,"air_temperature",t+timedelta(hours=1),0)]
    assert qc.filter_daily([d],META,lambda *a:raw,kn._dag)==[d]
    assert qc.filter_daily([d],META,lambda *a:[],kn._dag)==[d]


def test_same_spike_in_both_hourly_and_raw_is_not_corroboration():
    t=DAY+timedelta(hours=12)
    d=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.9)
    raw=[rad(SID,"air_temperature",t+timedelta(hours=h),v) for h,v in [(-1,1),(0,-39.9),(1,2)]]
    raw.append(rad(SID,qc.HOUR_ELEMENTS[1],t+timedelta(hours=1),-39.9))
    qc._cache.clear()
    assert qc.filter_daily([d],META,lambda *a:raw,kn._dag)==[]


def test_genuine_multi_hour_minus_forty():
    d=rad(SID,qc.DAY_ELEMENTS[0],DAY,-40.0)
    end=DAY+timedelta(hours=18)
    raw=[rad(SID,qc.HOUR_ELEMENTS[1],end-timedelta(hours=h),-39.8-h/10) for h in (1,2,3)]
    qc._cache.clear()
    assert qc.filter_daily([d],META,lambda *a:raw,kn._dag)==[d]


def test_complete_hourly_min_contradicts_daily():
    d=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.9)
    end=DAY+timedelta(hours=18)
    raw=[rad(SID,qc.HOUR_ELEMENTS[1],end-timedelta(hours=h),1.0) for h in range(24)]
    qc._cache.clear()
    assert qc.filter_daily([d],META,lambda *a:raw,kn._dag)==[]


def test_year_recomputes_suspect_month_using_remaining_days():
    m=rad(SID,"min(air_temperature P1M)",DAY.replace(day=1),-39.9)
    daily=[rad(SID,qc.DAY_ELEMENTS[0],DAY.replace(day=d),-39.9 if d==8 else (-6 if d==20 else 1.0)) for d in range(1,32)]
    t=DAY+timedelta(hours=12)
    hourly=[rad(SID,"air_temperature",t+timedelta(hours=h),v) for h,v in [(-1,3),(0,-39.9),(1,2)]]
    def fetch(ids,elements,interval):
        return daily if elements==qc.DAY_ELEMENTS else hourly
    qc._cache.clear()
    assert qc.filter_monthly([m],META,fetch,kn._dag)[0]["v"]==-6


def test_hot_spike_on_non_road_when_daily_context_disagrees():
    sid="SN2";v=36; meta={sid:{"sted":"Normal stasjon"}}
    d=rad(sid,qc.DAY_ELEMENTS[1],DAY,v)
    rows=[d,rad(sid,qc.DAY_ELEMENTS[2],DAY,10),
          rad(sid,qc.DAY_ELEMENTS[1],DAY-timedelta(days=1),10),
          rad(sid,qc.DAY_ELEMENTS[1],DAY+timedelta(days=1),11)]
    t=DAY+timedelta(hours=12)
    hourly=[rad(sid,"air_temperature",t+timedelta(hours=h),v) for h,v in [(-1,10),(0,36),(1,12)]]
    qc._cache.clear()
    assert d not in qc.filter_daily(rows,meta,lambda *a:hourly,kn._dag)


def test_repeated_floor_values_bracketed_by_normal_readings():
    d=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.9)
    t=DAY+timedelta(hours=10)
    # Sandhornøya-like: multiple consecutive floor readings, not genuine cold.
    raw=[rad(SID,"air_temperature",t+timedelta(minutes=m),v) for m,v in
         [(-50,-2.4),(-10,-2.5),(30,-39.9),(40,-39.9),(50,-39.9),(60,-39.8),(70,-2.1)]]
    qc._cache.clear()
    assert qc.filter_daily([d],META,lambda *a:raw,kn._dag)==[]


def test_dense_giskebrua_raw_values_contradict_daily_floor():
    d=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.9,offset="PT18H")
    end=DAY+timedelta(hours=18)
    raw=[rad(SID,"air_temperature",end-timedelta(minutes=10*h),2.7) for h in range(145)]
    qc._cache.clear()
    assert qc.filter_daily([d],META,lambda *a:raw,kn._dag)==[]


def test_real_cold_spell_gradual_transitions_kept():
    d=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.9)
    t=DAY+timedelta(hours=10)
    raw=[rad(SID,"air_temperature",t+timedelta(hours=h),v) for h,v in
         [(-3,-30),(-2,-34),(-1,-36),(0,-39.9),(1,-39.5),(2,-38),(3,-35),(4,-33)]]
    qc._cache.clear()
    assert qc.filter_daily([d],META,lambda *a:raw,kn._dag)==[d]


def test_sparse_unmatched_extreme_not_dropped():
    d=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.9)
    raw=[rad(SID,"air_temperature",DAY+timedelta(hours=h),3.0) for h in range(0,18,3)]
    qc._cache.clear()
    assert qc.filter_daily([d],META,lambda *a:raw,kn._dag)==[d]


def test_incomplete_but_strongly_disagreeing_road_record_held_out():
    d=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.7)
    raw=[rad(SID,"air_temperature",DAY+timedelta(hours=h),-1.9) for h in range(8)]
    qc._cache.clear()
    assert qc.filter_daily([d],META,lambda *a:raw,kn._dag)==[]


def test_repeated_known_sensor_floor_with_unconfirmed_adjacent_day():
    d1=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.9)
    d2=rad(SID,qc.DAY_ELEMENTS[0],DAY+timedelta(days=1),-39.8)
    t=DAY+timedelta(hours=10)
    raw=[rad(SID,"air_temperature",t+timedelta(hours=h),v) for h,v in [(-1,3),(0,-39.9),(1,2)]]
    # Day 2: incomplete episode boundary; normal measurements elsewhere.
    raw += [rad(SID,"air_temperature",t+timedelta(days=1,hours=h),v) for h,v in
            [(-7,1),(-6,2),(-5,1),(0,-39.8),(1,-39.8),(5,1)]]
    qc._cache.clear()
    assert qc.filter_daily([d1,d2],META,lambda *a:raw,kn._dag)==[]


def test_known_sensor_fault_does_not_remove_supported_real_cold():
    d1=rad(SID,qc.DAY_ELEMENTS[0],DAY,-39.9)
    d2=rad(SID,qc.DAY_ELEMENTS[0],DAY+timedelta(days=1),-39.8)
    t=DAY+timedelta(hours=10)
    raw=[rad(SID,"air_temperature",t+timedelta(hours=h),v) for h,v in [(-1,3),(0,-39.9),(1,2)]]
    raw += [rad(SID,"air_temperature",t+timedelta(days=1,hours=h),v) for h,v in
            [(-3,-30),(-2,-34),(-1,-36),(0,-39.8),(1,-39.5),(2,-38),(3,-35),(4,-33)]]
    qc._cache.clear()
    assert qc.filter_daily([d1,d2],META,lambda *a:raw,kn._dag)==[d2]


def test_winter_warm_vagsbotn_record_under_32_flagged():
    sid="SN50815"
    d=rad(sid,qc.DAY_ELEMENTS[1],DAY,30.6)
    t=DAY+timedelta(hours=10)
    raw=[rad(sid,"air_temperature",t+timedelta(minutes=m),v) for m,v in [(0,13),(10,30.6),(20,13.5)]]
    qc._cache.clear()
    assert qc.filter_daily([d],{sid:{"sted":"E39 Vågsbotn"}},lambda *a:raw,kn._dag)==[]


def test_winter_warm_dense_normal_series_disagrees():
    sid="SN50815"
    d=rad(sid,qc.DAY_ELEMENTS[1],DAY,30.6)
    t=DAY+timedelta(hours=18)
    raw=[rad(sid,"air_temperature",t-timedelta(minutes=10*h),19.1) for h in range(145)]
    qc._cache.clear()
    assert qc.filter_daily([d],{sid:{"sted":"E39 Vågsbotn"}},lambda *a:raw,kn._dag)==[]


def test_winter_foehn_record_with_gradual_support_kept():
    sid="SN50815"
    d=rad(sid,qc.DAY_ELEMENTS[1],DAY,22.0)
    t=DAY+timedelta(hours=10)
    raw=[rad(sid,"air_temperature",t+timedelta(hours=h),v) for h,v in [(-2,15),(-1,18),(0,22),(1,21),(2,19)]]
    qc._cache.clear()
    assert qc.filter_daily([d],{sid:{"sted":"E39 Vågsbotn"}},lambda *a:raw,kn._dag)==[d]


def test_summer_30_6_not_automatically_suspicious():
    sid="SN50815"
    d=rad(sid,qc.DAY_ELEMENTS[1],DAY.replace(month=7),30.6)
    def fetch(*args):raise AssertionError("ordinary summer temperature should not trigger extra calls")
    qc._cache.clear()
    assert qc.filter_daily([d],{sid:{"sted":"E39 Vågsbotn"}},fetch,kn._dag)==[d]


def test_annual_winter_hot_month_rechecked():
    sid="SN50815"
    m=rad(sid,"max(air_temperature P1M)",DAY.replace(day=1),30.6)
    daily=[rad(sid,qc.DAY_ELEMENTS[1],DAY.replace(day=d),30.6 if d==8 else (16 if d==20 else 10.0)) for d in range(1,32)]
    t=DAY+timedelta(hours=12)
    hourly=[rad(sid,"air_temperature",t+timedelta(hours=h),v) for h,v in [(-1,10),(0,30.6),(1,11)]]
    qc._cache.clear()
    assert qc.filter_monthly([m],{sid:{"sted":"E39 Vågsbotn"}},lambda i,e,t:daily if e==qc.DAY_ELEMENTS else hourly,kn._dag)[0]["v"]==16
