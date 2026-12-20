def _yrkedata_2025(nokkel, fodselsaar):
    try:
        rader = _sporring("SELECT detaljer FROM skatt.yrke_profiler_2025 WHERE status='treff' AND navn_sok=? AND fodselsaar=?", (nokkel, fodselsaar))
        return rader[0]['detaljer'] if rader else []
    except Exception as exc:
        from flask import current_app
        current_app.logger.warning("Yrkesoppslag feilet (%s)",type(exc).__name__)
        return []

def _yrketreff_2025(deler):
    ordliste=[''.join(c for c in s if c.isalnum() or c in "-.'") for s in deler]
    if sum(len(s) for s in ordliste)<3:
        return []
    vilkar=" AND ".join("navn_sok LIKE ?" for s in ordliste)
    try:
        return _sporring("SELECT navn,fodselsaar,detaljer,status,inntekt,formue,skatt FROM skatt.yrke_profiler_2025 WHERE status<>'treff' AND "+vilkar+" ORDER BY (navn_sok=?) DESC,navn_sok,fodselsaar,id LIMIT 20",
            ['%'+s+'%' for s in ordliste]+[' '.join(ordliste)]) or []
    except Exception as exc:
        from flask import current_app
        current_app.logger.warning("Yrkesdata utilgjengelig (%s)",type(exc).__name__)
        return None
