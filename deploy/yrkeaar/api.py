@skatt_bp.route('/api/yrkesliste',methods=['GET','POST'])
def yrkesliste_2025():
    import statistics
    if request.method=='GET':
        rows=_sporring("SELECT yrke,count(*) antall FROM skatt.yrker_med_aar GROUP BY yrke ORDER BY lower(yrke)")
        if rows is None:
            abort(503)
        answer=jsonify(yrker=rows)
    else:
        q=request.get_json()
        if not isinstance(q,dict) or any(not isinstance(q.get(k,''),str) or len(q.get(k,''))>120 for k in ('yrke','filter','sort')):
            abort(400)
        mode=q.get('mode','skatt')
        if mode not in ('skatt','resultat','verdi'):
            abort(400)
        key=q.get('sort','inntekt')
        page=q.get('page',0)
        if type(page)!=int or page<0 or key not in ('navn','firma','fodselsaar','inntekt','formue','skatt','profit','sales','ebit','value','gain','combined','scenario','avg3','gain3','value3','scenario3'):
            abort(400)
        rows=_sporring('SELECT id,navn,fodselsaar,inntekt,formue,skatt,aar,coalesce(firma,kommune) AS firma,rolle,kilder,koblet,avvik FROM skatt.yrker_med_aar WHERE yrke=? ORDER BY navn_sok,id',(q.get('yrke',''),))
        if rows is None:
            abort(503)
        words=q.get('filter','').casefold().split()
        if words:
            def match(r):
                label=' '.join(str(r[k] or '') for k in ('navn','firma','rolle','kilder','fodselsaar')).casefold()
                return all(w in label for w in words)
            rows=[r for r in rows if match(r)]
        total_before=len(rows)
        stamp=None
        if mode!='skatt':
            from yrkeaar import enrich
            stamp=enrich(rows) if rows else None
            primary='profit' if mode=='resultat' else 'value'
            if q.get('only') is True:
                rows=[r for r in rows if r[primary] is not None]
        elif key not in ('navn','firma','fodselsaar','inntekt','formue','skatt'):
            abort(400)
        def sortkey(r):
            return r[key].casefold() if isinstance(r[key],str) else r[key]
        known=[r for r in rows if r[key] is not None]
        known.sort(key=sortkey,reverse=q.get('desc',True) is True)
        ordered=known+[r for r in rows if r[key] is None]
        stats={}
        counts={}
        fields=dict(skatt=('inntekt','formue','skatt'),resultat=('inntekt','profit','combined'),verdi=('formue','value','scenario'))
        for k in fields[mode]:
            vals=[r[k] for r in rows if r[k] is not None]
            counts[k]=len(vals)
            stats[k]=statistics.median(vals) if vals else None
        page=min(page,max(0,(len(rows)-1)//50))
        answer=jsonify(stamp=stamp,counts=counts,before=total_before,total=len(rows),page=page,stats=stats,rows=ordered[page*50:page*50+50])
    answer.headers['Cache-Control']='private, no-store'
    return answer
