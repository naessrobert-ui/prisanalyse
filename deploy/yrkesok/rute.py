
@skatt_bp.route('/api/yrkesliste',methods=['GET','POST'])
def yrkesliste_2025():
    import statistics
    if request.method=='GET':
        rows=_sporring("SELECT yrke,count(*) antall FROM skatt.yrkesoek_2025 GROUP BY yrke ORDER BY lower(yrke)")
        if rows is None:
            abort(503)
        answer=jsonify(yrker=rows)
    else:
        q=request.get_json()
        if not isinstance(q,dict) or any(not isinstance(q.get(k,''),str) or len(q.get(k,''))>120 for k in ('yrke','filter','sort')):
            abort(400)
        key=q.get('sort','inntekt')
        page=q.get('page',0)
        if type(page)!=int or page<0 or key not in ('navn','firma','fodselsaar','inntekt','formue','skatt'):
            abort(400)
        rows=_sporring('SELECT id,navn,fodselsaar,inntekt,formue,skatt,firma,rolle,kilder,koblet,avvik FROM skatt.yrkesoek_2025 WHERE yrke=? ORDER BY navn_sok,id',(q.get('yrke',''),))
        if rows is None:
            abort(503)
        words=q.get('filter','').casefold().split()
        if words:
            def match(r):
                label=' '.join(str(r[k] or '') for k in ('navn','firma','rolle','kilder','fodselsaar')).casefold()
                return all(w in label for w in words)
            rows=[r for r in rows if match(r)]
        def sortkey(r):
            return r[key].casefold() if isinstance(r[key],str) else r[key]
        known=[r for r in rows if r[key] is not None]
        known.sort(key=sortkey,reverse=q.get('desc',True) is True)
        ordered=known+[r for r in rows if r[key] is None]
        stats={}
        for k in ('inntekt','formue','skatt'):
            vals=[r[k] for r in rows if r[k] is not None]
            stats[k]=statistics.median(vals) if vals else None
        page=min(page,max(0,(len(rows)-1)//50))
        answer=jsonify(total=len(rows),page=page,stats=stats,rows=ordered[page*50:page*50+50])
    answer.headers['Cache-Control']='private, no-store'
    return answer
