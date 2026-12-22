"""Vis 2025-tall fra Norges eiere i de private skattelistene."""
from pathlib import Path
import os,sys,subprocess as sp,tempfile,time

def enrich25(rows,query,*,occupation=False,level=0,missing_job=None):
    if type(level)!=int or level not in (0,1,2):
        from flask import abort
        abort(400)
    by_key={}
    for r in rows:
        if not occupation and str(r.get('aar',2025))!='2025':continue
        r.update(sum25=None,andel25=None,lonn25=None if occupation else r.get('personinntekt_est'))
        if occupation:
            r.update(period='2025',coverage='Ingen sikker kobling')
        if r.get('avvik'):
            r['coverage']='Kildeavvik'
            continue
        n=' '.join((r.get('navn') or '').casefold().split())
        b=str(r.get('fodselsaar') or '')
        if n and len(b)==4 and b.isdigit():by_key.setdefault((n,b),[]).append(r)
    if occupation and missing_job:_missing(rows,query,level,missing_job)
    if not by_key:return
    names=sorted({n for n,b in by_key})
    sql="""SELECT n,tax_name,ident,place,profit,n_profit,posts,wage,wageplus,taxmatch,income,wealth
           FROM eierskap.person_arsdata_2025 WHERE locations=1 AND (n=ANY(?::text[]) OR tax_name=ANY(?::text[]))"""
    if level:
        from norges_eiere_2025 import source25
        sql=sql.replace('SELECT n,tax_name','SELECT tier,n,tax_name').replace('eierskap.person_arsdata_2025',source25(level))
    matches={}
    try:
        found=query(sql,(names,names))
    except Exception:
        if occupation:raise
        import logging
        logging.getLogger(__name__).warning('Eiertall 2025 utilgjengelige')
        return
    for row in found or []:
        tax_name=row.get('tax_name')
        owner_name=row['n']
        # Bruk skattenavnet på skattelistene. Unngå dobbeltføring i samme yrkesliste.
        if tax_name and (not occupation or (tax_name,row['ident']) in by_key):
            key=tax_name,row['ident']
        else:
            key=owner_name,row['ident']
        matches[key]=None if key in matches else row
    for key,group in by_key.items():
        owner=matches.get(key)
        if not owner:continue
        for r in group:
            if not occupation and not owner['taxmatch']:continue
            if not owner.get('tier') and r.get('postnummer') and str(r['postnummer']).zfill(4)!=owner['place'][:4]:continue
            if str(r.get('aar',2025))=='2025' and any(
                r.get(a) is not None and owner[b] is not None and r[a]!=owner[b]
                for a,b in [('inntekt','income'),('formue','wealth'),('personinntekt_est','wage')]):
                if occupation:r['coverage']='Avvik mot skattetall'
                continue
            if owner.get('tier'):r['nivaa25']=owner['tier']
            if (owner['taxmatch'] or '').startswith('Mulig treff'):
                r['mulig25']=True
            if owner['n_profit']==owner['posts']:r['andel25']=owner['profit']
            if owner['taxmatch']:
                r['lonn25']=owner['wage']
                if r['andel25'] is not None and r['lonn25'] is not None:r['sum25']=owner['wageplus']
            if occupation:
                r['coverage']=(owner['taxmatch'] or 'Kun navn og fødselsår')+' · '+str(owner['n_profit'])+'/'+str(owner['posts'])+' resultater'

def once(s,a,b):
    if s.count(a)!=1:raise RuntimeError('Ukjent versjon ved '+a[:60]+'. Ingen endring.')
    return s.replace(a,b)

def patch(py,html):
    if 'from skattesum import enrich25' in py and 'data-mode="sum25"' in html:return py,html
    i=py.index('def yrkesliste_2025():')
    j=py.index('    return answer',i)
    y=py[i:j]
    if 'coalesce(firma,kommune) AS firma' in y:
        y=once(y,'coalesce(firma,kommune) AS firma','coalesce(firma,kommune) AS firma,kommune')
        y=once(y,"('navn','firma','rolle','kilder','fodselsaar')","('navn','firma','kommune','rolle','kilder','fodselsaar')")
    y=once(y,"('skatt','resultat','verdi')","('skatt','resultat','verdi','sum25')")
    y=once(y,"'gain3','value3','scenario3')","'gain3','value3','scenario3','sum25','lonn25','andel25')")
    y=once(y,"        if mode!='skatt':", """        if (key in ('sum25','lonn25','andel25') and mode!='sum25'
            or mode=='sum25' and key not in ('navn','fodselsaar','firma','sum25','lonn25','andel25')):
            abort(400)
        if mode=='sum25':
            enrich25(rows,_sporring,occupation=True)
            if q.get('only') is True:
                rows=[r for r in rows if r['sum25'] is not None]
        elif mode!='skatt':""")
    y=once(y,'fields=dict(skatt=',"fields=dict(sum25=('sum25','lonn25','andel25'),skatt=")
    py=py[:i]+y+py[j:]
    py=once(py,'    svar["lister"] = lister','''    if aar==2025:
        enrich25([r for group in lister.values() for r in group]+svar.get("utvidet",[]),_sporring)
    svar["lister"] = lister''')
    py=once(py,'    return jsonify({"kode": pnr,','''    if aar==2025:
        for r in rader:r["postnummer"]=pnr
        enrich25(rader,_sporring)
    return jsonify({"kode": pnr,''')
    py=once(py,'    _legg_til_utbytteskatt(ba_rader)\n','    _legg_til_utbytteskatt(ba_rader)\n    enrich25(vg_rader+ba_rader,_sporring)\n')
    py+='\nfrom skattesum import enrich25\n'
    i=html.index('  function visYrke(start){')
    j=html.index('\n    draw();\n  }',i)
    y=html[i:j]
    y=once(y,'<button data-mode="resultat">','<button data-mode="sum25">Lønn + resultat 2025</button><button data-mode="resultat">')
    y=once(y,'const heads={','const heads={sum25:[["sum25","Lønn + resultat 2025"],["lonn25","Est. lønn 2025"],["andel25","Resultatandel 2025"]],')
    y=once(y,'sort=mode==="skatt"?','sort=mode==="sum25"?"sum25":mode==="skatt"?')
    y=once(y,'      extra.hidden=', '''      only.nextSibling.textContent=mode==="sum25"?" Bare med begge tall":" Bare med eiertall";
      extra.hidden=''')
    y=once(y,'      if(mode==="skatt")return "";','''      if(mode==="skatt")return "";
      if(mode==="sum25")return '<p class="note"><strong>'+j.counts.sum25+' av '+j.before+' med begge tall</strong>. Yrkeslisten gjelder '+year+'. Alle beløp her gjelder 2025. Estimert lønn pluss eierens andel av årsresultatet i direkte eide selskaper. Dette er beregnet inntjening, ikke utbetalt lønn. Strek betyr at grunnlaget mangler. Navnelikhet kan gi feil treff.</p>';''')
    html=html[:i]+y+html[j:]
    i=html.index('  function visListe()')
    j=html.index('  const PERIODE_KOL',i)
    segment=html[i:j]
    head='<th>Inntekt</th><th>Formue</th>'
    if segment.count(head)!=2:raise RuntimeError('Ukjent listemal')
    segment=segment.replace(head,"<th>Inntekt</th>' + sumHode25(S.aar) + '<th>Formue</th>")
    cell="kr(r.inntekt) + '</td><td>' + kr(r.formue)"
    if segment.count(cell)!=2:raise RuntimeError('Ukjente skatterader')
    segment=segment.replace(cell,"kr(r.inntekt) + '</td>' + sumRad25(r,S.aar) + '<td>' + kr(r.formue)")
    html=html[:i]+"""  function sumHode25(year) {
    return Number(year)===2025?'<th title="Estimert lønn pluss direkte resultatandel. Krever begge tall. Mulig navnetreff.">Lønn + resultat 2025</th><th>Resultatandel 2025</th>':'';
  }
  function sumRad25(r,year) {
    return Number(year)===2025?'<td>'+kr(r.sum25)+'</td><td>'+kr(r.andel25)+'</td>':'';
  }
"""+segment+html[j:]
    html=once(html,'<th>Est. finans</th><th>Eff. skatt</th>',"""<th>Est. finans</th><th>Eff. skatt</th>' + sumHode25(perAar[2025]?2025:0) + '""")
    html=once(html,"nf1.format(x.r.effektiv_skatt) + \" %\" : \"–\") + '</td></tr>'","nf1.format(x.r.effektiv_skatt) + \" %\" : \"–\") + '</td>' + sumRad25(x.r,perAar[2025]?2025:0) + '</tr>'")
    return py,html

def mark_links(html):
    if 'function sumRad25' in html and 'r.mulig25' not in html:
        html=once(html,"return Number(year)===2025?'<td>'+kr(r.sum25)+'</td><td>'+kr(r.andel25)+'</td>':'';",
            """const mark=r.mulig25?'<small title="Mulig treff basert på første fornavn, etternavn, fødselsår og geografi"> (mulig treff)</small>':'';
    return Number(year)===2025?'<td>'+kr(r.sum25)+'</td><td>'+kr(r.andel25)+(r.andel25==null?'':mark)+'</td>':'';""")
    return html

def levels(py,html):
    if 'data-yrkenivaa' in html and 'level=q.get(' in py:return py,html
    py=once(py,'enrich25(rows,_sporring,occupation=True)',"enrich25(rows,_sporring,occupation=True,level=q.get('level',0))")
    for arg in ('[r for group in lister.values() for r in group]+svar.get("utvidet",[])','rader','vg_rader+ba_rader'):
        py=once(py,'enrich25('+arg+',_sporring)',"enrich25("+arg+",_sporring,level=request.args.get('nivaa25',0,type=int))")
    opts='<option value="0">Standard</option><option value="1">+ Sannsynlige</option><option value="2">+ Sannsynlige og mulige</option>'
    html=once(html,'<button data-mode="sum25">','<label>Skattekobling <select data-yrkenivaa>'+opts+'</select></label><button data-mode="sum25">')
    html=once(html,'      only.nextSibling.textContent=',"""      extra.querySelector('[data-yrkenivaa]').parentElement.style.display=mode==='sum25'?'inline':'none';
      only.nextSibling.textContent=""")
    html=once(html,'    only.onchange=()=>{page=0;draw();};',"""    only.onchange=()=>{page=0;draw();};
    extra.querySelector('[data-yrkenivaa]').onchange=only.onchange;""")
    html=once(html,'mode,only:only.checked',"mode,level:Number(extra.querySelector('[data-yrkenivaa]').value),only:only.checked")
    html=once(html,'    const mark=r.mulig25?',"""    const mark=r.nivaa25?'<small> ('+(r.nivaa25===1?'sannsynlig':'mulig')+', geografi avviker eller mangler)</small>':r.mulig25?""")
    html=once(html,'  function sumHode25(year) {',"""  const valg25=document.createElement('label');
  valg25.innerHTML='Skattekobling <select>"""+opts+"""</select>';
  document.getElementById('sok').parentElement.before(valg25);
  const nivaa25=valg25.querySelector('select');
  nivaa25.onchange=()=>{if(listeKode && S.listeModus==='aar')hentListe(listeKode)};
  function sumHode25(year) {""")
    html=once(html,'        const j = await hentJson(url);',"""        const valgtNivaa=nivaa25.value;
        const j = await hentJson(url+'&nivaa25='+valgtNivaa);
        if(valgtNivaa!==nivaa25.value)return;""")
    html=once(html,'hentJson("/skatt/api/person?navn_sok="','hentJson("/skatt/api/person?nivaa25="+nivaa25.value+"&navn_sok="')
    html=once(html,'          await visPerson(row.navn,row.fodselsaar);',"""          const savedLevel=nivaa25.value;
          if(mode==='sum25')nivaa25.value=extra.querySelector('[data-yrkenivaa]').value;
          try{await visPerson(row.navn,row.fodselsaar)}finally{nivaa25.value=savedLevel}""")
    return py,html

def _missing(rows,query,level,yrke):
    def norm(v):return ' '.join(str(v or '').casefold().split())
    pending=[r for r in rows if not r.get('fodselsaar') and not r.get('avvik') and str(r.get('aar'))=='2025']
    if not pending:return
    found=query('SELECT * FROM eierskap.utenaar_2025 WHERE yrke=? AND level25<=?',(yrke,level))
    if found is None:raise RuntimeError('Koblinger uten fødselsår utilgjengelige')
    matches={x['rid']:x for x in found}
    for r in pending:
        x=matches.get(str(r['id']))
        if not x or norm(r['navn'])!=x['n'] or norm(r.get('kommune'))!=x['town']:continue
        if (r['inntekt'],r['formue'],r['skatt'])!=(x['income'],x['wealth'],x['tax']):continue
        wage,profit=x['wage'],x['profit']
        r.update(coverage='Uten fødselsår i kilden · '+x['method'],aar_est=x['year25'],
                 lonn25=wage,andel25=profit,sum25=wage+profit if None not in (wage,profit) else None)

def without_year(py,html):
    if 'data-utenaar25' in html and 'missing_job=' in py:return py,html
    py=once(py,"occupation=True,level=q.get('level',0))",
            "occupation=True,level=q.get('level',0),missing_job=q.get('yrke') if q.get('withoutYear') is True else None)")
    html=once(html,'    const only=extra.querySelector("input");','''    const only=extra.querySelector("input");
    const noYearLabel=document.createElement('label');
    noYearLabel.innerHTML='<input type="checkbox" data-utenaar25> Ta med treff uten fødselsår';
    only.parentElement.after(noYearLabel);
    const noYear=noYearLabel.querySelector('input');''')
    html=once(html,'      only.nextSibling.textContent=',"""      noYearLabel.hidden=mode!=='sum25';
      only.nextSibling.textContent=""")
    html=once(html,"    extra.querySelector('[data-yrkenivaa]').onchange=only.onchange;",
              "    noYear.onchange=extra.querySelector('[data-yrkenivaa]').onchange=only.onchange;")
    html=once(html,"mode,level:Number(extra.querySelector","mode,withoutYear:noYear.checked,level:Number(extra.querySelector")
    html=once(html,'esc(r.fodselsaar||"–")','esc(r.fodselsaar||(r.aar_est?"Anslått "+r.aar_est:"–"))')
    html=once(html,"if(mode===\"sum25\")return '<p class=\"note\"><strong>'",
              """if(mode==="sum25")return (noYear.checked?'<p class="note">Uten fødselsår i kilden (2025) krever standardvalget navn og samsvarende skattebeløp. Sannsynlige inkluderer fullt navn og kommune. Mulige inkluderer unikt fullt navn. Slå av «Bare med begge tall» for å se resultatandel alene.</p>':'')+'<p class="note"><strong>'""")
    return py,html

def install():
    from jinja2 import Environment
    from job import put,ctl,WEB,STATE
    site=Path.cwd()
    route=site/'skatt_routes.py'
    tpl=site/'templates/skatt.html'
    module=site/'skattesum.py'
    old={p:p.read_bytes() if p.exists() else None for p in (route,tpl,module)}
    py,html=patch(old[route].decode(),old[tpl].decode())
    py,html=levels(py,mark_links(html))
    py,html=without_year(py,html)
    Environment().parse(html)
    compile(py,str(route),'exec')
    files={module:Path(__file__).read_bytes(),route:py.encode(),tpl:html.encode()}
    import hashlib
    if (old[module] is not None and old[module]!=files[module] and
            hashlib.sha256(old[module]).hexdigest() not in ('e06241e4e92321b2211ead8e052c2bea2b3b119cec82132c4b593be164f1c55d','ae84698c90da4eab767182ab9f582f96d8ac737bcc6d75ba4782c4d5043f9516','82f12440c510ff76978fc52c38f21d5a533b707e0f332f752176e66a73938aa6')):
        raise RuntimeError('Lokal skattesum.py har andre endringer')
    if files==old:return print('Allerede installert')
    def denied():
        for path in ('','api/yrkesliste'):
            res=sp.run(['curl','-s','--max-time','4','-o','/dev/null','-w','%{http_code}','http://127.0.0.1:8800/skatt/'+path],capture_output=True)
            if res.stdout not in (b'302',b'303',b'307',b'308',b'401',b'403'):return False
        return True
    if not denied():raise RuntimeError('Kunne ikke bekrefte tilgangskontroll')
    backup=Path(tempfile.mkdtemp(prefix='skattesum-',dir=STATE))
    print('Sikkerhetskopi',backup,flush=True)
    for p,v in old.items():
        if v is not None:(backup/p.name).write_bytes(v)
    try:
        for p,v in files.items():
            if (p.read_bytes() if p.exists() else None)!=old[p]:raise RuntimeError('Filen er endret')
            put(p,v)
        sp.run([sys.executable,'-c','import skatt_routes; from flask import Flask; app=Flask("test"); app.register_blueprint(skatt_routes.skatt_bp)'],check=True)
        ctl('restart',WEB)
        for i in range(35):
            time.sleep(1)
            if denied():break
        else:raise RuntimeError('Tilgangskontroll feilet')
        ctl('is-active','--quiet',WEB)
    except BaseException:
        for p,v in old.items():
            if p.exists() and p.read_bytes()==files[p]:
                if v is None:p.unlink()
                else:put(p,v)
        ctl('restart',WEB)
        raise
    print('Lønn + resultat 2025 er aktivert')

if __name__=='__main__':
    os.umask(0o077)
    install()
