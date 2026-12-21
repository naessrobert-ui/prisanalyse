;(()=>{
const start=document.createElement("button");
start.type="button";start.textContent="Norges eiere 2025";
start.style.cssText="background:#086758;color:white;padding:8px 12px;border:0;border-radius:6px;cursor:pointer";
document.getElementById("sok").parentElement.before(start);
const label={val:"Aksjeverdi 1 år",val3:"Aksjeverdi 3 år",profit:"Resultatandel",equity:"Bokført EK",sales:"Omsetningsandel",ebit:"Driftsresultat",avg3:"Snittresultat 3 år",gain:"Merverdi",scenario:"Formue + merverdi",wageplus:"Est. lønn + resultat",divs:"Utbytteandel"};
const fmt=new Intl.NumberFormat("nb-NO",{maximumFractionDigits:0}),kr=x=>x==null?"–":fmt.format(x);
const pct=x=>x==null?"–":Number(x).toLocaleString("nb-NO",{style:"percent",maximumFractionDigits:4});
const accounts=[
 ["sales","Omsetning"],["ebit","Driftsresultat"],["margin","Driftsmargin"],
 ["profit","Årsresultat"],["equity","Bokført EK"],["divs","Utbytte"],
 ["avg3","Snittresultat 2023–25"],["val","Modellverdi 1 år"],["val3","Modellverdi 3 år"]
];
const margin=new Intl.NumberFormat("nb-NO",{style:"percent",maximumFractionDigits:1});
function companyTable(rows){
 const head=accounts.map(([,name])=>'<th scope="col">'+name+'</th>').join('');
 const body=rows.map(x=>{
   const info=[esc(x.org),x.owns_other?'Eier aksjer i andre selskap':'',x.classes>1?'Flere klasser':'',x.enhetsjustert?'Enhetsjustert':''].filter(Boolean).join(' · ');
   const cells=accounts.map(([k])=>{
     if(k==='margin')return '<td>'+(x.margin==null?'–':margin.format(x.margin))+'</td>';
     return '<td>'+kr(x['company_'+k])+'<small>'+kr(x[k])+'</small></td>';
   }).join('');
   return '<tr><td><b>'+esc(x.title||x.org)+'</b><small>'+info+'</small></td>'+
     '<td>Hele selskapet<small>Eierandel '+pct(x.share)+'</small></td>'+cells+'</tr>';
 }).join('');
 return '<table class="n25accounts"><thead><tr><th scope="col">Selskap</th><th scope="col">Grunnlag</th>'+head+'</tr></thead><tbody>'+body+'</tbody></table>';
}
start.onclick=()=>{
 const d=document.createElement("dialog");
 d.id="norge25";document.body.append(d);
 d.innerHTML=`<style>
 #norge25{color:#edf6ff;background:#102031;width:96vw;max-width:1580px;max-height:92vh;border:1px solid #42617b;border-radius:15px;padding:20px;font-size:14px}
 #norge25::backdrop{background:#020910d9}
 #norge25 button,#norge25 select,#norge25 input{background:#203d54;color:white;border:1px solid #54738a;border-radius:6px;padding:8px;font:inherit;cursor:pointer}
 #norge25 input[type=search]{cursor:text;max-width:100%}
 #norge25 h2{margin:0 0 8px}#norge25 p{font-size:13px;color:#c1d5e6;line-height:1.5}#norge25 button:disabled{opacity:.4}
 #norge25 table{width:100%;white-space:nowrap;color:inherit;border-collapse:separate;border-spacing:0;font-variant-numeric:tabular-nums}
 #norge25 th,#norge25 td{text-align:right;padding:9px;border-bottom:1px solid #2b445a}
 #norge25 th{position:sticky;top:0;background:#20394f;z-index:2}
 #norge25 td:first-child,#norge25 th:first-child{text-align:left;position:sticky;left:0;background:#182e42}
 #norge25 th:first-child{z-index:3}#norge25 small{display:block;color:#a8bed1}
 #norge25 .n25accounts td{vertical-align:top;line-height:1.5}
 #norge25 .n25accounts td:first-child{white-space:normal;min-width:145px;max-width:240px;overflow-wrap:anywhere}
 #norge25 .n25accounts small{font-size:13px;color:#9bdfd2}
 #norge25 .n25accounts td:first-child small{color:#a8bed1}
 #norge25 section{overflow:auto;max-height:52vh;margin:10px 0}
 #norge25 .n25bar{display:flex;flex-wrap:wrap;gap:10px;align-items:center}
 #norge25 .n25part{color:#ffce7d}#norge25 summary{cursor:pointer}
 </style><button style="float:right" data-close>Lukk</button><h2>Norges eiere · 2025</h2><p data-stats></p>
 <div class="n25bar"><input type="search" placeholder="Navn, poststed eller fødselsår" aria-label="Søk etter eier">
 <label>Fylke <select data-county disabled><option value="">Alle fylker</option></select></label>
 <label>Kommune <select data-town disabled><option value="">Alle kommuner</option></select></label>
 <select aria-label="Sorter etter" data-key>${Object.entries(label).map(([k,v])=>'<option value="'+k+'">'+v+'</option>').join('')}</select>
 <select aria-label="Minste eierandel i ett selskap" data-min>${[0,5,20,50,100].map(x=>'<option value="'+x+'">'+(x?'Minst '+x+' % i ett selskap':'Alle eierandeler')+'</option>').join('')}</select>
 <label><input type="checkbox" data-part> Vis også delsummer</label>
 <label><input type="checkbox" data-no> Landkode NO</label>
 <label><input type="checkbox" data-tax> Med skattetreff</label>
 <label>Skattekobling <select data-level><option value="0">Standard</option><option value="1">+ Sannsynlige</option><option value="2">+ Sannsynlige og mulige</option></select></label></div>
 <p>Geografi følger eierens registrerte norske postnummer. Et postnummer kan dekke flere kommuner. Uten geografisk filter vises også eiere uten kjent kommune.</p>
 <p data-message aria-live="polite"></p>
 <p data-guide hidden>Regnskap 2025 i kroner. Øverst ser du hele selskapet. <span style="color:#9bdfd2">Under ser du eierens andel av beløpene.</span> Driftsmarginen gjelder hele selskapet. Selskapene er sortert etter eierens ettårige modellverdi.</p><section></section>
 <div class="n25bar"><button data-back hidden>Tilbake til listen</button><button data-prev>Forrige</button><button data-next>Neste</button></div>
 <p>Beløp i kroner. Gult viser delsummer. Strek betyr manglende grunnlag. Rangeringen gjelder registrerte direkte aksjeposter. Den viser ikke samlet privat formue.</p>
 <details><summary>Metode, dekning og usikkerhet</summary><p>Personkandidater er gruppert på navn, fødselsår, poststed og land. Navnelike personer kan bli slått sammen. Ulike adresser kan dele én person. Standard bruker dagens navne- og geografikontroll. Sannsynlige treff har fullt navn og fødselsår. Mulige treff tillater også utelatte mellomnavn. For begge tilleggene avviker eller mangler geografien. Koblingene kan være feil. Skattebeløp endrer aldri eierpostene.</p>
 <p>Hvert selskap verdsettes til høyeste av null, bokført egenkapital og ti ganger årsresultatet. Alternativet bruker snittet av tre hele år 2023–2025. 2025-andeler brukes for alle år. Merverdi måles over positiv bokført egenkapital per selskap. Justert formue er et scenario fordi aksjenes skatteverdi er ukjent. Lønn er et estimat. Resultat og utbytteandel er ikke dokumentert personlig utbetaling.</p>
 <p>Aksjeantall brukes ved felles nevner, uten korreksjon for særrettigheter. Tvetydige og dupliserte poster holdes utenfor beløpene. Selskap som selv eier aksjer er markert uten å legge til datterselskapenes resultater. Regnskap fra 2025 suppleres fra siste regnskap med samme år. Første kolonne med beløp styrer rangeringen. Dekning vises for hvert mål.</p><p data-details></p></details>`;
 const get=q=>d.querySelector(q),out=get('section'),msg=get('[data-message]'),back=get('[data-back]'),next=get('[data-next]'),prev=get('[data-prev]'),bar=get('.n25bar');
 const county=get('[data-county]'),town=get('[data-town]');
 let geo;
 function fill(select,items){
   select.options.length=1;
   items.sort((a,b)=>a[1].localeCompare(b[1],'nb')).forEach(([k,n])=>select.add(new Option(n,k)));
   select.disabled=false;
 }
 function towns(){
   fill(town,Object.entries(geo.towns).filter(([k])=>k.startsWith(county.value)).map(([k,n])=>[k,n+' ('+k+')']));
   town.value='';
 }
 let page=0,saved=0,person=null,version,seq=0,timer;
 d.onclose=()=>{clearTimeout(timer);d.remove()};get('[data-close]').onclick=()=>d.close();
 async function draw(){
   const nr=++seq,key=get('[data-key]').value;
   get("[data-guide]").hidden=!person;
   msg.textContent="Henter data …";next.disabled=prev.disabled=true;out.replaceChildren();
   try{
    const r=await fetch('/skatt/api/norges-eiere-2025',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({areas:!geo,level:Number(get('[data-level]').value),county:county.value,town:town.value,page,sort:key,term:get('input').value,minimum:Number(get('[data-min]').value),partial:get('[data-part]').checked,no:get('[data-no]').checked,tax:get('[data-tax]').checked,id:person?.id,version})});
    if(!r.ok)throw Error(r.status===409?'Registeret ble oppdatert. Gå tilbake til listen.':'Kunne ikke lese registeret. Prøv igjen.');
    const a=await r.json();if(nr!==seq)return;version=a.version;const s=a.stats;
    if(!geo&&a.areas){geo=a.areas;fill(county,Object.entries(geo.counties));towns()}
    get('[data-stats]').textContent='Hele registeret · '+kr(s.persons)+' personkandidater · '+kr(s.companies)+' selskaper · '+kr(s.majority)+' med minst 50 % · '+kr(s.complete)+' med full ettårsverdi · '+kr(s.skatt)+' mulige skattetreff';
    get('[data-details]').textContent='Oppdatert '+version.slice(0,16)+' · '+kr(s.via)+' eier via selskap med egne aksjeposter · '+kr(s.ambiguous)+' med flere stedstreff · '+kr(s.partial)+' med delvis verdsettelse · '+kr(s.three_years)+' med treårsverdi · '+kr(s.covered)+' selskaper med ettårsverdi.';
    if(person){
      out.innerHTML=companyTable(a.rows);
    }else{
      const keys=[key,...Object.keys(label).filter(k=>k!==key)];
      const cells=(x,k)=>{const n=x['n_'+({scenario:'gain',wageplus:'profit'}[k]||k)];
        return '<td class="'+(n!=null&&+n<+x.posts?'n25part':'')+'">'+kr(x[k])+(n==null?'':'<small>'+n+'/'+x.posts+'</small>')+'</td>'};
      out.innerHTML='<table><thead><tr><th>Eierkandidat</th><th>Største andel</th>'+keys.map(k=>'<th>'+label[k]+'</th>').join('')+
        '<th>Nettoinntekt</th><th>Est. lønn</th><th>Nettoformue</th><th>Skattetreff</th></tr></thead><tbody>'+
        a.rows.map((x,i)=>'<tr><td><button data-row="'+i+'">'+esc(x.n)+'</button><small>'+esc(x.ident)+' · '+esc(x.place)+' '+esc(x.country)+
        (x.tier?'<br><span class="n25part">'+(x.tier===1?'Sannsynlig treff':'Mulig treff')+' · usikker geografi</span>':'')+
        (x.locations>1?' · Flere steder':'')+'</small></td><td>'+pct(x.biggest)+'</td>'+keys.map(k=>cells(x,k)).join('')+
        '<td>'+kr(x.income)+'</td><td>'+kr(x.wage)+'</td><td>'+kr(x.wealth)+'</td><td>'+esc(x.taxmatch||'–')+'</td></tr>').join('')+'</tbody></table>';
    }
    msg.textContent=(person?person.n+' · '+person.posts+' selskaper'+(person.tier?' · '+person.taxmatch:''):label[key]+' · høyest først'+(town.value?' · '+geo.towns[town.value]:county.value?' · '+geo.counties[county.value]:''))+' · Side '+(page+1)+(a.rows.length?'':' · Ingen treff');
    prev.disabled=!page;next.disabled=!a.more;out.scrollTop=out.scrollLeft=0;
    out.querySelectorAll('[data-row]').forEach(b=>b.onclick=()=>{saved=page;page=0;person=a.rows[+b.dataset.row];bar.style.display='none';back.hidden=false;draw()});
   }catch(err){if(nr===seq)msg.textContent=err.message}
 }
 back.onclick=()=>{person=null;page=saved;back.hidden=true;bar.style.display='';draw()};
 prev.onclick=()=>{page--;draw()};next.onclick=()=>{page++;draw()};
 bar.oninput=e=>{if(e.target===county)towns();clearTimeout(timer);seq++;out.replaceChildren();prev.disabled=next.disabled=true;page=0;timer=setTimeout(draw,240)};
 d.showModal();draw();
};
})();
