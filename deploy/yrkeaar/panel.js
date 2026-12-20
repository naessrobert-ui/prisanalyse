  function visYrke(start){
    sokTreff.style.display="none";
    const m=document.getElementById("modal");
    if(persongraf){persongraf.destroy();persongraf=null;}
    document.getElementById("modalBak").style.display="flex";
    m.innerHTML='<button class="lukk" id="lukk">Lukk</button><h2 style="margin:0 0 12px">Yrkeslister</h2><section class="yrkeboks"></section>';
    const box=m.querySelector(".yrkeboks");
    if(!yrkesvalg.length){box.textContent="Kunne ikke laste yrkeslistene. Last siden på nytt.";return;}
    box.innerHTML='<div class="yrkevalg"><select aria-label="Velg yrke"><option value="">Alle yrker</option>'+yrkesvalg.map(x=>'<option value="'+esc(x.yrke)+'">'+esc(yrkeTittel(x.yrke))+' ('+x.antall+')</option>').join("")+'</select><input type="search" aria-label="Avgrens tabell" placeholder="Navn, firma, kommune eller fødselsår"></div><div class="yrkeresultat" aria-live="polite"></div>';
    const sel=box.querySelector("select"),filter=box.querySelector("input"),out=box.querySelector(".yrkeresultat");
    sel.value=start;
    let sort="inntekt",desc=true,page=0,seq=0,timer;
    const extra=document.createElement("div");
    extra.className="yrkesider";
    extra.innerHTML='<div class="yrkevalg" style="margin:0"><button data-mode="skatt">Skatt</button><button data-mode="resultat">Inntjening</button><button data-mode="verdi">Formue</button></div><label><input type="checkbox"> Bare med eiertall</label>';
    out.before(extra);
    const only=extra.querySelector("input");
    const heads={skatt:[["inntekt","Inntekt"],["formue","Formue"],["skatt","Skatt"]],resultat:[["inntekt","Inntekt"],["profit","Resultatandel"],["combined","Scenario, inntekt + resultat"],["avg3","Snitt resultat 2023–25"],["sales","Omsetningsandel"],["ebit","Driftsresultatandel"]],verdi:[["formue","Skatteformue"],["value","Aksjeverdi"],["scenario","Formue + merverdi"],["gain","Merverdi"],["value3","Aksjeverdi med snitt"],["gain3","Merverdi med snitt"],["scenario3","Formue + merverdi med snitt"]]};
    let mode="skatt";
    function view(){
      extra.hidden=!sel.value;
      extra.style.display=sel.value?"flex":"none";
      only.parentElement.style.display=mode==="skatt"?"none":"inline";
      extra.querySelectorAll("[data-mode]").forEach(b=>{
        const active=b.dataset.mode===mode;
        b.setAttribute("aria-pressed",String(active));b.style.background=active?"#226ab9":"";
      });
    }
    extra.querySelectorAll("[data-mode]").forEach(b=>b.onclick=()=>{
      mode=b.dataset.mode;sort=mode==="skatt"?"inntekt":mode==="resultat"?"combined":"scenario";
      desc=true;page=0;draw();
    });
    only.onchange=()=>{page=0;draw();};
    function info(j){
      const year=esc(sel.value.split(" · ")[1]||"2025");
      if(mode==="skatt")return "";
      const metric=mode==="resultat"?"profit":"value";
      const help=mode==="resultat"?"Nettoinntekt pluss andel av årsresultat etter selskapsskatt er et scenario. Dette er ikke lønn. Utbytte kan telles dobbelt. Resultatet kan inkludere engangsgevinster.":"Aksjeverdi per post er eierandel × høyeste av 0, bokført egenkapital og 10 × årsresultat. Til skatteformuen legger vi bare merverdien over positiv bokført egenkapital. Skatteverdien av aksjene er ukjent, så totalen er et scenario.";
      return '<p class="note"><strong>Skatt '+year+' · Direkte eierskap 2025 · Regnskap 2025, ellers 2024</strong><br>År under navnet viser regnskapsår med antall selskaper i parentes. Mulige navnetreff. Summene kan blande år.<br>'+j.counts[metric]+' av '+j.before+' med beregningsgrunnlag'+(j.stamp?' · Oppdatert '+esc(j.stamp):'')+'</p><details class="note"><summary>Hvordan leser jeg eiertallene?</summary>'+help+' Alle selskapstall er vektet med direkte eierandel ved utgangen av 2025. Strek betyr at ett eller flere tall mangler, eller at vi mangler et entydig treff. Snitt krever årsresultat i 2023, 2024 og 2025 for alle poster. Verdien med snitt bruker 2025-egenkapital og 10 × snittresultatet i samme modell. * betyr at postnummer ikke er kontrollert. Navn og fødselsår kan gi feil treff.</details>';
    }
    const fmt=n=>n==null?"–":nf0.format(n);
    async function draw(){
      const token=++seq;
      view();
      const columns=[["navn","Navn"],["fodselsaar","Født"],["firma","Firma / kommune"],...heads[mode]];
      filter.hidden=!sel.value;
      if(!sel.value){
        out.innerHTML='<div class="yrkerutenett">'+yrkesvalg.map(x=>'<button data-valg="'+esc(x.yrke)+'">'+esc(yrkeTittel(x.yrke))+' <b>'+x.antall+'</b></button>').join("")+'</div>';
        out.querySelectorAll("[data-valg]").forEach(b=>b.onclick=()=>{sel.value=b.dataset.valg;sel.onchange();});
        return;
      }
      out.textContent="Henter yrkeslisten …";
      try{
        const response=await fetch("/skatt/api/yrkesliste",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({yrke:sel.value,filter:filter.value,sort,desc,page,mode,only:only.checked})});
        if(!response.ok)throw Error();
        const j=await response.json();
        if(token!==seq||!box.isConnected)return;
        page=j.page;
        const header=columns.map(([key,label])=>'<th aria-sort="'+(key===sort?(desc?"descending":"ascending"):"none")+'"><button data-sort="'+key+'">'+label+(key===sort?(desc?" ↓":" ↑"):"")+'</button></th>').join("");
        const rows=j.rows.map((r,i)=>'<tr><td>'+(r.koblet?'<button class="yrkelink" data-person="'+i+'">'+esc(tittelNavn(r.navn))+'</button>':esc(tittelNavn(r.navn)))+'<small>'+esc(r.kilder)+(r.avvik?" · Kildeavvik":"")+(mode==="skatt"?"":'<br>'+'Regnskap '+esc(r.period)+'<br>'+esc(r.coverage))+'</small></td><td>'+esc(r.fodselsaar||"–")+'</td><td>'+esc(r.firma||"–")+'<small>'+esc(r.rolle)+'</small></td>'+heads[mode].map(([k])=>'<td>'+fmt(r[k])+'</td>').join("")+'</tr>').join("");
        out.innerHTML=info(j)+'<p>'+j.total+' oppføringer · Beløp i kroner</p><div class="tiles">'+columns.slice(3,6).map(([k,l])=>'<div class="tile"><div class="l">Median '+l.toLowerCase()+'</div><div class="v">'+fmt(j.stats[k])+'</div><small>n = '+j.counts[k]+'</small></div>').join("")+'</div><p class="note">Utvalgte medielister. '+(sel.value.startsWith("lege · 2024")?"E24s 2 000 høyeste inntekter i legeutvalget. ":sel.value.startsWith("tannlege · ")?"E24s utvalg over to millioner i inntekt. ":sel.value==="fastlege"?"Lokalt utvalg fra Oppegård Avis. ":"")+'  Like oppføringer er samlet. Ved motstridende tall vises kilderadene separat. Enkelte tall er avrundet. Blå navn åpner skattehistorikken.</p><div class="tabell-boks" style="overflow:auto;max-height:42vh"><table><thead><tr>'+header+'</tr></thead><tbody>'+rows+'</tbody></table></div><div class="yrkesider"><button data-step="-1" '+(!page?"disabled":"")+'>Forrige</button><span>'+(j.total?(page*50+1)+"–"+(page*50+j.rows.length)+" av "+j.total:"Ingen treff")+'</span><button data-step="1" '+((page+1)*50>=j.total?"disabled":"")+'>Neste</button></div>';
        out.querySelectorAll("[data-sort]").forEach(b=>b.onclick=()=>{const k=b.dataset.sort;desc=k===sort?!desc:!["navn","firma"].includes(k);sort=k;page=0;draw();});
        out.querySelectorAll("[data-step]").forEach(b=>b.onclick=()=>{page+=Number(b.dataset.step);draw();});
        out.querySelectorAll("[data-person]").forEach(b=>b.onclick=async()=>{
          const row=j.rows[Number(b.dataset.person)];
          const old=Array.from(m.childNodes);
          await visPerson(row.navn,row.fodselsaar);
          const back=document.createElement("button");back.className="yrkeknapp";back.textContent="← Tilbake til yrkeslisten";
          back.onclick=()=>{if(persongraf){persongraf.destroy();persongraf=null;}m.replaceChildren(...old);};
          m.prepend(back);
        });
      }catch{if(token===seq)out.textContent="Kunne ikke hente tallene. Prøv Skatt eller kontroller eierjobben.";}
    }
    sel.onchange=()=>{filter.value="";page=0;draw();};
    filter.oninput=()=>{seq++;clearTimeout(timer);page=0;timer=setTimeout(draw,230);};
    draw();
  }
