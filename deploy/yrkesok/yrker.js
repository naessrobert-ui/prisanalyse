  let yrkesvalg=[];
  const yrkeTittel=s=>s.charAt(0).toUpperCase()+s.slice(1);
  const yrkeKnapp=document.createElement("button");
  yrkeKnapp.type="button";
  yrkeKnapp.textContent="Yrker 2025";
  yrkeKnapp.className="yrkeknapp";
  sokInput.parentElement.before(yrkeKnapp);
  sokInput.placeholder="Søk på yrke, navn eller sted …";
  const yrkeLast=hentJson("/skatt/api/yrkesliste").then(j=>{
    yrkesvalg=j.yrker||[];
  }).catch(()=>{yrkeKnapp.title="Kunne ikke hente yrkene";});
  function yrkeListe(q){
    const ord=q.toLowerCase().trim();
    const treff=yrkesvalg.filter(x=>(x.yrke+" "+({analytiker:"finansanalytiker",forvalter:"fondsforvalter kapitalforvalter",advokat:"advokatpartner",revisjonspartner:"revisor"}[x.yrke]||"")).toLowerCase().includes(ord));
    return treff.length?'<div class="gruppe">Yrker · 2025</div>'+treff.map(x=>'<div data-job="'+esc(x.yrke)+'">'+esc(yrkeTittel(x.yrke))+'<small>'+x.antall+' oppføringer · Åpne tabell</small></div>').join(""):"";
  }
  yrkeKnapp.onclick=async()=>{await yrkeLast;visYrke("");};
  function visYrke(start){
    sokTreff.style.display="none";
    const m=document.getElementById("modal");
    if(persongraf){persongraf.destroy();persongraf=null;}
    document.getElementById("modalBak").style.display="flex";
    m.innerHTML='<button class="lukk" id="lukk">Lukk</button><h2 style="margin:0 0 12px">Yrkeslister · 2025</h2><section class="yrkeboks"></section>';
    const box=m.querySelector(".yrkeboks");
    if(!yrkesvalg.length){box.textContent="Kunne ikke laste yrkeslistene. Last siden på nytt.";return;}
    box.innerHTML='<div class="yrkevalg"><select aria-label="Velg yrke"><option value="">Alle yrker</option>'+yrkesvalg.map(x=>'<option value="'+esc(x.yrke)+'">'+esc(yrkeTittel(x.yrke))+' ('+x.antall+')</option>').join("")+'</select><input type="search" aria-label="Avgrens tabell" placeholder="Navn, firma, rolle eller fødselsår"></div><div class="yrkeresultat" aria-live="polite"></div>';
    const sel=box.querySelector("select"),filter=box.querySelector("input"),out=box.querySelector(".yrkeresultat");
    sel.value=start;
    let sort="inntekt",desc=true,page=0,seq=0,timer;
    const columns=[["navn","Navn"],["fodselsaar","Født"],["firma","Firma"],["inntekt","Inntekt"],["formue","Formue"],["skatt","Skatt"]];
    const fmt=n=>n==null?"–":nf0.format(n);
    async function draw(){
      const token=++seq;
      filter.hidden=!sel.value;
      if(!sel.value){
        out.innerHTML='<div class="yrkerutenett">'+yrkesvalg.map(x=>'<button data-valg="'+esc(x.yrke)+'">'+esc(yrkeTittel(x.yrke))+' <b>'+x.antall+'</b></button>').join("")+'</div>';
        out.querySelectorAll("[data-valg]").forEach(b=>b.onclick=()=>{sel.value=b.dataset.valg;sel.onchange();});
        return;
      }
      out.textContent="Henter yrkeslisten …";
      try{
        const response=await fetch("/skatt/api/yrkesliste",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({yrke:sel.value,filter:filter.value,sort,desc,page})});
        if(!response.ok)throw Error();
        const j=await response.json();
        if(token!==seq||!box.isConnected)return;
        page=j.page;
        const header=columns.map(([key,label])=>'<th aria-sort="'+(key===sort?(desc?"descending":"ascending"):"none")+'"><button data-sort="'+key+'">'+label+(key===sort?(desc?" ↓":" ↑"):"")+'</button></th>').join("");
        const rows=j.rows.map((r,i)=>'<tr><td>'+(r.koblet?'<button class="yrkelink" data-person="'+i+'">'+esc(tittelNavn(r.navn))+'</button>':esc(tittelNavn(r.navn)))+'<small>'+esc(r.kilder)+(r.avvik?" · Kildeavvik":"")+'</small></td><td>'+esc(r.fodselsaar||"–")+'</td><td>'+esc(r.firma||"–")+'<small>'+esc(r.rolle)+'</small></td><td>'+fmt(r.inntekt)+'</td><td>'+fmt(r.formue)+'</td><td>'+fmt(r.skatt)+'</td></tr>').join("");
        out.innerHTML='<p>'+j.total+' oppføringer · Beløp i kroner</p><div class="tiles">'+columns.slice(3).map(([k,l])=>'<div class="tile"><div class="l">Median '+l.toLowerCase()+'</div><div class="v">'+fmt(j.stats[k])+'</div></div>').join("")+'</div><p class="note">Utvalgte medielister. Like oppføringer er samlet. Ved motstridende tall vises kilderadene separat. Enkelte tall er avrundet. Blå navn åpner skattehistorikken.</p><div class="tabell-boks" style="overflow:auto;max-height:42vh"><table><thead><tr>'+header+'</tr></thead><tbody>'+rows+'</tbody></table></div><div class="yrkesider"><button data-step="-1" '+(!page?"disabled":"")+'>Forrige</button><span>'+(j.total?(page*50+1)+"–"+(page*50+j.rows.length)+" av "+j.total:"Ingen treff")+'</span><button data-step="1" '+((page+1)*50>=j.total?"disabled":"")+'>Neste</button></div>';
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
      }catch{if(token===seq)out.textContent="Kunne ikke hente yrkeslisten. Prøv igjen.";}
    }
    sel.onchange=()=>{filter.value="";page=0;draw();};
    filter.oninput=()=>{seq++;clearTimeout(timer);page=0;timer=setTimeout(draw,230);};
    draw();
  }
