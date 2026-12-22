function personPanel(m,p){
  const nav=document.createElement("div"), pane=document.createElement("section");
  nav.style.cssText="display:flex;gap:5px;flex-wrap:wrap;margin:16px 0";
  const original=[...m.children].slice(3);
  m.insertBefore(nav,original[0]); nav.after(pane);
  let data,year,index=0,chosen=new Set(),loading=false;
  const tabs=["Skatt","Eierskap","Regnskap","Inntjening","Formue"];
  const money=x=>x==null?"–":nf0.format(x);
  const pct=x=>x==null?"–":nf2.format(x*100)+" %";
  function table(head,rows){
    return '<div class="tabell-boks" style="overflow:auto"><table><thead><tr>'+head.map(h=>'<th>'+esc(h)+'</th>').join('')+'</tr></thead><tbody>'+rows.map(row=>'<tr>'+row.map((v,i)=>'<td class="'+(i?'':'v')+'">'+v+'</td>').join('')+'</tr>').join('')+'</tbody></table></div>';
  }
  const note=t=>'<p style="color:#b3c5da;font-size:13px;line-height:1.55">'+t+'</p>';
  const label=c=>esc(c.title)+'<br><small>'+esc(c.org)+'</small>';
  function show(){
    original.forEach(el=>el.hidden=index!==0);
    [...nav.children].forEach((b,i)=>{b.style.background=i===index?"#226ab9":"#162538";b.setAttribute("aria-pressed",String(i===index));});
    pane.innerHTML="";
    if(!index){if(typeof persongraf!=="undefined"&&persongraf)persongraf.resize();return;}
    if(!data){pane.textContent="Henter eierposter …";return;}
    if(data.error||!data.years.length){pane.textContent=data.error||"Ingen sikre navnetreff med fødselsår og datert eierpost. Dette utelukker ikke eierskap.";return;}
    let a=data.years.find(x=>x.year===year)||data.years[0];
    pane.innerHTML='<label>Eierår <select>'+data.years.map(x=>'<option '+(x.year===a.year?'selected':'')+'>'+x.year+'</option>').join("")+'</select></label> · Regnskap hentet '+esc(data.stamp);
    pane.querySelector("select").onchange=e=>{year=Number(e.target.value);chosen.clear();index=1;show();};
    if(a.blocked){pane.insertAdjacentHTML("beforeend",note("Motstridende treff. Kobling er stoppet for dette året."));return;}
    const list=a.companies.filter(c=>chosen.has(c.org));
    let html=note("Mulig treff på navn og fødselsår"+(a.postal?" og postnummer":"")+". Bekreft selv hvilke direkte eierposter som tilhører personen. Valgene lagres ikke.");
    if(index===1){
      html+=table(["Selskap","Eierandel","Ta med"],a.companies.map((c,i)=>[label(c),pct(c.share),'<input type="checkbox" data-i="'+i+'" aria-label="Ta med '+esc(c.title)+'" '+(chosen.has(c.org)?'checked':'')+'>']));
      html+=note("Ukjent eierandel vises med strek, blant annet ved flere aksjeklasser. Åpne Regnskap eller Inntjening etter valget.");
    }else if(!list.length){
      html+=note("Velg minst ett selskap under Eierskap først.");
    }else if(index===2){
      html+=table(["Selskap","Driftsinntekter","Lønnskostnad","Driftsresultat","Margin","Årsresultat","Egenkapital"],list.map(c=>{
        let r=c.account;
        return [label(c),money(r.sales),money(r.wages),money(r.ebit),pct(r.sales>0&&r.ebit!=null?r.ebit/r.sales:null),money(r.profit),money(r.equity)];
      }))+note("Beløp i kroner for hele selskapet. Kun entydige kalenderårsregnskap i NOK. Strek betyr at verdien mangler. Omsetningen viser ikke hvem som utførte oppdragene.");
    }else if(index===3){
      const part=(c,k)=>c.share==null||c.account[k]==null?null:c.share*c.account[k];
      const valid=list.filter(c=>part(c,"profit")!=null);
      html+='<h3>Andel av årsresultat · '+money(valid.length?valid.reduce((s,c)=>s+part(c,"profit"),0):null)+' kr</h3>';
      html+=note(valid.length+' av '+list.length+' selskaper med grunnlag. Personlig nettoinntekt i skattelisten samme år er '+money(a.tax?.inntekt)+' kr.');
      if(a.tax?.inntekt>0 && valid.length===list.length){
        const ratio=valid.reduce((s,c)=>s+part(c,"profit"),0)/a.tax.inntekt;
        html+=note("Resultatandelen er "+nf2.format(ratio)+" ganger nettoinntekten i skattelisten. Dette er en sammenligning av to ulike størrelser.");
      }
      html+=table(["Selskap","Eierandel","Resultatandel","Andel utbytte","Resultatandel etter utbytte"],list.map(c=>{
        const r=part(c,"profit"),d=part(c,"div");
        return [label(c),pct(c.share),money(r),money(d),money(r!=null&&d!=null?r-d:null)];
      }))+note("Årssluttandel × årsresultat etter skatt. Ikke personlig lønn eller dokumentert utbetaling. Eierskifter, ulike aksjerettigheter og utbytter mellom valgte selskaper kan gi misvisende summer. Manglende utbytte regnes ikke som null.");
    }else{
      html+='<h3>Skattemessig nettoformue · '+money(a.tax?.formue)+' kr</h3>';
      html+=table(["Selskap","Eierandel","Andel bokført EK","Anslått verdi av posten (kr)","Inkludert i skatteformuen (kr)"],list.map(c=>[label(c),pct(c.share),money(c.share!=null&&c.account.equity!=null?c.share*c.account.equity:null),...["Markedsverdi","Skatteverdi"].map(k=>'<input type="number" min="0" step="any" aria-label="'+k+' '+esc(c.title)+'" placeholder="Beløp" style="width:120px">')]));
      html+='<h3><output></output></h3>'+note("Legg inn verdien av din valgte eierpost i begge kolonner. Scenarioet erstatter postens skatteverdi med markedsverdien. Bokført egenkapital brukes ikke som skatteverdi. Privat gjeld, bolig og øvrige verdier justeres ikke. Tallene lagres ikke.");
    }
    pane.insertAdjacentHTML("beforeend",html);
    pane.querySelectorAll("[data-i]").forEach(box=>box.onchange=()=>{let key=a.companies[box.dataset.i].org;box.checked?chosen.add(key):chosen.delete(key);});
    if(pane.querySelector("output")){
      const calculate=()=>{
        const vals=[...pane.querySelectorAll("input")].map(i=>i.valueAsNumber);
        pane.querySelector("output").textContent=!(a.tax?.formue>0)?"Ingen positiv skatteformue for dette året.":vals.every(v=>Number.isFinite(v)&&v>=0)?"Justert scenario · "+money(vals.reduce((s,v,i)=>s+(i%2?-v:v),a.tax.formue))+" kr":"Fyll ut begge verdiene for hver post.";
      };pane.oninput=calculate;calculate();
    }else pane.oninput=null;
  }
  tabs.forEach((title,i)=>{
    const b=document.createElement("button");b.type="button";b.textContent=title;
    b.style.cssText="padding:8px 12px;color:white;border:1px solid #344862;border-radius:7px;cursor:pointer";
    b.onclick=async()=>{
      index=i;show();
      if(!i||data||loading)return;
      loading=true;
      try{
        const r=await fetch("/skatt/api/personanalyse",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({name:p.navn,birth:p.fodselsaar})});
        if(!r.ok)throw Error();
        data=await r.json();show();
      }catch{pane.textContent="Kunne ikke hente data. Prøv igjen.";}
      finally{loading=false;}
    };nav.append(b);
  });
  show();
}
