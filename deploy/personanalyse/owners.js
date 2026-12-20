  async function ownerSearch(q,nr,dest){
    if(nr!==sokNr||!dest||!dest.isConnected)return;
    const msg=t=>{dest.textContent=t;};
    try{
      const response=await fetch("/skatt/api/aksjonaersok",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({q})});
      if(!response.ok)throw Error();
      const result=await response.json();
      if(nr!==sokNr||!dest||!dest.isConnected)return;
      if(result.error)return msg(result.error);
      if(!result.hits.length)return msg("Ingen treff i aksjonærregisteret");
      const fragment=document.createDocumentFragment();
      result.hits.forEach(hit=>{
        const row=document.createElement("div"), meta=document.createElement("small");
        row.dataset.owner="1";
        row.textContent=tittelNavn(hit.name)+" ("+hit.birth+")";
        meta.textContent=[hit.place,hit.year].filter(Boolean).join(" · ");
        row.append(meta);
        row.onclick=()=>{
          sokTreff.style.display="none";
          const m=document.getElementById("modal");
          document.getElementById("modalBak").style.display="flex";
          if(persongraf){persongraf.destroy();persongraf=null;}
          m.innerHTML='<button class="lukk" id="lukk">Lukk</button><h2 style="margin:0">'+esc(tittelNavn(hit.name))+'</h2><div class="meta">'+esc(["Aksjonærregisteret",hit.birth,hit.place].filter(Boolean).join(" · "))+'</div><div>Visning uten kobling til skattelistene.</div>';
          personPanel(m,{owner:hit});
        };
        fragment.append(row);
      });
      if(result.more){
        const more=document.createElement("div");more.textContent="Viser 20 treff. Skriv mer av navnet for å avgrense.";fragment.append(more);
      }
      dest.replaceWith(fragment);
    }catch{msg("Kunne ikke hente aksjonærer.");}
  }
