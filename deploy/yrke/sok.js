      const ekstra=pe.yrker||[];
      if(pe.yrker===null)html+='<div>Yrkeslistene er midlertidig utilgjengelige.</div>';
      if(ekstra.length)html+='<div class="gruppe">Yrkeslister · 2025</div>'+ekstra.map((t,i)=>
        '<div data-yrke="'+i+'">'+esc(tittelNavn(t.navn))+' ('+esc(t.fodselsaar||"ukjent fødselsår")+')<small>'+esc(t.detaljer[0])+'</small></div>').join("");
