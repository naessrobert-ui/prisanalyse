      sokTreff.querySelectorAll("[data-yrke]").forEach(el=>el.onclick=()=>{
        const t=ekstra[Number(el.dataset.yrke)],m=document.getElementById("modal");
        sokTreff.style.display="none";
        if(persongraf){persongraf.destroy();persongraf=null;}
        document.getElementById("modalBak").style.display="flex";
        m.innerHTML='<button class="lukk" id="lukk">Lukk</button><h2>'+esc(tittelNavn(t.navn))+'</h2>'+
          '<p>Yrkeslister 2025 · '+(t.fodselsaar?'Født '+esc(t.fodselsaar):'Fødselsår ikke oppgitt')+'</p>'+
          t.detaljer.map(x=>'<p>'+esc(x)+'</p>').join("")+
          '<div class="tabell-boks"><table><thead><tr><th>Inntekt</th><th>Formue</th><th>Skatt</th></tr></thead><tbody><tr>'+
          [t.inntekt,t.formue,t.skatt].map(v=>'<td>'+(v==null?'–':nf0.format(v)+' kr')+'</td>').join("")+
          '</tr></tbody></table></div><p class="note">Kildetall kan være avrundet. '+(t.status==="kilderad"?'Ulike kildeopplysninger. Viser én kilderad. ':'')+
          'Ingen automatisk kobling til andre år eller aksjonærregisteret. Søk separat under Aksjonærregisteret.</p>';
      });
