/* Eierskapsvisning. Verdier i forskjellige nivåer skal ikke legges sammen. */
function eierTreRootLabel(c,i) {
  if(!/^[0-9]{9}$/.test(c.org||"")) return esc(c.title)+"<br><small>"+esc(c.org)+"</small>";
  return '<button type="button" data-eiertre="'+i+'" aria-expanded="false" style="border:0;background:none;color:#96d6fb;text-align:left;cursor:pointer;font:inherit;padding:5px 0">▸ '+esc(c.title)+'</button><br><small>'+esc(c.org)+'</small>';
}
function eierTreAndel(a,b) {
  const valid=x=>typeof x==="number"&&Number.isFinite(x)&&x>0&&x<=1;
  return valid(a)&&valid(b)?a*b:null;
}
function eierTreVerdi(value,share,source,missing) {
  if(!Number.isFinite(value)||!Number.isFinite(share)||share<=0||share>1) return "–";
  const label=source==="modell"?" modell":source==="bokfort_ek"?" bokført EK":"";
  return nf0.format(value*share)+" kr"+label+(missing>0?" · ufullstendig modell":"");
}
function eierTreRootValue(c,year) {
  if(Number.isFinite(c.modell?.verdi))
    return esc(eierTreVerdi(c.modell.verdi,c.share,"modell",c.modell.eide_mangler));
  const a=c.account||{};
  return esc(eierTreVerdi(a.y===year&&Number.isFinite(a.equity)?Math.max(0,a.equity):null,c.share,"bokfort_ek"));
}
function eierTreBind(pane,a) {
  const cache=new Map();
  async function hent(org,after="") {
    const key=org+":"+after;
    if(!cache.has(key)) {
      const pending=fetch("/skatt/api/eiertre",{method:"POST",headers:{"Content-Type":"application/json"},
        body:JSON.stringify({org,year:a.year,after})}).then(async r=>{
          if(!r.ok) throw Error();
          const d=await r.json();
          if(!Array.isArray(d.children)) throw Error();
          return d;
        }).catch(err=>{cache.delete(key);throw err;});
      cache.set(key,pending);
    }
    return cache.get(key);
  }
  function element(tag,text) {
    const e=document.createElement(tag);
    if(text!=null)e.textContent=text;
    return e;
  }
  function info(text) {
    const e=element("p",text);e.style.cssText="font-size:12px;color:#b3c5da;margin:4px 0";return e;
  }
  function formatShare(x) {return x==null?"–":nf2.format(x*100)+" %";}
  function childNode(child,path,effective,level) {
    const node=element("div");
    node.style.cssText="border-left:2px solid #344862;padding:7px 0 7px 10px;min-width:0;overflow-wrap:anywhere";
    const share=eierTreAndel(effective,child.share);
    const cycle=path.includes(child.org);
    const canExpand=!cycle&&level<8&&/^[0-9]{9}$/.test(child.org||"");
    let control;
    if(canExpand) {
      control=element("button","▸ "+child.title);
      control.type="button";control.setAttribute("aria-expanded","false");
      control.style.cssText="border:0;background:none;color:#96d6fb;font:inherit;text-align:left;cursor:pointer;padding:5px 0";
    } else control=element("strong",child.title);
    node.append(control,info([child.org,child.industry_name,child.industry].filter(Boolean).join(" · ")||"Næring ukjent"));
    node.append(info("Direkte andel "+formatShare(child.share)+" · Personens andel langs denne stien "+formatShare(share)));
    node.append(info("Personens andel av selskapsverdi: "+(cycle?"–":eierTreVerdi(child.value,share,child.value_source,child.model_missing))));
    if(child.share==null) node.append(info("Ukjent eierandel – mulig flere aksjeklasser eller duplikater."));
    if(cycle) node.append(info("Sirkeleierskap – stopper denne grenen. Ikke tell verdien på nytt."));
    else if(level>=8) node.append(info("Åtte eierledd vist. Dypere struktur ikke hentet."));
    if(canExpand) {
      const branch=element("div");branch.hidden=true;node.append(branch);
      wire(control,branch,child.org,[...path,child.org],share,level);
    }
    return node;
  }
  async function page(branch,org,path,effective,level,after="") {
    const loading=info("Henter eide selskaper …");
    branch.append(loading);
    try {
      const d=await hent(org,after);
      if(!branch.isConnected)return;
      loading.remove();
      if(!d.children.length&&!after) branch.append(info("Ingen direkte eide norske selskaper funnet i aksjonærregisteret for "+a.year+". Det utelukker ikke andre eiendeler eller manglende registrering."));
      for(const child of d.children) branch.append(childNode(child,path,effective,level+1));
      if(d.next) {
        const more=element("button","Vis flere selskaper");more.type="button";
        more.onclick=()=>{more.remove();page(branch,org,path,effective,level,d.next);};
        branch.append(more);
      }
    } catch {
      if(!branch.isConnected)return;
      loading.textContent="Kunne ikke hente eide selskaper.";
      const retry=element("button","Prøv igjen");retry.type="button";
      retry.onclick=()=>{retry.remove();loading.remove();page(branch,org,path,effective,level,after);};
      branch.append(retry);
    }
  }
  function wire(control,branch,org,path,effective,level,row=null) {
    let started=false;
    const title=control.textContent.slice(2);
    control.onclick=()=>{
      const open=control.getAttribute("aria-expanded")!=="true";
      control.setAttribute("aria-expanded",String(open));control.textContent=(open?"▾ ":"▸ ")+title;
      branch.hidden=!open;if(row)row.hidden=!open;
      if(open&&!started){started=true;page(branch,org,path,effective,level);}
    };
  }
  for(const control of pane.querySelectorAll("button[data-eiertre]")) {
    const c=a.companies[Number(control.dataset.eiertre)];
    if(!c)continue;
    const tr=control.closest("tr");
    if(!tr)continue;
    const row=element("tr"), cell=element("td"), branch=element("div");
    row.hidden=true;branch.hidden=true;cell.colSpan=tr.cells.length;
    cell.style.cssText="white-space:normal;overflow-wrap:anywhere";
    branch.style.cssText="white-space:normal;padding:5px 0";
    cell.append(branch);row.append(cell);tr.after(row);
    wire(control,branch,c.org,[c.org],c.share,1,row);
  }
}
