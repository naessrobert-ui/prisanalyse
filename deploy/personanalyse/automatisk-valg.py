"""Automatisk eierutvalg og separat formuesscenario i personpanelet."""
from pathlib import Path
import os, tempfile, subprocess as sp, time
from jinja2 import Environment

def patch(html):
    if 'const eierValgPerAar=' in html:
        return html
    i=html.index('function personPanel(m,p){')
    j=html.index('  async function visPerson(',i)
    s=html[i:j]
    def change(a,b):
        nonlocal s
        if s.count(a)!=1:
            raise ValueError('Uventet mal ved '+a[:38])
        s=s.replace(a,b)
    change('chosen=new Set(),loading=false;', '''chosen=new Set(),loading=false;
  const eierValgPerAar=new Map();''')
    change('chosen.clear();index=1;show();','show();')
    change('    const list=a.companies.filter(c=>chosen.has(c.org));','''    if(!eierValgPerAar.has(a.year)){
      const auto=a.companies.filter(c=>c.org && Number.isFinite(c.share) && c.share>0 && c.share<=1);
      eierValgPerAar.set(a.year,new Set(auto.map(c=>c.org)));
    }
    chosen=eierValgPerAar.get(a.year);
    const list=a.companies.filter(c=>chosen.has(c.org));''')
    start=s.index('    let html=',s.index('const list=a.companies.filter'))
    stop=s.index('    if(index===1)',start)
    change(s[start:stop],'''    const basis=p.owner?"Valgt aksjonær. Ingen kobling til skattelistene.":a.postal?"Mulig treff på navn, fødselsår og postnummer.":"Mulig treff på navn og fødselsår uten postnummerkontroll.";
    let html=note(basis+" Poster med kjent eierandel er forhåndsvalgt. Endre utvalget under Eierskap. Valgene gjelder mens profilen er åpen.");
''')
    change('    if(a.blocked){','    pane.oninput=null;\n    if(a.blocked){')
    change('      html+=table(["Selskap","Eierandel","Andel bokført EK"', '''      const verdier=list.map(c=>{
        const r=c.account||{};
        if(!(c.share>0 && c.share<=1) || !Number.isFinite(r.equity) || !Number.isFinite(r.profit)
            || (r.y!=null && Number(r.y)!==a.year))return null;
        const verdi=c.share*Math.max(0,r.equity,10*r.profit);
        return {verdi,tillegg:verdi-c.share*Math.max(0,r.equity)};
      });
      const dekning=verdier.filter(Boolean);
      const sumVerdi=dekning.reduce((v,x)=>v+x.verdi,0);
      const merverdi=dekning.reduce((v,x)=>v+x.tillegg,0);
      html+=table(["Selskap","Eierandel","Aksjeverdi","Merverdi over EK"],
        list.map((c,i)=>[label(c),pct(c.share),money(verdier[i]?.verdi),money(verdier[i]?.tillegg)]));
      if(dekning.length===list.length){
        html+='<h3>Valgte aksjeposter · '+money(sumVerdi)+' kr</h3>';
        if(Number.isFinite(a.tax?.formue)&&a.tax.formue>0){
          html+='<h3 style="color:#96d6fb">Formue + merverdi · '+money(a.tax.formue+merverdi)+' kr</h3>';
        }else html+=note("Ingen positiv skatteformue å beregne scenario fra.");
      }else html+=note("Grunnlag for "+dekning.length+" av "+list.length+" valgte selskaper. Samlet scenario krever eierandel, egenkapital og årsresultat for alle i "+a.year+".");
      html+=note("Modell for valgte poster i "+a.year+" · Eierandel × høyeste av 0, bokført egenkapital og 10 × årsresultat. Kun merverdi over positiv bokført egenkapital legges til. Faktisk skatteverdi er ukjent. Endringer her påvirker ikke den nattlige rangeringen.");
      html+='<details><summary style="cursor:pointer">Alternativ beregning med egne verdier</summary>';
      html+=table(["Selskap","Eierandel","Andel bokført EK"''')
    change('Tallene lagres ikke.");','Tallene lagres ikke.")+"</details>";')
    result=html[:i]+s+html[j:]
    Environment().parse(result)
    return result

def write(path,data):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
        f.write(data)
    os.chmod(f.name,path.stat().st_mode & 0o777)
    os.replace(f.name,path)

def main():
    path=Path('templates/skatt.html')
    old=path.read_bytes()
    new=patch(old.decode()).encode()
    if old==new:
        print('Automatisk valg er allerede installert.')
        return
    def service(action):
        sp.run(['systemctl','--user',action,'prisanalyse-pi-test.service'],check=True)
    service('is-active')
    backup=Path(tempfile.mkdtemp(prefix='eierutvalg-',dir=Path.home()/'.local/state'))/'skatt.html'
    backup.write_bytes(old)
    print('Sikkerhetskopi',backup)
    if path.read_bytes()!=old:
        raise SystemExit('Malen ble endret underveis. Avbrutt.')
    write(path,new)
    try:
        service('restart')
        for _ in range(35):
            time.sleep(1)
            r=sp.run(['curl','-s','-o','/dev/null','-w','%{http_code}','--max-time','3','http://127.0.0.1:8800/skatt/'],capture_output=True)
            if r.stdout in (b'302',b'303',b'401',b'403'):break
        else: raise RuntimeError('Kunne ikke bekrefte tilgangskontrollen')
        service('is-active')
    except BaseException:
        if path.read_bytes()==new:
            write(path,old)
            service('restart')
        raise
    print('Automatisk eierutvalg og formuesscenario installert.')
if __name__=='__main__':
    main()
