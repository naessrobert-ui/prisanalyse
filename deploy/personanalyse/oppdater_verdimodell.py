"""Oppdater installerte eiertall på Pi til ny verdimodell. Kjør fra prosjektroten:

    .venv/bin/python deploy/personanalyse/oppdater_verdimodell.py

Gjør dette:
  1. Kjører enhetstestene for verdimodellen.
  2. Kopierer verdimodell.py, balanse.py og eiertall.py til prosjektroten
     (eiertall.py erstatter den installerte versjonen).
  3. Oppdaterer tekstene i rangeringen og bytter 10 x årsresultat i
     personpanelets Formue-fane med modellverdien fra /skatt/api/eierverdi.
  4. Øker tidsgrensen for den nattlige jobben og starter webtjenesten på nytt.

Tar sikkerhetskopi og ruller tilbake hvis noe feiler. Første fulle henting av
balansetall fra Brreg startes etterpå for hånd (se utskriften til slutt).
"""
from pathlib import Path
import os,sys,subprocess as sp,tempfile,time
src=Path(__file__).resolve().parent
root=Path.cwd()
WEB='prisanalyse-pi-test.service'
units=Path.home()/'.config/systemd/user'
JOB=units/'eiertall2025.service'

TEKSTBYTTER=[('value:"Aksjeverdi",gain:"Merverdi over EK",scenario:"Formue + merverdi"};', 'value:"Aksjeverdi (modell)",gain:"Merverdi over skatteverdi",scenario:"Formue + merverdi"};'), ('Kun direkte eierskap ved årsslutt. Alle selskapstall vektes med eierandel. Inntekt + resultat er et scenario, ikke lønn. Utbytte kan telles dobbelt og gevinster kan være engangsbeløp. Aksjeverdi per post er eierandel × høyeste av 0, bokført egenkapital og 10 × årsresultat. Merverdi er aksjeverdien minus eierens andel av positiv bokført egenkapital. Faktisk skatteverdi er ukjent.', 'Direkte eierskap ved årsslutt, med gjennomlys av selskaper som eies via holdingselskap. Alle selskapstall vektes med eierandel. Inntekt + resultat er et scenario, ikke lønn. Utbytte kan telles dobbelt og gevinster kan være engangsbeløp. Aksjeverdi per selskap er det høyeste av bokført egenkapital og 7 × snittlig driftsresultat siste tre år − netto rentebærende gjeld + verdien av eide selskaper. Eiendom bruker 14 ×, banker og forsikring bokført egenkapital. Netto gjeld er anslått som langsiktig gjeld − bankinnskudd − kortsiktige investeringer. Merverdi er aksjeverdien minus 80 % av eierens andel av bokført egenkapital, som anslag på det skatteformuen allerede inneholder. Faktisk skatteverdi er ukjent. Noterte og utenlandske selskaper mangler ofte grunnlag. Dekning viser hvor mange poster som har verdi.'), ('* betyr uten postnummerkontroll.', '* betyr uten postnummer- eller kommunekontroll.')]

# Personpanelet (panel.js + automatisk-valg.py): hent modellverdier etter personanalysen.
PANEL_HENT=('data=await r.json();show();','data=await r.json();await eierModell(data);show();')
PANEL_FUNK=('function personPanel(m,p){', '''async function eierModell(d){
  try{
    const orgs=[...new Set((d.years||[]).flatMap(a=>(a.companies||[]).map(c=>c.org)).filter(o=>/^[0-9]{9}$/.test(o||"")))].slice(0,500);
    if(!orgs.length)return;
    const r=await fetch("/skatt/api/eierverdi",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({orgs})});
    if(!r.ok)return;
    const m=await r.json();
    for(const a of d.years||[])for(const c of a.companies||[])if(m.selskap[c.org]&&a.year===m.aar)c.modell=m.selskap[c.org];
  }catch{}
}
function personPanel(m,p){''')
PANEL_VERDI=('''        if(!(c.share>0 && c.share<=1) || !Number.isFinite(r.equity) || !Number.isFinite(r.profit)
            || (r.y!=null && Number(r.y)!==a.year))return null;
        const verdi=c.share*Math.max(0,r.equity,10*r.profit);
        return {verdi,tillegg:verdi-c.share*Math.max(0,r.equity)};''',
'''        if(!(c.share>0 && c.share<=1))return null;
        if(c.modell&&Number.isFinite(c.modell.verdi)){
          const verdi=c.share*c.modell.verdi;
          return {verdi,tillegg:verdi-0.8*c.share*Math.max(0,c.modell.ek||0)};
        }
        if(!Number.isFinite(r.equity) || (r.y!=null && Number(r.y)!==a.year))return null;
        const verdi=c.share*Math.max(0,r.equity);
        return {verdi,tillegg:verdi-0.8*c.share*Math.max(0,r.equity)};''')
PANEL_TEKST=('Eierandel × høyeste av 0, bokført egenkapital og 10 × årsresultat. Kun merverdi over positiv bokført egenkapital legges til.',
             'Verdimodell: høyeste av bokført egenkapital og 7 × snittlig driftsresultat − netto gjeld + eide selskaper (se Metode i rangeringen). Uten modellverdi brukes bokført egenkapital. Merverdi er verdien minus 80 % av andel bokført egenkapital.')
PANEL_HEADER=('"Merverdi over EK"]','"Merverdi over skatteverdi"]')

def put(path,content):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as f:
        f.write(content)
    os.chmod(f.name,path.stat().st_mode & 0o777 if path.exists() else 0o600)
    os.replace(f.name,path)

def ctl(*args,check=True):
    return sp.run(['systemctl','--user',*args],check=check)

def html_patch(html):
    endret=[]
    deler=[('rangering',p) for p in TEKSTBYTTER]+[('panel-henting',PANEL_HENT),('panel-funksjon',PANEL_FUNK),
           ('panel-verdi',PANEL_VERDI),('panel-tekst',PANEL_TEKST),('panel-overskrift',PANEL_HEADER)]
    for navn,(a,b) in deler:
        if navn=='panel-funksjon':
            if 'async function eierModell' in html: continue
        elif b in html:
            continue
        n=html.count(a)
        if n!=1:
            print(f'Hopper over {navn}: fant teksten {n} ganger. Malen er en annen enn forventet.')
            if navn in ('panel-funksjon','panel-henting') and 'async function eierModell' not in html:
                raise SystemExit('Personpanelet har en annen form enn forventet. Avbrutt uten endringer.')
            continue
        html=html.replace(a,b)
        endret.append(navn)
    from jinja2 import Environment
    Environment().parse(html)
    return html,endret

def main():
    if not (root/'skatt_routes.py').exists() or not (root/'eiertall.py').exists():
        sys.exit('Kjør fra prosjektroten med eiertall installert.')
    if not (root/'data/skatt/postnr_kommune.json').exists():
        sys.exit('Mangler data/skatt/postnr_kommune.json. Sjekk ut grenen først.')
    sp.run([sys.executable,'-m','pytest','-q','-p','no:cacheprovider','test_verdimodell.py'],check=True,cwd=src)
    tpl=root/'templates/skatt.html'
    html,endret=html_patch(tpl.read_text())
    print('Endrer i malen:',', '.join(endret) or 'ingenting')
    files={root/'verdimodell.py':(src/'verdimodell.py').read_bytes(),
           root/'balanse.py':(src/'balanse.py').read_bytes(),
           root/'eiertall.py':(src/'eiertall.py').read_bytes(),
           tpl:html.encode()}
    if JOB.exists():
        unit=JOB.read_text()
        if 'TimeoutStartSec=90min' in unit:
            files[JOB]=unit.replace('TimeoutStartSec=90min','TimeoutStartSec=4h').encode()
    for p,v in files.items():
        if p.suffix=='.py': compile(v,str(p),'exec')
    ctl('is-active','--quiet',WEB)
    state=Path.home()/'.local/state'
    backup=Path(tempfile.mkdtemp(prefix='verdimodell-',dir=state))
    print('Sikkerhetskopi',backup,flush=True)
    old={p:p.read_bytes() if p.exists() else None for p in files}
    for p,v in old.items():
        if v is not None: (backup/p.name).write_bytes(v)
    try:
        for p,v in files.items(): put(p,v)
        ctl('daemon-reload')
        sp.run([sys.executable,'-c','import skatt_routes; from flask import Flask; a=Flask("t"); a.register_blueprint(skatt_routes.skatt_bp); r={x.rule for x in a.url_map.iter_rules()}; assert "/skatt/api/eiertall" in r and "/skatt/api/eierverdi" in r'],check=True,cwd=root)
        ctl('restart',WEB)
        for _ in range(35):
            time.sleep(1)
            r=sp.run(['curl','-s','-o','/dev/null','-w','%{http_code}','--max-time','3','http://127.0.0.1:8800/skatt/'],capture_output=True)
            if r.stdout in (b'302',b'303',b'401',b'403'): break
        else: raise RuntimeError('Kunne ikke bekrefte tilgangskontrollen')
        ctl('is-active','--quiet',WEB)
    except BaseException:
        for p,v in old.items():
            if v is None: p.unlink(missing_ok=True)
            else: put(p,v)
        ctl('daemon-reload',check=False)
        ctl('restart',WEB,check=False)
        raise
    print()
    print('Ny verdimodell er installert. Rangeringen bruker den fra neste kjøring.')
    print('Første fulle henting av balansetall fra Brreg (kan ta noen timer):')
    print(f'  cd {root} && nohup .venv/bin/python -u eiertall.py balanse > ~/eiertall-balanse.log 2>&1 &')
    print('Følg med:  tail -f ~/eiertall-balanse.log')

if __name__=='__main__':
    main()
