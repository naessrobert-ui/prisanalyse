#!/usr/bin/env python3
"""Liten lesetest for Prisanalyse. Python 3.10+, poppler-utils og tesseract-ocr-eng.

python3 skattepilot.py              # kun selvtest, uten nett
python3 skattepilot.py --kontroll ORG ÅR SUM_KORTSIKTIG_GJELD BETALBAR_SKATT
Legg til --pilot for å undersøke inntil ti lokale 2025-selskaper etter kontrollen.

Kjør som vanlig bruker. Bare psql bruker sudo, med fast skrivebeskyttet SQL.
Betalbar skatt er en balansepost. Kontantstrømlinjer er kun spor for manuell
kontroll av selskap, valuta, fortegn, skala og år. Tomme felt betyr ukjent.
python3 skattepilot.py --betalinger STI/resultat.csv [--eiti "ORG=SELSKAP" ...]
Etterkontrollen bruker OCR til og med side 40 og lagrer PDF/uttrekk lokalt.
EITI krever manuelt kontrollert kobling fra orgnr til navn i 2025-arket.
"""
import argparse
import csv
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

BASE = "https://data.brreg.no/regnskapsregisteret/regnskap/aarsregnskap/kopi"
DEMO = ("000000000", 2022, 45789234, 2654731)
SQL = """
BEGIN READ ONLY;
SET LOCAL statement_timeout = '90s';
SELECT orgnr::text, sum_kortsiktig_gjeld
FROM regnskap_v2.tall
WHERE regnskapsaar=2025 AND upper(regnskapstype::text)='SELSKAP'
  AND valuta='NOK' AND organisasjonsform='AS'
  AND regnskapsperiode_fra::date=DATE '2025-01-01'
  AND regnskapsperiode_til::date=DATE '2025-12-31'
  AND ordinaert_resultat_foer_skattekostnad>0
  AND sum_kortsiktig_gjeld>0
  AND abs(sum_eiendeler-sum_egenkapital_gjeld)<=1
  AND orgnr::text ~ '^[0-9]{9}$'
GROUP BY orgnr, sum_kortsiktig_gjeld
ORDER BY max(ordinaert_resultat_foer_skattekostnad) DESC, orgnr, sum_kortsiktig_gjeld
LIMIT 30;
ROLLBACK;
"""
def sample():
    from decimal import Decimal
    out = subprocess.check_output(
        ["sudo","-u","postgres","psql","-X","-qAt","-v","ON_ERROR_STOP=1",
         "-d","regnskap","-c",SQL], text=True)
    totals = {}
    for line in out.splitlines():
        org, value = line.split('|')
        if re.fullmatch('[0-9]{9}', org):
            totals.setdefault(org, set()).add(Decimal(value))
    rows = [(org, 2025, next(iter(numbers)), None)
            for org,numbers in totals.items() if len(numbers)==1]
    if not rows:
        raise SystemExit("Ingen treff i uttrekket. Kontroller regnskapstype, valuta og datoer.")
    return rows[:10]

def parse_layout(text, org, year, total):
    # Brreg-oppstilling i hele NOK. Årskolonnen er høyrejustert.
    pages = text.replace('\xa0',' ').replace('−','-').expandtabs().split('\f')
    possible, hints = [], []
    header = re.compile(r'(?im)^[ \t]*Beløp\s+i\s*:?\s*NOK\s+(?:Note\s+)?('+str(year)+r')\s+'+str(year-1)+r'\s*$')
    def footer(part):
        return re.search(r'(?i)organisasjonsnr\.?\s*:?\s*'+r'\s*'.join(org)+r'\s+side\s+(\d+)\s+av\s+(\d+)\b',part)
    for num, page in enumerate(pages, 1):
        for line in page.splitlines():
            if re.search(r'\b(?:betalt(?:e)?\s+(?:inntekts)?skatt(?:er)?|'
                         r'utbetaling(?:er)?\s+av\s+skatt|skatt(?:er)?\s+betalt|income taxes paid)\b',line,re.I) and re.search(r'\d',line):
                hints.append(f"s. {num} " + " ".join(line.split())[:155])
        if num>8 or org not in re.sub(r'\s','',page) or re.search('konsernregnskap',page,re.I):
            continue
        if not re.search(r'(?im)^\s*(?:sum\s+)?kortsiktig\s+gjeld\b',page):
            continue
        # Brreg kan dele balansen på flere sider uten å gjenta årstall.
        source = page
        head = header.search(source)
        if not head:
            if num==1 or re.search(r'(?im)^\s*Beløp\s+i\b',page):
                continue
            source=pages[num-2]
            prev,cur=footer(source),footer(page)
            if not (prev and cur and prev[2]==cur[2] and int(prev[1])+1==int(cur[1])):
                continue
            if not re.search(r'(?im)^\s*BALANSE\b',source) or re.search('konsernregnskap',source,re.I):
                continue
            head=header.search(source)
            if not head:
                continue
        edge = head.end(1)-source.rfind('\n',0,head.start(1))-1
        def extract(label):
            hits=[]
            for ln in page.splitlines():
                prefix=re.match(r'\s*'+r'\s+'.join(label.split())+r'(?=\s|$)',ln,re.I)
                if not prefix:
                    continue
                for m in re.finditer(r'(?<!\S)(?:[0-9]{1,3}(?: {1,2}[0-9]{3})+|[0-9]+)(?!\S)',ln):
                    if m.start()>=prefix.end() and abs(m.end()-edge)<=2:
                        hits.append((int(m.group().replace(' ','')),ln.strip()))
            return hits
        sums = extract('sum kortsiktig gjeld')
        taxes = extract('betalbar skatt')
        if len(sums)==1 and abs(sums[0][0]-total)<=1 and len(taxes)==1:
            possible.append((num,*taxes[0]))
    if len(possible)!=1:
        return None, '', '', hints
    num, amount, proof=possible[0]
    return amount, num, proof, hints

def selftest():
    org,year,total,known=DEMO
    def row(label,note,n,n0):
        return f'{label:33}{note:7}{n:>20}{n0:>18}'
    demo='Organisasjonsnr: 000 000 000\n'+row('Beløp i: NOK','Note','2022','2021')+'\nKortsiktig gjeld\n'
    demo+=row('Betalbar skatt','8','2 654 731','987 654')+'\n'
    demo+=row('Sum kortsiktig gjeld','','45 789 234','23 456 789')+'\n'
    for txt,expected in [(demo,known),(demo.replace('2 654 731','        0'),0),
            (demo.replace('2 654 731','         '),None),(demo.replace('2022','2020'),None),
            (demo.replace('45 789 234','45 789 334'),None),(demo.replace('NOK','TNOK'),None),
            (demo.replace('000 000','999 718'),None),(demo+'\f'+demo,None)]:
        if parse_layout(txt,org,year,total)[0]!=expected:
            raise SystemExit('Selvtest feilet.')
    first,second=demo.split('Kortsiktig gjeld')
    split=first+'BALANSE\nOrganisasjonsnr 000 000 000   Side 2 av 3\fKortsiktig gjeld'+second+'Organisasjonsnr 000 000 000   Side 3 av 3'
    for txt,expected in [(split,known),(split.replace('Side 2','Side 1'),None),
            (split.replace('000 000 000','111 111 111',2),None),
            (split.replace('2022','2020'),None),(split.replace('2 654 731','         '),None),
            (split.replace('45 789 234','45 789 333'),None)]:
        if parse_layout(txt,org,year,total)[0]!=expected:
            raise SystemExit('Selvtest for delt balanse feilet.')
    print('Selvtest OK, 14 prøver på konstruerte tabellinjer.',flush=True)

def read_pdf(url, *, with_data=False):
    # Brregs OpenAPI angir application/octet-stream for årsregnskapskopier.
    for accept in ('application/octet-stream', '*/*'):
        try:
            req=Request(url,headers={'Accept':accept,'User-Agent':'RegnskapSkattepilot/1.1'})
            with urlopen(req,timeout=40) as r:
                data=r.read(32000001)
            break
        except HTTPError as exc:
            if exc.code!=406 or accept=='*/*':
                raise
            exc.close()
            print('HTTP 406. Prøver én gang med Accept: */*',flush=True)
            time.sleep(10)
    if len(data)>32000000 or not data.startswith(b'%PDF'):
        raise ValueError('Ugyldig PDF eller over 32 MB')
    return pdf_text(data),(data if with_data else len(data))

def pdf_text(data):
    # Fast tegnbredde bevarer samme kolonne på begge sider av sideskiftet.
    run=subprocess.run(['pdftotext','-fixed','5.76','-enc','UTF-8','-l','120','-','-'],
                       input=data,capture_output=True,timeout=45,check=True)
    return run.stdout.decode('utf-8','replace')

def ocr_layout(data, number, scale):
    """Behold plasseringen av tall slik at tomme årskolonner forblir tomme."""
    pg=str(number)
    image=subprocess.run(['pdftoppm','-f',pg,'-l',pg,'-singlefile','-gray',
                          '-scale-to',str(scale),'-'],input=data,
                         capture_output=True,check=True,timeout=45).stdout
    proc=subprocess.run(['tesseract','stdin','stdout','-l','eng','--psm','6','tsv'],
                        input=image,capture_output=True,timeout=90,
                        env=dict(os.environ,OMP_THREAD_LIMIT='1'))
    if proc.returncode:
        raise ValueError('Tesseract: '+proc.stderr.decode('utf-8','replace')[:160])
    rows={}
    width=None
    for line in proc.stdout.decode('utf-8','replace').splitlines()[1:]:
        v=line.split('\t',11)
        if len(v)!=12:
            continue
        if v[0]=='1':
            width=int(v[8])
        word=v[11].strip()
        if v[0]=='5' and word:
            rows.setdefault(tuple(v[2:5]),[]).append((int(v[6]),int(v[6])+int(v[8]),word))
    if not width:
        return ''
    # Samle ord ved siden av hverandre, men behold avstanden mellom kolonner.
    result=[]
    for words in rows.values():
        parts=[]
        for x,right,word in sorted(words):
            if parts and x-parts[-1][0] < width*0.027:
                word=parts.pop()[1]+' '+word
            parts.append((right,word))
        line=''
        for right,word in parts:
            pos=round(105*right/width)-len(word)
            line+=' '*max(3,pos-len(line))+word
        line=re.sub(r'(?i)^\s*bel[oø0ge]p\s+i\s*:?\s*(?=NOK\b)',
                    lambda m:'Beløp i: '.rjust(len(m[0])),line)
        result.append(line)
    return '\n'.join(result)


def analyse_pdf(content, data, org, year, total, control):
    result=parse_layout(content,org,year,total)
    if result[0] is not None:
        return result,'tekst',content
    pages=content.split('\f')
    if pages and not pages[-1].strip():
        pages.pop()
    if control:
        print('Tegn fra pdftotext på de første sidene:',
              [len(x.strip()) for x in pages[:6]],flush=True)
    if not pages:
        return result,'ingen sider',content
    if not shutil.which('tesseract'):
        raise SystemExit('Mangler OCR. Kjør sudo apt install tesseract-ocr tesseract-ocr-eng')
    # Start med de vanlige balansesidene. Bruk bare én CPU-tråd, og les
    # aldri lenger enn de første åtte sidene med OCR i denne piloten.
    last=content
    for scale in (2048,2400) if control else (2048,):
        scan=['']*min(8,len(pages))
        for number in (3,4,2,5,1,6,7,8):
            if number>len(scan):
                continue
            if control:
                print('OCR side',number,'oppløsning',scale,flush=True)
            scan[number-1]=ocr_layout(data,number,scale)
            last='\f'.join(scan)
            value,page,line,_=parse_layout(last,org,year,total)
            if value is not None:
                return (value,page,line,result[3]),'OCR',last
    return result,'OCR uten sikkert treff',last

EITI_URL='https://www.norskpetroleum.no/wp-content/uploads/80_EITI_tabell_2021-2025.xlsx'

def eiti_2025(data):
    """Les bare skattekolonnen i Norsk Petroleums publiserte 2025-ark."""
    import io, zipfile
    from decimal import Decimal
    from xml.etree import ElementTree as ET
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        def xml(name):
            if z.getinfo(name).file_size>8000000:
                raise ValueError('For stor XML-fil')
            return ET.fromstring(z.read(name))
        sheet=xml('xl/workbook.xml').find(".//{*}sheet[@name='2025']")
        rel=sheet.attrib['{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id']
        target=next(x.attrib['Target'] for x in xml('xl/_rels/workbook.xml.rels') if x.attrib['Id']==rel)
        if not re.fullmatch('worksheets/sheet[0-9]+[.]xml',target):
            raise ValueError('Ukjent arkformat')
        strings=[''.join(s.itertext()).strip() for s in xml('xl/sharedStrings.xml')]
        cells={}
        for cell in xml('xl/'+target).iterfind('.//{*}c'):
            val=cell.findtext('{*}v')
            if val:
                cells[cell.attrib['r']]=strings[int(val)] if cell.get('t')=='s' else val
    if cells.get('C5')!='Skatt' or '1000 kroner' not in cells.get('B4','') or cells.get('B38')!='Totalsum':
        raise ValueError('Uventet kolonne, enhet eller sumrad i EITI')
    items={}
    for n in range(6,38):
        if 'C'+str(n) not in cells:
            continue
        key=cells['B'+str(n)].casefold().strip()
        if key in items:
            raise ValueError('Tvetydig selskapsnavn')
        items[key]=(Decimal(cells['C'+str(n)])*1000,n)
    if abs(sum(t[0] for t in items.values())-Decimal(cells['C38'])*1000)>1:
        raise ValueError('EITI-summen avviker')
    return {k:(round(v),n) for k,(v,n) in items.items()}

PAID=re.compile(r'\b(?:(?:periodens? |arets )?betalt[ea]? (?:inntekts|selskap|petroleums)?skatt(?:er)?|'
                r'utbetaling\w* (?:av |for )?skatt\w*|skatt\w* (?:som er )?betalt|'
                r'(?:income |corporate |petroleum )?tax(?:es)? (?:paid|payments?|refunded)|'
                r'paid (?:income )?tax(?:es)?|payments? of (?:income )?tax(?:es)?)\b')
CASH=re.compile(r'cash ?flows?|kontantstr.m|operasjonelle aktiviteter|operating activities')
DUE=re.compile(r'\b(?:betalbar skatt|(?:income )?tax(?:es)? payable|current tax liabilities)\b')

def evidence(text,num):
    lines=[' '.join(x.split()) for x in text.splitlines() if x.strip()]
    norm=[l.casefold().replace('å','a').replace('ø','o') for l in lines]
    section=bool(CASH.search(' '.join(norm)))
    hits=[]
    for i,s in enumerate(norm):
        paid=PAID.search(s)
        if paid or (DUE.search(s) and (num<=8 or 'total' in s or 'sum' in s)):
            which=('Kontantstrøm' if section else 'Mulig betaling') if paid else 'Balanse/note'
            line=lines[i]
            if not re.search(r'\d',line) and i+1<len(lines) and re.match(r'^[-(0-9]',lines[i+1]):
                line+=' '+lines[i+1]
            hits.append((num,which,line[:180]))
    return hits

def inspect_cash(data,content,org,folder):
    pages=content.split('\f')
    if pages and not pages[-1].strip():
        pages.pop()
    hits=[]
    limit=min(len(pages),40)
    for n,part in enumerate(pages[:limit],1):
        if n%10==0:
            print('  Går gjennom side',n,'av',limit,flush=True)
        lines=evidence(part,n)
        if not lines and (len(re.sub(r'\s+','',part))<160 or CASH.search(part.casefold())):
            local=folder/f'{org}-s{n}.txt'
            if not local.exists():
                try:
                    raw=ocr_layout(data,n,2048)
                except (OSError,ValueError,subprocess.SubprocessError) as e:
                    print('  OCR feilet på side',n,type(e).__name__)
                    continue
                local.write_text(raw,encoding='utf-8')
            lines=evidence(local.read_text(encoding='utf-8'),n)
        hits.extend(lines)
    return hits,limit,len(pages)

def payments(previous,pairs):
    """Etterkontroll av det samme utvalget. Ingen SQL eller oppdatering av databasen."""
    if os.geteuid()==0:
        raise SystemExit('Kjør Python som vanlig bruker.')
    with previous.open(encoding='utf-8-sig',newline='') as inp:
        rows=[row for row in csv.DictReader(inp,delimiter=';') if row['år']=='2025' and row['status']!='Kontroll OK']
    ids={r['orgnr'] for r in rows}
    if not 1<=len(rows)<=10 or len(ids)!=len(rows) or any(not re.fullmatch('[0-9]{9}',x) for x in ids):
        raise SystemExit('Kontroller at filen har 1–10 ulike 2025-selskaper.')
    names={}
    for pair in pairs:
        org,sep,name=pair.partition('=')
        if not sep or org not in ids or not name.strip() or org in names or name.casefold() in names.values():
            raise SystemExit('Sjekk --eiti ORG=NAVN mot utvalget.')
        names[org]=name.casefold()
    cache=previous.parent/'betalingsvedlegg'
    cache.mkdir(mode=0o700,exist_ok=True)
    report=Path(tempfile.mkdtemp(prefix='betalinger-',dir=previous.parent))/'kontroll.csv'
    print('Resultat:',report.resolve(),flush=True)
    taxes={}
    if names:
        try:
            file=cache/'eiti2025.xlsx'
            if file.exists():
                data=file.read_bytes()
            else:
                with urlopen(EITI_URL,timeout=35) as r:
                    data=r.read(4000001)
            if len(data)>4000000:
                raise ValueError('For stor EITI-fil')
            taxes=eiti_2025(data)
            if not file.exists():
                file.write_bytes(data)
        except Exception as e:
            print('EITI utilgjengelig, fortsetter med PDF.',type(e).__name__,str(e)[:90])
    last=None
    with report.open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.writer(f,delimiter=';')
        w.writerow(['orgnr','år','betalbar_kandidat_NOK','betalt_sokkel_EITI_NOK','kilde','status','linjer_til_kontroll'])
        for row in rows:
            org=row['orgnr']
            prior=row['betalbar_skatt_NOK']
            if not prior.isdigit():
                prior=''
            key=names.get(org)
            if key in taxes:
                value,ref=taxes[key]
                print(org,'Betalt skatt sokkel',value,'NOK (EITI 2025, C'+str(ref)+')',flush=True)
                w.writerow([org,2025,prior,value,EITI_URL,'EITI 2025 C'+str(ref),key])
                f.flush()
                continue
            url=f'{BASE}/{org}/2025'
            file=cache/f'{org}.pdf'
            print(org,'Leser kontantstrøm og skattenote …',flush=True)
            try:
                if file.exists():
                    data=file.read_bytes()
                    content=pdf_text(data)
                else:
                    if last is not None:
                        time.sleep(max(0,10-(time.monotonic()-last)))
                    last=time.monotonic()
                    content,data=read_pdf(url,with_data=True)
                    tmp=file.with_suffix('.part')
                    tmp.write_bytes(data)
                    tmp.replace(file)
                hits,n,pages=inspect_cash(data,content,org,cache)
                review=[f's. {k} {kind} | {line}' for k,kind,line in hits]
                for line in review[:15]:
                    print(' ',line,flush=True)
                status='Sjekk betalingslinjer' if any(h[1]!='Balanse/note' for h in hits) else 'Betaling uavklart'
                print(' ',status,'(søk til side',n,'av',pages,')',flush=True)
                w.writerow([org,2025,prior,'',url,status,' // '.join(review)[:30000]])
            except (URLError,OSError,ValueError,subprocess.SubprocessError) as e:
                print(org,'Feil',str(e)[:130],flush=True)
                w.writerow([org,2025,prior,'',url,type(e).__name__,''])
                if isinstance(e,HTTPError) and (e.code in (403,406,429) or e.code>=500):
                    raise SystemExit('Stoppet. Tidligere vedlegg beholdes for ny kjøring.')
            f.flush()
    print('Ferdig. Sjekk år, enhet og selskap i PDF før bruk. Tomt felt betyr ukjent.')


def main():
    p=argparse.ArgumentParser(description=__doc__,formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--pilot',action='store_true')
    p.add_argument('--kontroll',nargs=4,metavar=('ORG','ÅR','GJELD','SKATT'))
    p.add_argument('--betalinger',type=Path)
    p.add_argument('--eiti',nargs='+',default=[])
    a=p.parse_args()
    if a.betalinger:
        if a.pilot or a.kontroll:
            p.error('Bruk --betalinger uten --pilot eller --kontroll.')
        return payments(a.betalinger,a.eiti)
    selftest()
    if not (a.pilot or a.kontroll):
        return
    if not a.kontroll:
        p.error('Oppgi --kontroll ORG ÅR SUM_KORTSIKTIG_GJELD BETALBAR_SKATT før piloten.')
    if not all(re.fullmatch(pattern,value) for pattern,value in zip(
            ['[0-9]{9}','20[0-9]{2}','[0-9]{1,18}','[0-9]{1,18}'],a.kontroll)):
        p.error('Bruk ni sifre i orgnr og hele kroner uten mellomrom.')
    if os.geteuid()==0:
        raise SystemExit('Kjør som vanlig bruker uten sudo foran Python.')
    if not shutil.which('pdftotext') or not shutil.which('pdftoppm'):
        raise SystemExit('Mangler pdftotext. På Raspberry Pi OS kan du bruke sudo apt install poppler-utils')
    folder=Path(tempfile.mkdtemp(dir=Path.cwd(),prefix='skattepilot-'))
    path=folder/'resultat.csv'
    print('Kontrollfil:',path,flush=True)
    rows=[(a.kontroll[0], *map(int,a.kontroll[1:]))]
    good=tried=0
    with path.open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.writer(f,delimiter=';')
        w.writerow(['orgnr','år','status','betalbar_skatt_NOK','pdf_side','kontrollinje',
                    'mulige_betalingslinjer_må_sjekkes','pdf_bytes','kilde','metode'])
        for i,(org,year,total,known) in enumerate(rows):
            if i:
                time.sleep(10)
                tried+=1
            url=f'{BASE}/{org}/{year}'
            amount=None
            page=proof=size=''
            method='—'
            hints=[]
            stop=False
            try:
                content,data=read_pdf(url,with_data=True)
                size=len(data)
                if i==0:
                    (folder/'kontroll.pdf').write_bytes(data)
                fields,method,diagnostic=analyse_pdf(content,data,org,year,total,i==0)
                amount,page,proof,hints=fields
                if i==0:
                    (folder/'kontroll.txt').write_text(diagnostic,encoding='utf-8')
                status='Kandidat, sjekk PDF' if amount is not None else 'Uavklart'
                if i==0:
                    status='Kontroll OK' if amount==known else 'Referanse feilet'
                    if amount!=known:
                        print('PDF-størrelse',size,'byte. Forventet',known,'i balansen. Relevante linjer i PDF:')
                        for line in diagnostic.split(chr(12))[:8]:
                            for text in line.splitlines():
                                if re.search(r'(?i)(beløp\s+i|sum\s+kortsiktig\s+gjeld|betalbar\s+skatt|side\s+\d+\s+av)',text):
                                    print(text[:140])
                elif amount is not None:
                    good+=1
            except HTTPError as e:
                status=f'HTTP {e.code}'
                stop=e.code in (403,406,429) or e.code>=500
            except (URLError,ValueError,OSError,subprocess.SubprocessError) as e:
                status=type(e).__name__
                print('Detaljer:',str(e)[:200],flush=True)
                stop=True
            w.writerow([org,year,status,amount,page,proof,' | '.join(hints[:6]),size,url,method])
            f.flush()
            print(org,year,status,amount if amount is not None else '—',
                  method,'| Mulige betalingslinjer i PDF-tekst:',len(hints),flush=True)
            if stop or (i==0 and amount!=known):
                raise SystemExit('Stoppet. Sjekk kontrollfil og kilde før ny kjøring.')
            if i==0 and a.pilot:
                rows.extend(sample())
    if tried:
        print(f'Betalbar skatt funnet i {good} av {tried} forsøk. Manglende treff er ukjente. Kontroller manuelt.')
if __name__=='__main__':
    main()
