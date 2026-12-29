"""Installer eiertre på allerede installert personanalyse uten å endre datajobber.

Fra prosjektroten på Pi: .venv/bin/python deploy/personanalyse/oppdater_eiertre.py --check
Deretter --apply. Krever at eiertall/ny verdimodell allerede er installert.
"""
from pathlib import Path
import argparse
import os
import subprocess as sp
import sys
import tempfile
import time

SRC = Path(__file__).resolve().parent
WEB = "prisanalyse-pi-test.service"
IMPORT = "\nfrom eiertre import register as register_eiertre\nregister_eiertre(skatt_bp)\n"


def patch(html):
    from jinja2 import Environment
    if 'function eierTreBind(' in html:
        if 'if(index===1)eierTreBind(pane,a);' not in html or 'eierTreRootLabel(c,i)' not in html:
            raise ValueError("Delvis installert eiertre. Avbryter.")
        return html
    marker = "function personPanel(m,p){"
    start = html.index(marker)
    end = html.index("  async function visPerson(", start)
    s = html[start:end]

    def change(old, new):
        nonlocal s
        if s.count(old) != 1:
            raise ValueError("Uventet versjon av personpanelet ved " + old[:50])
        s = s.replace(old, new, 1)

    change('["Selskap","Eierandel","Ta med"],a.companies.map((c,i)=>[label(c),pct(c.share),',
           '["Selskap","Eierandel","Personens aksjeverdi","Ta med"],a.companies.map((c,i)=>[eierTreRootLabel(c,i),pct(c.share),eierTreRootValue(c,a.year),')
    change('Åpne Regnskap eller Inntjening etter valget.',
           'Trykk på et selskapsnavn for å se neste eierledd. Verdiene i ulike nivåer overlapper og skal ikke summeres. Bokført EK er en reserve, ikke markedsverdi. Åpne Regnskap eller Inntjening etter valget.')
    change('    pane.insertAdjacentHTML("beforeend",html);',
           '    pane.insertAdjacentHTML("beforeend",html);\n    if(index===1)eierTreBind(pane,a);')
    result = html[:start] + (SRC / "eiertre.js").read_text() + "\n" + s + html[end:]
    Environment().parse(result)
    return result


def plan(root):
    route, tpl = root / "skatt_routes.py", root / "templates/skatt.html"
    py, html = route.read_text(), tpl.read_text()
    if 'register_personanalyse(skatt_bp' not in py or 'register_eiertall(skatt_bp)' not in py:
        raise ValueError("Krever installert personanalyse og eiertall. Ingen endringer.")
    if not (root / "verdimodell.py").exists() or not (root / "eiertall.py").exists():
        raise ValueError("Mangler installert verdimodell. Ingen endringer.")
    if 'register_eiertre' not in py:
        py += IMPORT
    elif IMPORT.strip() not in py:
        raise ValueError("Delvis installert API. Ingen endringer.")
    files = {root / "eiertre.py": (SRC / "eiertre.py").read_bytes(),
             route: py.encode(), tpl: patch(html).encode()}
    for p, data in files.items():
        if p.suffix == ".py":
            compile(data, str(p), "exec")
    return files


def put(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(data)
    os.chmod(f.name, path.stat().st_mode & 0o777 if path.exists() else 0o600)
    os.replace(f.name, path)


def ctl(*args, check=True):
    return sp.run(["systemctl", "--user", *args, WEB], check=check)


def apply(root, files):
    ctl("is-active", "--quiet")
    old = {p: p.read_bytes() if p.exists() else None for p in files}
    if all(old[p] == files[p] for p in files):
        print("Eiertreet er allerede installert.")
        return
    state = Path.home() / ".local/state"
    state.mkdir(exist_ok=True, parents=True)
    backup = Path(tempfile.mkdtemp(prefix="eiertre-", dir=state))
    for p, data in old.items():
        if data is not None:
            (backup / p.name).write_bytes(data)
    print("Sikkerhetskopi:", backup, flush=True)
    if any((p.read_bytes() if p.exists() else None) != data for p, data in old.items()):
        raise RuntimeError("Filer endret siden kontroll. Avbrutt.")
    try:
        for p, data in files.items():
            put(p, data)
        sp.run([sys.executable, "-c", 'import skatt_routes; from flask import Flask; app=Flask("test"); app.register_blueprint(skatt_routes.skatt_bp); assert "/skatt/api/eiertre" in {r.rule for r in app.url_map.iter_rules()}'], cwd=root, check=True)
        ctl("restart")
        for _ in range(35):
            time.sleep(1)
            r = sp.run(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}",
                        "--max-time", "3", "-H", "Content-Type: application/json",
                        "-d", '{"org":"123456789","year":2025}',
                        "http://127.0.0.1:8800/skatt/api/eiertre"], capture_output=True)
            if r.stdout in (b"302", b"303", b"401", b"403"):
                break
        else:
            raise RuntimeError("Kunne ikke bekrefte tilgangskontrollen.")
        ctl("is-active", "--quiet")
    except BaseException:
        for p, data in old.items():
            if data is None:
                p.unlink(missing_ok=True)
            else:
                put(p, data)
        ctl("restart", check=False)
        raise
    print("Installert. Logg inn på /skatt, velg person og åpne Eierskap.")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    modes = p.add_mutually_exclusive_group(required=True)
    modes.add_argument("--check", action="store_true")
    modes.add_argument("--apply", action="store_true")
    args = p.parse_args()
    root = Path.cwd()
    files = plan(root)
    if args.check:
        print("Kontroll OK. Ingen filer eller tjenester endret.")
    else:
        apply(root, files)


if __name__ == "__main__":
    main()
