#!/usr/bin/env python3
"""Legg inn et nytt år fra Skatteetatens aksjeeierbok i shareholder_orgnr_import.

Tabellen får en kolonne `aar` (smallint). Rader som allerede ligger i tabellen
og mangler år, merkes med --eksisterende-aar (standard 2024). Deretter lastes
den nye filen inn med aar = --aar. Alt skjer i én transaksjon.

Bruk (fra prosjektmappen, DATABASE_URL hentes fra .env hvis den ikke er satt):

  # 1) Se hva som vil skje, uten å endre noe
  python scripts/import_aksjeeiebok_aar.py --csv "C:/Users/Rober/Downloads/aksjeeiebok_2025.csv" --aar 2025 --sjekk

  # 2) Kjør innlastingen
  python scripts/import_aksjeeiebok_aar.py --csv "C:/Users/Rober/Downloads/aksjeeiebok_2025.csv" --aar 2025

  # Laste samme år på nytt (sletter først radene for det året)
  python scripts/import_aksjeeiebok_aar.py --csv ... --aar 2025 --erstatt
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time
from pathlib import Path

import psycopg
from psycopg import sql

TABLE = "shareholder_orgnr_import"

# CSV-kolonne -> kandidatnavn i tabellen (samme kandidater som aksjonaer_routes.py bruker)
FIELD_CANDIDATES: dict[str, list[str]] = {
    "orgnr": ["orgnr"],
    "selskap": ["selskap", "company_name"],
    "aksjeklasse": ["aksjeklasse", "share_class"],
    "navn": ["shareholder_name"],
    "ident": ["shareholder_identifier", "fodselsaar_orgnr", "shareholder_birth_year_or_orgnr"],
    "poststed": ["postal_place", "postnr_sted", "postcode_place"],
    "landkode": ["country_code", "landkode"],
    "aksjer": ["shares_count", "shares_owned"],
    "aksjer_selskap": ["company_shares_count", "company_total_shares"],
}
CSV_FIELDS = list(FIELD_CANDIDATES)
EXPECTED_HEADER = [
    "Orgnr", "Selskap", "Aksjeklasse", "Navn aksjonær", "Fødselsår/orgnr",
    "Postnr/sted", "Landkode", "Antall aksjer", "Antall aksjer selskap",
]
NUMERIC_TYPES = ("smallint", "integer", "bigint", "numeric", "real", "double precision")


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--csv", required=True, help="Sti til aksjeeiebok_ÅÅÅÅ.csv")
    p.add_argument("--aar", type=int, required=True, help="Året filen gjelder (f.eks. 2025)")
    p.add_argument("--eksisterende-aar", type=int, default=2024,
                   help="År som settes på rader som allerede ligger i tabellen uten år (standard 2024)")
    p.add_argument("--snapshot-date", default=None,
                   help="Verdi for snapshot_date hvis kolonnen finnes (standard 31.12 i --aar)")
    p.add_argument("--database-url", default=None)
    p.add_argument("--erstatt", action="store_true", help="Slett eksisterende rader for --aar før innlasting")
    p.add_argument("--sjekk", action="store_true", help="Bare vis tabellstruktur og plan, endre ingenting")
    return p.parse_args()


def table_info(conn: psycopg.Connection) -> tuple[str, dict[str, dict]]:
    rows = conn.execute(
        """
        SELECT n.nspname, a.attname, format_type(a.atttypid, a.atttypmod),
               a.attnotnull, (ad.adbin IS NOT NULL) OR a.attidentity <> '' OR a.attgenerated <> ''
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
        WHERE c.relname = %s AND c.relkind IN ('r', 'p')
          AND a.attnum > 0 AND NOT a.attisdropped
          AND n.nspname NOT IN ('pg_catalog', 'information_schema')
        ORDER BY (n.nspname = 'public') DESC, n.nspname, a.attnum
        """,
        (TABLE,),
    ).fetchall()
    if not rows:
        raise SystemExit(f"Fant ikke tabellen {TABLE} i databasen.")
    schema = rows[0][0]
    cols = {
        r[1]: {"type": r[2], "notnull": r[3], "has_default": r[4]}
        for r in rows if r[0] == schema
    }
    return schema, cols


def unique_indexes(conn: psycopg.Connection, schema: str) -> list[tuple[str, list[str]]]:
    rows = conn.execute(
        """
        SELECT i.relname,
               array_agg(a.attname ORDER BY k.ord)::text[]
        FROM pg_index x
        JOIN pg_class t ON t.oid = x.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        JOIN pg_class i ON i.oid = x.indexrelid
        CROSS JOIN LATERAL unnest(x.indkey) WITH ORDINALITY AS k(attnum, ord)
        LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
        WHERE t.relname = %s AND n.nspname = %s AND x.indisunique
        GROUP BY i.relname
        """,
        (TABLE, schema),
    ).fetchall()
    return [(r[0], [c for c in r[1] if c]) for r in rows]


def check_header(csv_path: Path) -> None:
    with csv_path.open("r", encoding="utf-8-sig") as f:
        header = f.readline().rstrip("\r\n").split(";")
    if header != EXPECTED_HEADER:
        raise SystemExit(f"Uventet header i {csv_path.name}:\n  {header}\nForventet:\n  {EXPECTED_HEADER}")


def value_expr(src: str, col_type: str) -> sql.Composable:
    """Uttrykk som gjør om tekst fra staging-tabellen til kolonnens type."""
    s = sql.Identifier(src)
    if col_type.startswith(NUMERIC_TYPES):
        return sql.SQL("NULLIF(regexp_replace({s}, '[^0-9-]', '', 'g'), '')::{t}").format(
            s=s, t=sql.SQL(col_type))
    return sql.SQL("NULLIF(btrim({s}), '')::{t}").format(s=s, t=sql.SQL(col_type))


def main() -> None:
    args = parse_args()
    load_dotenv(Path.cwd() / ".env")
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
    db_url = args.database_url or os.getenv("SHAREHOLDER_DATABASE_URL") or os.getenv("DATABASE_URL")
    if not db_url:
        raise SystemExit("Mangler --database-url, SHAREHOLDER_DATABASE_URL eller DATABASE_URL (.env)")

    csv_path = Path(args.csv)
    if not csv_path.exists():
        raise SystemExit(f"Finner ikke {csv_path}")
    check_header(csv_path)
    if args.aar == args.eksisterende_aar:
        raise SystemExit("--aar og --eksisterende-aar kan ikke være like.")

    snapshot = dt.date.fromisoformat(args.snapshot_date) if args.snapshot_date else dt.date(args.aar, 12, 31)

    with psycopg.connect(db_url) as conn:
        schema, cols = table_info(conn)
        tref = sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(TABLE))

        mapping: dict[str, str] = {}
        for field, candidates in FIELD_CANDIDATES.items():
            hit = next((c for c in candidates if c in cols), None)
            if hit:
                mapping[field] = hit
        if "navn" not in mapping or "orgnr" not in mapping:
            raise SystemExit(f"Tabellen mangler orgnr/shareholder_name. Kolonner: {sorted(cols)}")

        handled = set(mapping.values()) | {"aar", "snapshot_date", "source_file"}
        blockers = [c for c, i in cols.items() if i["notnull"] and not i["has_default"] and c not in handled]

        has_aar = "aar" in cols
        uniques = unique_indexes(conn, schema)
        # En unik nøkkel er bare et problem hvis den består av kolonner vi fyller fra filen.
        # Løpenummer som id (med standardverdi/sekvens) får nye verdier og blokkerer ikke.
        bad_uniques = [
            (n, c) for n, c in uniques
            if "aar" not in c and "snapshot_date" not in c
            and not all(cols.get(col, {}).get("has_default") for col in c)
        ]

        counts = conn.execute(
            sql.SQL("SELECT {g}, COUNT(*) FROM {t} GROUP BY 1 ORDER BY 1").format(
                g=sql.SQL("aar") if has_aar else sql.SQL("NULL::smallint"), t=tref)
        ).fetchall()

        print(f"Tabell: {schema}.{TABLE}")
        for c, i in cols.items():
            print(f"  {c:32s} {i['type']:28s}{' NOT NULL' if i['notnull'] else ''}")
        print("Kolonnekobling CSV -> tabell:", ", ".join(f"{k}->{v}" for k, v in mapping.items()))
        print("Rader per år i dag:", ", ".join(f"{a if a is not None else 'uten år'}: {n:,}" for a, n in counts) or "ingen")
        if uniques:
            print("Unike indekser:", "; ".join(f"{n} ({', '.join(c)})" for n, c in uniques))
        print(f"Plan: {'legg til kolonne aar, ' if not has_aar else ''}"
              f"sett aar={args.eksisterende_aar} på rader uten år, last {csv_path.name} som aar={args.aar}"
              + (f", snapshot_date={snapshot}" if "snapshot_date" in cols else ""))

        problems = []
        if blockers:
            problems.append(f"Påkrevde kolonner uten verdi i CSV: {blockers}")
        if bad_uniques:
            problems.append("Unik indeks/primærnøkkel uten aar/snapshot_date vil stoppe et nytt år: "
                            + "; ".join(f"{n} ({', '.join(c)})" for n, c in bad_uniques))
        existing_target = next((n for a, n in counts if a == args.aar), 0)
        if existing_target and not args.erstatt:
            problems.append(f"Det finnes allerede {existing_target:,} rader for {args.aar}. Bruk --erstatt for å laste på nytt.")
        if problems:
            print("\nSTOPPER:\n  - " + "\n  - ".join(problems))
            sys.exit(1)
        if args.sjekk:
            print("\n--sjekk: ingen endringer gjort.")
            return

        t0 = time.time()
        with conn.transaction():
            cur = conn.cursor()
            if not has_aar:
                cur.execute(sql.SQL("ALTER TABLE {t} ADD COLUMN aar smallint").format(t=tref))
            cur.execute(sql.SQL("UPDATE {t} SET aar = %s WHERE aar IS NULL").format(t=tref), (args.eksisterende_aar,))
            print(f"Merket {cur.rowcount:,} eksisterende rader som {args.eksisterende_aar}")
            if args.erstatt:
                cur.execute(sql.SQL("DELETE FROM {t} WHERE aar = %s").format(t=tref), (args.aar,))
                print(f"Slettet {cur.rowcount:,} rader for {args.aar}")

            cur.execute(
                "CREATE TEMP TABLE aksjeeiebok_stage ("
                + ", ".join(f"{f} text" for f in CSV_FIELDS)
                + ") ON COMMIT DROP"
            )
            # QUOTE settes til et tegn som ikke finnes i filen: Skatteetatens fil har
            # ubalanserte anførselstegn i enkelte utenlandske navn/adresser.
            copy_sql = ("COPY aksjeeiebok_stage FROM STDIN "
                        "WITH (FORMAT csv, DELIMITER ';', HEADER true, QUOTE E'\\x01', ENCODING 'UTF8')")
            with csv_path.open("rb") as f, cur.copy(copy_sql) as copy:
                first = f.read(3)
                if first != b"\xef\xbb\xbf":
                    copy.write(first)
                while chunk := f.read(8 * 1024 * 1024):
                    copy.write(chunk)
            staged = cur.execute("SELECT COUNT(*) FROM aksjeeiebok_stage").fetchone()[0]
            print(f"Lest {staged:,} rader fra fil ({time.time() - t0:.0f}s)")

            target_cols = [sql.Identifier("aar")]
            exprs: list[sql.Composable] = [sql.Literal(args.aar)]
            for field, col in mapping.items():
                target_cols.append(sql.Identifier(col))
                exprs.append(value_expr(field, cols[col]["type"]))
            if "snapshot_date" in cols:
                target_cols.append(sql.Identifier("snapshot_date"))
                exprs.append(sql.SQL("{}::{}").format(sql.Literal(snapshot), sql.SQL(cols["snapshot_date"]["type"])))
            if "source_file" in cols:
                target_cols.append(sql.Identifier("source_file"))
                exprs.append(sql.Literal(csv_path.name))

            cur.execute(
                sql.SQL("INSERT INTO {t} ({cols}) SELECT {exprs} FROM aksjeeiebok_stage "
                        "WHERE NULLIF(btrim(orgnr), '') IS NOT NULL AND NULLIF(btrim(navn), '') IS NOT NULL").format(
                    t=tref, cols=sql.SQL(", ").join(target_cols), exprs=sql.SQL(", ").join(exprs))
            )
            print(f"La inn {cur.rowcount:,} rader for {args.aar} ({time.time() - t0:.0f}s)")

            name_col = sql.Identifier(mapping["navn"])
            org_col = sql.Identifier(mapping["orgnr"])
            for idx_name, idx_cols in [
                ("idx_shareholder_orgnr_import_aar", sql.SQL("aar")),
                ("idx_shareholder_orgnr_import_orgnr_aar", sql.SQL("{}, aar").format(org_col)),
                ("idx_shareholder_orgnr_import_navn_aar", sql.SQL("{}, aar").format(name_col)),
            ]:
                cur.execute(sql.SQL("CREATE INDEX IF NOT EXISTS {i} ON {t} ({c})").format(
                    i=sql.Identifier(idx_name), t=tref, c=idx_cols))
            print(f"Indekser klare ({time.time() - t0:.0f}s)")

        conn.execute(sql.SQL("ANALYZE {t}").format(t=tref))
        for a, n in conn.execute(sql.SQL("SELECT aar, COUNT(*) FROM {t} GROUP BY 1 ORDER BY 1").format(t=tref)):
            print(f"  {a}: {n:,} rader")
        print(f"Ferdig på {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
