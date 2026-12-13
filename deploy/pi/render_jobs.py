"""Forbered åtte Render-jobber som systemd-brukertimere på Raspberry Pi.

Fra oppdatert prisanalyse-katalog, som vanlig bruker, uten sudo:
  python3 deploy/pi/render_jobs.py
  python3 -m venv .venv-render
  .venv-render/bin/python -m pip install -r requirements.txt
  .venv-render/bin/python deploy/pi/render_jobs.py --prepare

Første kommando viser planen uten å endre noe. --prepare lager lokale
miljøfiler og inaktive timere. Fyll inn nødvendige verdier per jobb i
~/.config/prisanalyse-jobs/<navn>.env uten å dele dem. Kontroller også
standardverdiene mot Render. Bruk samme bruker som har lokal AWS-tilgang.
Kontroller at loginctl show-user "$USER" -p Linger viser yes for døgnkontinuerlig
drift (sudo loginctl enable-linger "$USER" ved behov).

Start med oppdater-fylke-snapshot. Velg et tidspunkt utenfor Render-kjøring.
  navn=oppdater-fylke-snapshot
  systemctl --user start "prisanalyse-$navn.service"
  journalctl --user -u "prisanalyse-$navn.service" -n 30
Testen kjører jobben på ordentlig. Kontroller resultatet i mottakersystemet.
Unngå doble e-poster og varsler. Etter vellykket test, sett kun den tilsvarende
Render-jobben på pause før du aktiverer timeren:
  systemctl --user enable --now "prisanalyse-$navn.timer"
  systemctl --user list-timers 'prisanalyse-*'
Tilbakerulling: disable --now i stedet for enable --now, kontroller at tjenesten
er ferdig og gjenoppta jobben i Render. Oppdater kode kontrollert med git pull
--ff-only. Kjør --prepare igjen ved endret katalog eller Python-miljø.
"""
import argparse
import os
from pathlib import Path
import subprocess
import sys

JOBS = {
    "global-oil-flow-refresh": ("*-*-* 00/3:17:00 UTC", "-m scripts.oil_flow_collector", "AWS_ACCESS_KEY_ID= AWS_SECRET_ACCESS_KEY= AWS_REGION=eu-north-1 S3_BUCKET_NAME=prisanalyse-data OIL_TRACKER_S3_PREFIX=oil-tanker-data"),
    "weather-station-metrics-refresh": ("*-*-* 00/3:00:00 UTC", "-m scripts.refresh_station_metrics", "FROST_CLIENT_ID= AWS_ACCESS_KEY_ID= AWS_SECRET_ACCESS_KEY= AWS_REGION=eu-north-1 S3_BUCKET_NAME= WEATHER_STATION_METRICS_S3_KEY=weather-station-metrics/cache.parquet WEATHER_STATION_METRICS_LIMIT=0 WEATHER_STATION_METRICS_TTL_SECONDS=10800"),
    "media-arkiv-robert-naess": ("*-*-* 00/6:00:00 UTC", "-m scripts.oppdater_media_arkiv", "AWS_ACCESS_KEY_ID= AWS_SECRET_ACCESS_KEY= AWS_REGION=eu-north-1 S3_BUCKET_NAME= ANTHROPIC_API_KEY= X_BEARER_TOKEN= YOUTUBE_API_KEY="),
    "media-digest-robert-naess": ("Mon *-*-* 06:00:00 UTC", "-m scripts.media_digest", "AWS_ACCESS_KEY_ID= AWS_SECRET_ACCESS_KEY= AWS_REGION=eu-north-1 S3_BUCKET_NAME= SMTP_HOST= SMTP_PORT=587 SMTP_USER= SMTP_PASSWORD= MEDIA_DIGEST_TO= MEDIA_DIGEST_FROM="),
    "bil-daglig-aggregat": ("*-*-* 04:00:00 UTC", "-m scripts.bygg_daglig_aggregat", "AWS_ACCESS_KEY_ID= AWS_SECRET_ACCESS_KEY= AWS_REGION=eu-north-1 S3_BUCKET_NAME="),
    "oppdater-fylke-snapshot": ("Mon *-*-* 03:30:00 UTC", "scripts/trigg_fylke_oppdatering.py", "FYLKE_OPPDATER_URL=https://prisanalyse.no/regnskap/api/fylke/oppdater"),

    "vaer-treffsikkerhet": ("*-*-* *:20:00 UTC", "-m scripts.weather_scoreboard_run", "GOOGLE_WEATHER_API_KEY= FROST_CLIENT_ID= FROST_CLIENT_SECRET= AWS_ACCESS_KEY_ID= AWS_SECRET_ACCESS_KEY= AWS_REGION=eu-north-1 S3_BUCKET_NAME= WEATHER_SCOREBOARD_S3_PREFIX=weather-scoreboard EE_PROJECT= EE_USER_CREDENTIALS="),
    "newsweb-monitor-klokke": ("*-*-* 05..18:00:00 UTC", "scripts/trigg_newsweb_monitor.py", "NEWSWEB_GITHUB_TOKEN="),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--prepare", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    python = Path(sys.executable).absolute()
    for name, (calendar, command, settings) in JOBS.items():
        script = root / (command[3:].replace(".", "/") + ".py" if command.startswith("-m ") else command)
        compile(script.read_bytes(), str(script), "exec")
        print(name, calendar, "OK")
    if not args.prepare:
        print("Ingen endringer. Se --help for installasjon og testing.")
        return
    if os.getuid() == 0 or sys.prefix == sys.base_prefix:
        parser.error("Bruk vanlig bruker og virtuelt Python-miljø.")
    config = Path.home() / ".config/prisanalyse-jobs"
    units = Path.home() / ".config/systemd/user"
    for path in (config, python, root):
        if any(c in str(path) for c in ' %$"\\\n'):
            parser.error("Bruk en enkel katalogsti uten spesialtegn.")
    os.umask(0o077)
    config.mkdir(parents=True, exist_ok=True)
    units.mkdir(parents=True, exist_ok=True)
    for name, (calendar, command, settings) in JOBS.items():
        env = config / (name + ".env")
        if not env.exists():
            with env.open("x") as stream:
                for item in settings.split():
                    print(("# " if item.endswith("=") else "") + item, file=stream)
        base = "prisanalyse-" + name
        (units / (base + ".service")).write_text(f"""[Unit]
Description=Prisanalyse {name}
[Service]
Type=oneshot
WorkingDirectory={root}
EnvironmentFile={env}
Environment=TZ=UTC
ExecStart={python} {command}
TimeoutStartSec=2h
Nice=10
""")
        (units / (base + ".timer")).write_text(f"""[Unit]
Description=Prisanalyse {name} UTC
[Timer]
OnCalendar={calendar}
AccuracySec=1s
Persistent=false
[Install]
WantedBy=timers.target
""")
    subprocess.run(["systemctl", "--user", "daemon-reload"], check=True)
    print("Ingen nye timere aktivert. Fjern # foran variabler du fyller ut i", config)


if __name__ == "__main__":
    main()
