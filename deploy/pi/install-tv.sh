#!/usr/bin/env bash
# Nattlig oppdatering av prisanalyse.no/tv. Kjør som samme bruker som nettsiden,
# uten sudo, fra mappen nettsiden kjører fra:
#   bash deploy/pi/install-tv.sh
# Spør etter TMDB-nøkkelen første gang. Den lagres bare lokalt på Pi-en.
set -euo pipefail
umask 077
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
[[ "$EUID" != 0 ]] || { echo "Kjør uten sudo"; exit 1; }
data="$root/data/tv_privat"
units="$HOME/.config/systemd/user"
mkdir -p "$data" "$units"
if [[ ! -s "$data/nokkel.txt" ]]; then
  read -rsp "Lim inn TMDB-nøkkel (vises ikke): " nokkel; echo
  [[ -n "$nokkel" ]] || { echo "Ingen nøkkel oppgitt"; exit 1; }
  printf '%s\n' "$nokkel" > "$data/nokkel.txt"
fi
cd "$root"
echo "Dekning hos TMDB:"
if ! python3 -m scripts.tv_serier tjenester; then
  echo "Oppslaget feilet. Er nøkkelen feil, slett $data/nokkel.txt og kjør på nytt."
  exit 1
fi
cat > "$units/tv-serier.service" <<EOF
[Unit]
Description=Oppdater nye serier på prisanalyse.no/tv
[Service]
Type=oneshot
WorkingDirectory=$root
ExecStart=/usr/bin/env python3 -m scripts.tv_serier
Environment=PYTHONUNBUFFERED=1
UMask=0077
Nice=10
TimeoutStartSec=2h
NoNewPrivileges=yes
EOF
cat > "$units/tv-serier.timer" <<EOF
[Unit]
Description=Nye serier hver natt
[Timer]
OnCalendar=*-*-* 05:20:00
Persistent=true
RandomizedDelaySec=300
[Install]
WantedBy=timers.target
EOF
systemctl --user daemon-reload
systemctl --user enable --now tv-serier.timer
systemctl --user start --no-block tv-serier.service
echo "Første henting er i gang. Følg den med: journalctl --user -u tv-serier.service -f"
if [[ "$(loginctl show-user "$USER" -p Linger --value 2>/dev/null)" != yes ]]; then
  echo "Obs: timeren går bare mens du er innlogget. Slå på med: sudo loginctl enable-linger $USER"
fi
