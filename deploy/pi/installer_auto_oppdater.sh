#!/usr/bin/env bash
# Installerer automatisk oppdatering av nettsiden fra grenen pi/produksjon.
# Kjør som vanlig bruker fra prosjektmappen:
#   bash deploy/pi/installer_auto_oppdater.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
root="$PWD"
[[ "$EUID" != 0 ]] || { echo "Kjør som vanlig bruker, ikke root."; exit 1; }
[[ -x "$root/.venv/bin/python" ]] || { echo "Fant ikke $root/.venv. Kjør fra prosjektmappen til nettsiden."; exit 1; }
gren=$(git rev-parse --abbrev-ref HEAD)
[[ "$gren" == "pi/produksjon" ]] || { echo "Prosjektmappen står på '$gren'. Bytt til pi/produksjon først."; exit 1; }
"$root/.venv/bin/python" -c "import pytest" 2>/dev/null || "$root/.venv/bin/python" -m pip install -q pytest

units="$HOME/.config/systemd/user"
mkdir -p "$units"
cat > "$units/prisanalyse-auto-oppdater.service" <<EOF
# prisanalyse-auto-oppdater v1
[Unit]
Description=Oppdater nettsiden fra GitHub (pi/produksjon)
After=network-online.target
[Service]
Type=oneshot
WorkingDirectory=$root
ExecStart=/usr/bin/python3 -u $root/deploy/pi/auto_oppdater.py
TimeoutStartSec=45min
Nice=10
EOF
cat > "$units/prisanalyse-auto-oppdater.timer" <<EOF
# prisanalyse-auto-oppdater v1
[Unit]
Description=Sjekk GitHub for ny kode hvert tiende minutt
[Timer]
OnBootSec=3min
OnUnitActiveSec=10min
Persistent=true
[Install]
WantedBy=timers.target
EOF
systemctl --user daemon-reload
echo "Tørrkjøring (endrer ingenting):"
/usr/bin/python3 -u "$root/deploy/pi/auto_oppdater.py" --tørrkjøring || true
systemctl --user enable --now prisanalyse-auto-oppdater.timer
loginctl show-user "$USER" -p Linger | grep -q yes || echo "Tips: kjør 'sudo loginctl enable-linger $USER' så timeren går også når du ikke er logget inn."
echo "Installert. Logg: journalctl --user -u prisanalyse-auto-oppdater -n 50 --no-pager"
