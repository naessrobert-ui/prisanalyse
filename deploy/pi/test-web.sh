#!/usr/bin/env bash
# Lokal test, uten produksjonsnøkler, automatisk oppstart eller endringer i DNS.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
root="$PWD"
unit=prisanalyse-pi-test.service
state="$HOME/.local/state/prisanalyse-pi-test"
[[ "$root" == "$HOME/projects/prisanalyse-pi-test" && "$EUID" != 0 ]] || { echo "Bruk ~/projects/prisanalyse-pi-test som vanlig bruker"; exit 1; }
mkdir -p "$state/home" "$HOME/.config/systemd/user"
file="$HOME/.config/systemd/user/$unit"
[[ ! -e "$file" ]] || grep -qx '# prisanalyse-pi-test v1' "$file" || exit 1
if systemctl --user is-active --quiet "$unit"; then
  echo "Testen kjører allerede. Stopp den først med systemctl --user stop $unit"
  exit 1
fi
python3 - <<'PY'
import socket
for port in (8800,8502):
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        s.bind(('127.0.0.1',port))
print("Port 8800 og 8502 er ledige")
PY
[[ ! -e .env ]] || { echo "Uventet .env i testmappen"; exit 1; }
python3 -m venv .venv
py="$root/.venv/bin/python"
echo "Installerer avhengigheter. Dette kan ta flere minutter."
piptest() {
  PIP_CONFIG_FILE=/dev/null "$py" -m pip --isolated install --disable-pip-version-check --prefer-binary --index-url https://pypi.org/simple "$@" >> "$state/install.log" 2>&1 || {
    grep -Ei 'ERROR:|depends on|No matching distribution|fatal error:' "$state/install.log" | tail -15 || true
    echo "Installasjonen stoppet. Se $state/install.log"
    exit 1
  }
}
: > "$state/install.log"
piptest --upgrade pip
piptest -r requirements.txt
"$py" -m pip check
if [[ ! -s "$state/test.env" ]]; then
  "$py" - <<'PY' > "$state/test.env"
import secrets
for key in ("SITE_ACCESS_CODE","FLASK_SECRET_KEY"):
    print(key+"="+secrets.token_hex(32))
PY
fi
cat > "$file" <<EOF
# prisanalyse-pi-test v1
[Unit]
Description=Prisanalyse lokal test
[Service]
WorkingDirectory=$root
EnvironmentFile=$state/test.env
Environment=HOME=$state/home PATH=$root/.venv/bin:/usr/bin:/bin AWS_EC2_METADATA_DISABLED=true AWS_DEFAULT_REGION=eu-north-1 SITE_BASE_URL=http://127.0.0.1:8800 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONUNBUFFERED=1
UnsetEnvironment=DATABASE_URL AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE AWS_CONFIG_FILE AWS_SHARED_CREDENTIALS_FILE RDS_HOST RDS_USER
ExecStart=$root/.venv/bin/python -m uvicorn asgi:app --host 127.0.0.1 --port 8800 --no-proxy-headers
UMask=0077
Nice=10
MemoryMax=2G
NoNewPrivileges=yes
RuntimeMaxSec=2h
EOF
systemctl --user daemon-reload
systemctl --user start "$unit"
for i in {1..90}; do
  if curl -fsS --max-time 4 -o /dev/null http://127.0.0.1:8800/login 2>/dev/null; then
    for route in /login /; do
      curl -sS --max-time 15 -o /dev/null -w "$route HTTP %{http_code}\\n" "http://127.0.0.1:8800$route"
    done
    echo "Lokal test startet. Automatisk stopp etter to timer."
    exit 0
  fi
  systemctl --user is-active --quiet "$unit" || break
  sleep 2
done
echo "Oppstart ikke bekreftet."
journalctl --user -u "$unit" -n 60 --no-pager -o cat | grep -E '^(ModuleNotFoundError|ImportError|RuntimeError|ValueError|TypeError|KeyError|OSError|SyntaxError):' | tail -5 || true
exit 1
