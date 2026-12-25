#!/usr/bin/env bash
# Install / update the KRX collector on the Oracle server (Ubuntu, user ubuntu).
#   bash ~/krx-etf-market-making/krx/deploy/setup_server.sh
# Does not touch the pair-short services.
set -euo pipefail

REPO_URL=https://github.com/elvinusong-del/krx-etf-market-making.git
DIR=/home/ubuntu/krx-etf-market-making
ENV_FILE=/etc/krx-collector.env

echo "== 1. uv"
command -v uv >/dev/null || curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"

echo "== 2. code"
if [ -d "$DIR/.git" ]; then git -C "$DIR" pull --ff-only; else git clone "$REPO_URL" "$DIR"; fi
cd "$DIR"

echo "== 3. packages + tests"
uv sync --frozen
uv run --frozen pytest tests/test_krx_collector.py -q

echo "== 4. credentials file ($ENV_FILE)"
if [ ! -f "$ENV_FILE" ]; then
  sudo install -m 600 -o root -g root /dev/null "$ENV_FILE"
  sudo tee "$ENV_FILE" >/dev/null <<'EOF'
# KIS Open API (real account). Fill in with: sudo nano /etc/krx-collector.env
KIS_APP_KEY=
KIS_APP_SECRET=
KIS_TOKEN_PATH=/home/ubuntu/.cache/krx-mm/kis_token.json
EOF
  echo "   created (empty). Fill in KIS_APP_KEY / KIS_APP_SECRET, then run this script again."
fi

echo "== 5. keep package upgrades from restarting the collector (needrestart)"
# 2026-12-25: a libc6 security upgrade made needrestart restart services on this server.
if [ -d /etc/needrestart/conf.d ]; then
  echo '$nrconf{override_rc}{qr(^krx-collector\.service$)} = 0;' \
    | sudo tee /etc/needrestart/conf.d/90-krx-collector.conf >/dev/null
  sudo perl -c /etc/needrestart/conf.d/90-krx-collector.conf
fi

echo "== 6. systemd"
sudo cp krx/deploy/krx-collector.service krx/deploy/krx-daily-snapshot.service \
        krx/deploy/krx-daily-snapshot.timer /etc/systemd/system/
sudo systemctl daemon-reload

if sudo grep -qE '^KIS_APP_KEY=.+' "$ENV_FILE" && sudo grep -qE '^KIS_APP_SECRET=.+' "$ENV_FILE"; then
  sudo systemctl enable --now krx-daily-snapshot.timer
  sudo systemctl enable krx-collector
  sudo systemctl restart krx-collector
  echo "   collector running: journalctl -u krx-collector -f"
else
  echo "   credentials empty: services installed but not started."
fi
