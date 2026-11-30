#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
UNIT_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"

mkdir -p "$UNIT_DIR"

for unit in skyblock-collector.service skyblock-compact.service skyblock-compact.timer; do
    sed "s|%h/Documents/Data/skyblock-lakehouse|$REPO_DIR|g" \
        "$REPO_DIR/systemd/$unit" > "$UNIT_DIR/$unit"
done

systemctl --user daemon-reload
systemctl --user enable --now skyblock-collector.service
systemctl --user enable --now skyblock-compact.timer

echo "Installed and enabled systemd user units in $UNIT_DIR"
systemctl --user status skyblock-collector.service --no-pager || true
systemctl --user list-timers skyblock-compact.timer --no-pager || true

