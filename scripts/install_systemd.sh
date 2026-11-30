#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:---user}"

if [[ "$MODE" == "--system" ]]; then
    UNIT_DIR="/etc/systemd/system"
    sudo cp "$REPO_DIR/systemd/skyblock-collector.service" "$UNIT_DIR/"
    sudo cp "$REPO_DIR/systemd/skyblock-compact.service" "$UNIT_DIR/"
    sudo cp "$REPO_DIR/systemd/skyblock-compact.timer" "$UNIT_DIR/"
    sudo systemctl daemon-reload
    sudo systemctl enable --now skyblock-collector.service
    sudo systemctl enable --now skyblock-compact.timer
    echo "Installed system systemd units in $UNIT_DIR"
else
    UNIT_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
    mkdir -p "$UNIT_DIR"
    for unit in skyblock-collector.service skyblock-compact.service skyblock-compact.timer; do
        sed -e "s|/opt/skyblock/app|$REPO_DIR|g" \
            -e "s|/etc/skyblock-lakehouse.env|$REPO_DIR/.env|g" \
            -e "s|/mnt/lakehouse|$REPO_DIR/data|g" \
            -e "/^User=/d" \
            -e "/^Group=/d" \
            -e "/^ProtectHome=/d" \
            -e "/^ProtectSystem=/d" \
            -e "/^ReadWritePaths=/d" \
            -e "s|WantedBy=multi-user.target|WantedBy=default.target|g" \
            "$REPO_DIR/systemd/$unit" > "$UNIT_DIR/$unit"
    done
    systemctl --user daemon-reload
    systemctl --user enable --now skyblock-collector.service
    systemctl --user enable --now skyblock-compact.timer
    echo "Installed user systemd units in $UNIT_DIR"
fi
