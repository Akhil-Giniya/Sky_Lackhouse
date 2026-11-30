#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:---user}"

if [[ "$MODE" == "--system" ]]; then
    DATA_DIR="${LAKEHOUSE_DATA_DIR:-/mnt/lakehouse}"
    DUCK_EXT_DIR="${DUCKDB_EXTENSION_DIR:-/var/cache/skyblock-duckdb}"
    ENV_FILE="/etc/skyblock-lakehouse.env"
    UNIT_DIR="/etc/systemd/system"

    if ! id -u skyblock >/dev/null 2>&1; then
        sudo useradd --system --create-home --home-dir /opt/skyblock --shell /usr/sbin/nologin skyblock
    fi
    sudo mkdir -p "$DATA_DIR" "$DUCK_EXT_DIR"
    sudo chown -R skyblock:skyblock "$DATA_DIR" "$DUCK_EXT_DIR"

    if [[ ! -f "$ENV_FILE" ]]; then
        sudo install -o root -g skyblock -m 0640 /dev/null "$ENV_FILE"
        printf 'LAKEHOUSE_DATA_DIR=%s\nDUCKDB_EXTENSION_DIR=%s\n# HYPIXEL_API_KEY=\n' \
            "$DATA_DIR" "$DUCK_EXT_DIR" | sudo tee "$ENV_FILE" >/dev/null
    fi

    # Preinstall and verify DuckDB SQLite extension in persistent writable cache
    sudo -u skyblock "$REPO_DIR/.venv/bin/python" -c "
import duckdb
con = duckdb.connect(':memory:')
con.execute(\"SET extension_directory='${DUCK_EXT_DIR}'\")
con.execute('INSTALL sqlite')
con.execute('LOAD sqlite')
con.close()
"
    # Run explicit schema migration before enabling collector
    sudo -u skyblock LAKEHOUSE_DATA_DIR="$DATA_DIR" DUCKDB_EXTENSION_DIR="$DUCK_EXT_DIR" \
        "$REPO_DIR/.venv/bin/python" "$REPO_DIR/scripts/db_init.py" --migrate

    sudo cp "$REPO_DIR/systemd/skyblock-collector.service" "$UNIT_DIR/"
    sudo cp "$REPO_DIR/systemd/skyblock-compact.service" "$UNIT_DIR/"
    sudo cp "$REPO_DIR/systemd/skyblock-compact.timer" "$UNIT_DIR/"
    sudo systemctl daemon-reload
    sudo systemctl enable --now skyblock-collector.service
    sudo systemctl enable --now skyblock-compact.timer
    echo "Provisioned skyblock user, $ENV_FILE, DuckDB extension, migrated DBs, and enabled system units"
else
    UNIT_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
    mkdir -p "$UNIT_DIR" "$REPO_DIR/data" "$REPO_DIR/.duckdb_extensions"
    if [[ ! -f "$REPO_DIR/.env" ]]; then
        printf 'LAKEHOUSE_DATA_DIR=%s/data\nDUCKDB_EXTENSION_DIR=%s/.duckdb_extensions\n' \
            "$REPO_DIR" "$REPO_DIR" > "$REPO_DIR/.env"
    fi
    "$REPO_DIR/.venv/bin/python" "$REPO_DIR/scripts/db_init.py" --migrate
    for unit in skyblock-collector.service skyblock-compact.service skyblock-compact.timer; do
        sed -e "s|/opt/skyblock/app|$REPO_DIR|g" \
            -e "s|/etc/skyblock-lakehouse.env|$REPO_DIR/.env|g" \
            -e "s|/mnt/lakehouse|$REPO_DIR/data|g" \
            -e "s|/var/cache/skyblock-duckdb|$REPO_DIR/.duckdb_extensions|g" \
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
