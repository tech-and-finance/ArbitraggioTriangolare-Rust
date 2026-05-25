#!/usr/bin/env bash
# Deploy ArbitraggioTriangolare-Rust to a Linux host (EC2 typical).
#
# Pre-req:
#  1. Cross-compile artefact already built. From Linux/WSL:
#     `cargo build --release` (host == target)
#     OR from Windows: `cargo build --release --target x86_64-unknown-linux-gnu`
#     (requires `cross` crate or cargo-zigbuild).
#  2. SSH access via key configured in ~/.ssh/config or directly.
#  3. EC2 host has `ubuntu` user with sudo.
#
# Usage:
#   ./deploy.sh ubuntu@13.231.150.56
#   ./deploy.sh ubuntu@my-host -i ~/.ssh/key.pem
#
# WARNING: this deploys to PRODUCTION. Always test in DRY_RUN first.
# `auto_trade_enabled = false` is the default in config.example.toml.

set -euo pipefail

HOST="${1:?Usage: $0 user@host [ssh-options]}"
shift || true
SSH_OPTS="$*"

TARGET_DIR="/home/ubuntu/arbitraggio-rust"
BINARY_LOCAL_LINUX="target/x86_64-unknown-linux-gnu/release/arbitraggio-triangolare-rust"
BINARY_LOCAL_NATIVE="target/release/arbitraggio-triangolare-rust"

# Pick whichever binary exists (Linux build vs native Linux/WSL build).
if [ -f "$BINARY_LOCAL_LINUX" ]; then
    BINARY="$BINARY_LOCAL_LINUX"
elif [ -f "$BINARY_LOCAL_NATIVE" ]; then
    BINARY="$BINARY_LOCAL_NATIVE"
else
    echo "ERROR: no release binary found. Run 'cargo build --release' first."
    echo "  Expected one of:"
    echo "    $BINARY_LOCAL_LINUX  (cross-compile from Windows)"
    echo "    $BINARY_LOCAL_NATIVE (native Linux/WSL build)"
    exit 1
fi

echo "=== Deploying $BINARY to $HOST ==="
echo

echo "[1] mkdir target dir"
ssh $SSH_OPTS "$HOST" "mkdir -p $TARGET_DIR/tests/fixtures"

echo "[2] copy binary"
scp $SSH_OPTS "$BINARY" "$HOST:$TARGET_DIR/arbitraggio-triangolare"
ssh $SSH_OPTS "$HOST" "chmod +x $TARGET_DIR/arbitraggio-triangolare"

echo "[3] copy config (only if .env doesn't exist on remote — never overwrite secrets)"
scp $SSH_OPTS config.example.toml "$HOST:$TARGET_DIR/config.toml.example"
ssh $SSH_OPTS "$HOST" "[ -f $TARGET_DIR/config.toml ] || cp $TARGET_DIR/config.toml.example $TARGET_DIR/config.toml"

echo "[4] copy fixture (for offline-bootstrap fallback)"
scp $SSH_OPTS tests/fixtures/exchange_info_2026-05-09.json "$HOST:$TARGET_DIR/tests/fixtures/" 2>/dev/null || true

echo "[5] systemd unit + tuning script"
scp $SSH_OPTS deploy/arbitraggio.service "$HOST:/tmp/arbitraggio.service"
scp $SSH_OPTS deploy/kernel-tuning.sh "$HOST:/tmp/kernel-tuning.sh"
ssh $SSH_OPTS "$HOST" "chmod +x /tmp/kernel-tuning.sh"

echo "[6] install systemd unit"
ssh $SSH_OPTS "$HOST" "sudo mv /tmp/arbitraggio.service /etc/systemd/system/arbitraggio.service && sudo systemctl daemon-reload"

echo "[7] apply kernel tuning (effective until reboot — replicate to /etc/sysctl.d/99-arb.conf for persistence)"
ssh $SSH_OPTS "$HOST" "sudo bash /tmp/kernel-tuning.sh"

echo "[8] check .env exists and has required keys"
ssh $SSH_OPTS "$HOST" "
    if [ ! -f $TARGET_DIR/.env ]; then
        echo 'WARNING: $TARGET_DIR/.env missing — auto_trade will fail.'
        echo 'Create with:'
        echo '  BINANCE_API_KEY=...'
        echo '  BINANCE_SECRET_KEY=...'
        echo '  TELEGRAM_BOT_TOKEN=...    # optional'
        echo '  TELEGRAM_CHAT_ID=...      # optional'
        echo '  RUST_LOG=info,arbitraggio_triangolare_rust=debug'
        exit 0
    fi
    echo '.env present'
"

echo "[9] (re)start service"
ssh $SSH_OPTS "$HOST" "sudo systemctl enable arbitraggio.service && sudo systemctl restart arbitraggio.service"
sleep 2

echo "[10] status"
ssh $SSH_OPTS "$HOST" "sudo systemctl status arbitraggio.service --no-pager | head -20"

echo
echo "=== DEPLOYED ==="
echo "Tail logs:   ssh $HOST 'sudo journalctl -u arbitraggio.service -f'"
echo "Stop bot:    ssh $HOST 'sudo systemctl stop arbitraggio.service'"
echo "Restart:     ssh $HOST 'sudo systemctl restart arbitraggio.service'"
