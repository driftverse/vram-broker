#!/usr/bin/env bash
# One-command install of vram-broker as a systemd --user service. Safe to re-run.
#   ./install.sh                 install and start
#   ./install.sh --uninstall     stop and remove the service (state in ~/.config/vram-broker is kept)
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UNIT_DIR="$HOME/.config/systemd/user"
BIN_DIR="$HOME/.local/bin"
PORT="${GPU_MANAGER_PORT:-3017}"
ROUTER_PORT="${GPU_ROUTER_PORT:-11433}"   # not 11434, so an existing Ollama is never displaced

if [[ "${1:-}" == "--uninstall" ]]; then
  systemctl --user disable --now vram-broker.service 2>/dev/null || true
  rm -f "$UNIT_DIR/vram-broker.service" "$BIN_DIR/vram-broker"
  systemctl --user daemon-reload
  echo "Removed. Your settings are still in ~/.config/vram-broker."
  exit 0
fi

NODE="$(command -v node || true)"
[[ -n "$NODE" ]] || { echo "Node.js 22+ is required (https://nodejs.org)."; exit 1; }
(( $("$NODE" -p 'process.versions.node.split(".")[0]') >= 22 )) || { echo "Node 22+ required, found $("$NODE" -v)."; exit 1; }
command -v nvidia-smi >/dev/null || echo "Warning: nvidia-smi not found. The broker will start but cannot see your GPU."
command -v systemctl >/dev/null || { echo "systemd not found. Run it manually instead: node $DIR/src/main.mjs"; exit 1; }
if (echo > "/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then echo "Port $PORT is already in use. Set GPU_MANAGER_PORT=<free port> and re-run."; exit 1; fi

mkdir -p "$UNIT_DIR" "$BIN_DIR" "$HOME/.config/vram-broker"
cat > "$UNIT_DIR/vram-broker.service" <<UNIT
[Unit]
Description=vram-broker: share one GPU between jobs and local models (loopback only)
After=network.target

[Service]
Type=simple
WorkingDirectory=$DIR
ExecStart=$NODE $DIR/src/main.mjs
Environment=NODE_ENV=production
Environment=GPU_MANAGER_PORT=$PORT
Environment=GPU_ROUTER_PORT=$ROUTER_PORT
Restart=on-failure
RestartSec=5
NoNewPrivileges=true
PrivateTmp=true
UMask=0077

[Install]
WantedBy=default.target
UNIT
ln -sf "$DIR/bin/vram-broker.mjs" "$BIN_DIR/vram-broker"
systemctl --user daemon-reload
systemctl --user enable --now vram-broker.service

for _ in $(seq 1 20); do
  curl -fsS "http://127.0.0.1:$PORT/api/status" >/dev/null 2>&1 && { OK=1; break; }; sleep 0.5
done
if [[ "${OK:-}" == 1 ]]; then
  echo "vram-broker is running: http://127.0.0.1:$PORT"
  echo "Try:  vram-broker add-job myjob 2000 && vram-broker run myjob -- nvidia-smi"
  [[ ":$PATH:" == *":$BIN_DIR:"* ]] || echo "Note: add $BIN_DIR to your PATH to use the 'vram-broker' command."
else
  echo "Service did not answer. Check: journalctl --user -u vram-broker -n 50"; exit 1
fi
