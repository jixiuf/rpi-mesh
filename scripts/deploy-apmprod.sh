#!/usr/bin/env bash
# Deploy rpi-mesh to apmprod: sync source, build release, install
# the dylibs into ~/.rpi/agent/extensions, then stop the running rpi
# processes — the user-owned "mesh-relay" tmux keepalive loop relaunches
# them against the freshly installed dylib.
#
# The SDK comes from crates.io; no local-path rewrite is needed.
set -euo pipefail

HOST="${1:-apmprod}"
KEEP="${KEEP:-0}"
SSH=(ssh -o BatchMode=yes -o ConnectTimeout=10 "$HOST")

if ! "${SSH[@]}" true 2>/dev/null; then
  echo "skip: cannot ssh to $HOST" >&2
  exit 0
fi

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REMOTE_HOME="$("${SSH[@]}" 'printf %s "$HOME"')"
REMOTE_SRC="$REMOTE_HOME/repos/rpi-mesh"

echo "==> syncing rpi-mesh source"
rsync -az --delete --exclude target --exclude .git --exclude .rpi \
  --exclude '.hub-pr' \
  "$HERE/" "$HOST:$REMOTE_SRC/"

echo "==> building release"
"${SSH[@]}" "cd $REMOTE_SRC && cargo build --release -p rpi-mesh"

echo "==> installing into ~/.rpi/agent/extensions"
# rm BEFORE cp: cp onto the existing file rewrites the SAME inode in place,
# so every running rpi with librpi_mesh.so mapped starts faulting in pages
# of the NEW file at OLD offsets — mixed-code execution, SIGSEGV storms
# (observed 11-25 + 11-27: the deploy killed every live rpi on this host,
# taking the whole mesh down until manual restart). rm+cp yields a fresh
# inode; live processes keep their coherent old mapping until restarted.
"${SSH[@]}" "rm -f ~/.rpi/agent/extensions/librpi_hub.so ~/.rpi/agent/extensions/librpi_wechat.so ~/.rpi/agent/extensions/librpi_mesh.so && cp $REMOTE_SRC/target/release/librpi_mesh.so ~/.rpi/agent/extensions/"

echo "==> restarting the relay via its keepalive loop (tmux: mesh-relay)"
# The user-owned tmux session "mesh-relay" runs
#   while true; do RPI_MESH_INSTANCE=relay rpi --session-dir ~/mesh-relay/sessions; sleep 5; done
# and relaunches rpi by itself: the deploy only stops the old processes
# (which still map the OLD dylib) and lets the loop bring up fresh ones
# against the newly installed file. pkill hits every rpi on the host on
# purpose, so guests restart onto the new dylib too.
"${SSH[@]}" "pkill -x rpi || true"
sleep 15
if "${SSH[@]}" "ss -tln | grep -q :8085"; then
  echo "OK: relay listening on :8085"
else
  echo "WARN: relay not listening yet — check tmux session mesh-relay" >&2
fi
