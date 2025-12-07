#!/usr/bin/env bash
set -e
cd "$(dirname "$0")/../.."

cargo build -p ypf_shard
BIN=target/debug/ypf_shard

# Cluster A (1,2,3) a la izquierda
for ID in 1 2 3; do
  gnome-terminal \
    --title="Cluster A - Shard $ID" \
    --geometry=80x24+0+0 \
    -- bash -c "$BIN $ID; echo 'Shard $ID terminado'; read -n 1"
done

sleep 1

# Cluster B (4,5,6) a la derecha
for ID in 4 5 6; do
  gnome-terminal \
    --title="Cluster B - Shard $ID" \
    --geometry=80x24+600+0 \
    -- bash -c "$BIN $ID; echo 'Shard $ID terminado'; read -n 1"
done

echo "[run] Clusters levantados."
