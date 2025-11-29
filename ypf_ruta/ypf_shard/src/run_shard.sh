#!/usr/bin/env bash
set -e

# Ir al root del workspace (ypf_ruta), sin importar desde dónde ejecute el script
cd "$(dirname "$0")/../.."

# Compilar el binario del shard
cargo build -p ypf_shard

BIN=target/debug/ypf_shard

gnome-terminal -- bash -c "$BIN 1; echo 'Shard 1 terminado'; read -n 1"
gnome-terminal -- bash -c "$BIN 2; echo 'Shard 2 terminado'; read -n 1"
gnome-terminal -- bash -c "$BIN 3; echo 'Shard 3 terminado'; read -n 1"