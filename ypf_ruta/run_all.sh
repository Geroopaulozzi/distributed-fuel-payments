#!/usr/bin/env bash

CONFIG="config"

echo "Levantando todo el sistema..."

########################################
#              SHARDS
########################################

# Región A: Shards 1, 2, 3
gnome-terminal --title="Shard 1 (A)" -- bash -c \
"echo Levantando Shard 1; cargo run -p ypf_shard -- 1; exec bash"

gnome-terminal --title="Shard 2 (A)" -- bash -c \
"echo Levantando Shard 2; cargo run -p ypf_shard -- 2; exec bash"

gnome-terminal --title="Shard 3 (A)" -- bash -c \
"echo Levantando Shard 3; cargo run -p ypf_shard -- 3; exec bash"

sleep 1

########################################
#           ESTACIONES
########################################

gnome-terminal --title="Estaciones A" -- bash -c \
"echo Levantando Estaciones A; cargo run -p ypf_estacion -- $CONFIG/estaciones_A.json; exec bash"

gnome-terminal --title="Estaciones B" -- bash -c \
"echo Levantando Estaciones B; cargo run -p ypf_estacion -- $CONFIG/estaciones_B.json; exec bash"

sleep 1

########################################
#                ADMIN
########################################

gnome-terminal --title="Admin" -- bash -c \
"echo Levantando Admin; cargo run -p ypf_admin -- $CONFIG/admin.json; exec bash"

sleep 1

########################################
#              CLIENTES
########################################

gnome-terminal --title="Cliente 1" -- bash -c \
"echo Levantando Cliente 1; cargo run -p cliente -- $CONFIG/cliente_1.json; exec bash"

# Cliente 2
# gnome-terminal --title="Cliente 2" -- bash -c \
# "echo Levantando Cliente 2; cargo run -p cliente -- $CONFIG/cliente_2.json; exec bash"

echo "Todo levantado correctamente"
