#!/usr/bin/env bash

cd "$(dirname "$0")"

echo "Levantando sistema..."

########################################
#             ESTACIONES
########################################

gnome-terminal --title="Estación 1" -- bash -c \
"echo Estación 1; cargo run -p ypf_estacion -- 1; exec bash"

gnome-terminal --title="Estación 2" -- bash -c \
"echo Estación 2; cargo run -p ypf_estacion -- 2; exec bash"

gnome-terminal --title="Estación 3" -- bash -c \
"echo Estación 3; cargo run -p ypf_estacion -- 3; exec bash"

gnome-terminal --title="Estación 4" -- bash -c \
"echo Estación 4; cargo run -p ypf_estacion -- 4; exec bash"

sleep 1

########################################
#                ADMIN
########################################

gnome-terminal --title="Admin" -- bash -c \
"echo Admin; cargo run -p ypf_admin; exec bash"

sleep 1

########################################
#              CLIENTES
########################################

gnome-terminal --title="Cliente 1" -- bash -c \
"echo Cliente 1; cargo run -p cliente -- config/cliente_1.json; exec bash"

# gnome-terminal --title="Cliente 2" -- bash -c \
# \"echo Cliente 2; cargo run -p cliente -- config/cliente_2.json; exec bash\"

echo "Todo levantado."
