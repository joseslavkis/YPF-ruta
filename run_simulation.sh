#!/bin/bash

set -e
set -m

cleanup() {
    echo -e "\n[SCRIPT] Recibida señal de salida. Limpiando todos los procesos..."

    pkill -f "target/release/central_server" || true
    pkill -f "target/release/regional_coord" || true
    pkill -f "target/release/station" || true
    pkill -f "target/release/admin" || true
    pkill -f "target/release/vehicle_simulator" || true

    pkill -f "cargo run --release" || true

    echo "[SCRIPT] Simulación detenida."
}
trap cleanup EXIT

echo "[SCRIPT] Compilando el proyecto en modo release (optimizado)..."
cargo build --release


echo "[SCRIPT] Lanzando Clúster del Servidor Central (IDs 1, 2, 3)..."
cargo run --release --bin central_server 1 &
sleep 1
cargo run --release --bin central_server 2 &
sleep 1
cargo run --release --bin central_server 3 &
CENTRAL_PID=$!
sleep 1

echo "[SCRIPT] Lanzando Región 1..."
cargo run --release --bin regional_coord 11 config_jsons/subserver_region1.json &
sleep 1
cargo run --release --bin regional_coord 12 config_jsons/subserver_region1.json &
sleep 1
cargo run --release --bin regional_coord 13 config_jsons/subserver_region1.json &
sleep 1
cargo run --release --bin station 101 config_jsons/station_region1.json &
sleep 1

echo "[SCRIPT] Lanzando Región 2..."
cargo run --release --bin regional_coord 21 config_jsons/subserver_region2.json &
sleep 1
cargo run --release --bin regional_coord 22 config_jsons/subserver_region2.json &
sleep 1
cargo run --release --bin regional_coord 23 config_jsons/subserver_region2.json &
sleep 1
cargo run --release --bin station 102 config_jsons/station_region2.json &
sleep 1

echo "[SCRIPT] Lanzando Región 3..."
cargo run --release --bin regional_coord 31 config_jsons/subserver_region3.json &
sleep 1
cargo run --release --bin regional_coord 32 config_jsons/subserver_region3.json &
sleep 1
cargo run --release --bin regional_coord 33 config_jsons/subserver_region3.json &
sleep 1
cargo run --release --bin station 103 config_jsons/station_region3.json &
sleep 1
echo -e "\n[SCRIPT] Simulación en marcha. Todos los procesos están corriendo."
echo "[SCRIPT] Presiona Ctrl+C para detener toda la simulación."

wait