use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tp_grupal_arustrados::config::{self, ProcesoInfo};
use tp_grupal_arustrados::utils::messages::{
    MsgHandshakeStation, StationListenerClientType, VehicleChargeRequest, VehicleChargeResponse,
};
use tp_grupal_arustrados::utils::types::Fuel;

/// Encuentra la dirección de la estación en el mapa de configuración.
fn find_station_addr(map: &HashMap<usize, ProcesoInfo>, station_id: usize) -> Option<SocketAddr> {
    map.get(&station_id)
        .filter(|info| info.role == "station")
        .and_then(|info| {
            format!("{}:{}", info.ip, info.port)
                .parse::<SocketAddr>()
                .ok()
        })
}

#[actix_rt::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 5 {
        eprintln!(
            "Uso: cargo run --bin vehicle_simulator <station_id> <card_id> <liters> <map_file>"
        );
        std::process::exit(1);
    }

    let (station_id, card_id, liters, file_name) = extract_info(args);

    let config_map = match config::load_config(&file_name) {
        Ok(map) => map,
        Err(e) => {
            eprintln!("Error: No se pudo cargar mapa.json: {}", e);
            std::process::exit(1);
        }
    };

    let station_addr = match find_station_addr(&config_map, station_id) {
        Some(addr) => addr,
        None => {
            eprintln!(
                "Error: No se encontró la Estación {} en mapa.json",
                station_id
            );
            std::process::exit(1);
        }
    };

    run_vehicle_simulation(station_id, card_id, liters, station_addr).await;
}

/// Simula un vehículo que se conecta a una estación y solicita carga de combustible.
async fn run_vehicle_simulation(
    station_id: usize,
    card_id: usize,
    liters: f64,
    station_addr: SocketAddr,
) {
    println!(
        "[Vehículo Tarj. {}] Conectando a Estación {} en {}...",
        card_id, station_id, station_addr
    );

    match TcpStream::connect(station_addr).await {
        Ok(mut stream) => {
            let handshake_msg = MsgHandshakeStation {
                client_type: StationListenerClientType::Vehicle,
            };
            if let Ok(payload) = bincode::serialize(&handshake_msg) {
                let len = payload.len() as u32;
                if stream.write_u32(len).await.is_err() || stream.write_all(&payload).await.is_err()
                {
                    eprintln!("[Vehículo Tarj. {}] Error al enviar handshake.", card_id);
                    return;
                }
            } else {
                eprintln!(
                    "[Vehículo Tarj. {}] Error al serializar handshake.",
                    card_id
                );
                return;
            }

            println!("[Vehículo Tarj. {}] Conectado.", card_id);
            let fuels = [("Regular", 900.0), ("Premium", 1050.0), ("Diesel", 1100.0)];
            let fuel = Fuel {
                fuel_type: fuels[card_id % fuels.len()].0.parse().unwrap_or_default(),
                price_per_liter: fuels[card_id % fuels.len()].1,
            };
            let request = VehicleChargeRequest {
                card_id,
                liters,
                fuel,
            };

            if let Ok(payload) = bincode::serialize(&request) {
                let len = payload.len() as u32;
                if stream.write_u32(len).await.is_err() || stream.write_all(&payload).await.is_err()
                {
                    eprintln!("[Vehículo Tarj. {}] Error al enviar solicitud.", card_id);
                    return;
                }
            } else {
                eprintln!(
                    "[Vehículo Tarj. {}] Error al serializar solicitud.",
                    card_id
                );
                return;
            }

            println!(
                "[Vehículo Tarj. {}] Solicitud enviada, esperando respuesta...",
                card_id
            );

            match stream.read_u32().await {
                Ok(len) if len > 0 => {
                    let mut buf = vec![0u8; len as usize];
                    if stream.read_exact(&mut buf).await.is_ok() {
                        if let Ok(resp) = bincode::deserialize::<VehicleChargeResponse>(&buf) {
                            if resp.approved {
                                println!("[Vehículo Tarj. {}] Carga APROBADA.", card_id);
                            } else {
                                println!(
                                    "[Vehículo Tarj. {}] Carga RECHAZADA. Motivo: {:?}",
                                    card_id, resp.reason
                                );
                            }
                        } else {
                            eprintln!(
                                "[Vehículo Tarj. {}] Error al deserializar respuesta.",
                                card_id
                            );
                        }
                    } else {
                        eprintln!(
                            "[Vehículo Tarj. {}] Error al leer payload de respuesta.",
                            card_id
                        );
                    }
                }
                _ => eprintln!(
                    "[Vehículo Tarj. {}] Estación cerró la conexión inesperadamente.",
                    card_id
                ),
            }
        }
        Err(e) => {
            eprintln!(
                "[Vehículo Tarj. {}] Error al conectar a Estación {}: {}",
                card_id, station_id, e
            );
        }
    }
}

/// Extrae el ID de la estación y el nombre del archivo de configuración desde los argumentos de línea de comandos.
fn extract_info(args: Vec<String>) -> (usize, usize, f64, String) {
    let station_id: usize = match args[1].parse() {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Station ID debe ser un número");
            std::process::exit(1);
        }
    };
    let card_id: usize = match args[2].parse() {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Card ID debe ser un número");
            std::process::exit(1);
        }
    };
    let liters: f64 = match args[3].parse() {
        Ok(l) => l,
        Err(_) => {
            eprintln!("Litros debe ser un número");
            std::process::exit(1);
        }
    };
    let file_name = args[4].to_string();
    (station_id, card_id, liters, file_name)
}
