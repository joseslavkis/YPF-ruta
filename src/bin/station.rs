use std::collections::HashMap;
use actix::prelude::*;
use std::env;
use std::net::{Ipv4Addr, SocketAddr};
use tp_grupal_arustrados::config;
use tp_grupal_arustrados::config::ProcesoInfo;
use tp_grupal_arustrados::station::station::Station;

#[actix_rt::main]
async fn main() {
    let (station_id, file_name) = extract_info();
    println!("[Estación {}]: Iniciando...", station_id);

    let config_map = extract_config_map(file_name);
    let station_info = get_station_info(&config_map, station_id);
    let leader_info = find_leader(&config_map, station_id);

    let subserver_addr = parse_address(
        &leader_info.ip,
        leader_info.port,
        station_id,
        "Subservidor líder",
    );
    let station_listen_addr =
        parse_address(&station_info.ip, station_info.port, station_id, "escucha");

    println!(
        "[Estación {}]: Escuchará vehículos en {} y conectará al líder en {}",
        station_id, station_listen_addr, subserver_addr
    );

    start_station(station_id, subserver_addr, station_listen_addr, config_map).await;
}

fn parse_station_id() -> u32 {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Uso: cargo run --bin station <station_id>");
        std::process::exit(1);
    }

    args[1].parse().unwrap_or_else(|e| {
        eprintln!("Error al parsear station_id: {}", e);
        std::process::exit(1);
    })
}

fn get_station_info(
    config_map: &std::collections::HashMap<usize, ProcesoInfo>,
    station_id: u32,
) -> &ProcesoInfo {
    config_map
        .get(&(station_id as usize))
        .filter(|info| info.role == "station")
        .unwrap_or_else(|| {
            eprintln!(
                "[Estación {}] Error: No se encontró a sí misma en mapa.json",
                station_id
            );
            std::process::exit(1);
        })
}

fn find_leader(
    config_map: &std::collections::HashMap<usize, ProcesoInfo>,
    station_id: u32,
) -> &ProcesoInfo {
    let mut candidates: Vec<&ProcesoInfo> = config_map
        .values()
        .filter(|info| info.role == "subservidor")
        .collect();

    candidates.sort_by_key(|info| info.id);

    candidates.last().unwrap_or_else(|| {
        eprintln!(
            "[Estación {}]: Error: No se encontró ningún Subservidor en mapa.json",
            station_id
        );
        std::process::exit(1);
    })
}

fn parse_address(ip: &Ipv4Addr, port: u16, station_id: u32, description: &str) -> SocketAddr {
    format!("{}:{}", ip, port).parse().unwrap_or_else(|e| {
        eprintln!(
            "[Estación {}]: Error al parsear la dirección de {}: {}",
            station_id, description, e
        );
        std::process::exit(1);
    })
}

async fn start_station(
    station_id: u32,
    subserver_addr: SocketAddr,
    station_listen_addr: SocketAddr,
    config_map: std::collections::HashMap<usize, ProcesoInfo>,
) {
    let _station_addr =
        Station::new(station_id, subserver_addr, station_listen_addr, config_map).start();

    println!("[Estación {}]: Actor de Estación arrancado.", station_id);

    if let Err(e) = tokio::signal::ctrl_c().await {
        eprintln!("[Estación {}]: Error al esperar Ctrl+C: {}", station_id, e);
        std::process::exit(1);
    }

    println!("\n[Estación {}]: Apagando...", station_id);
    System::current().stop();
}


fn extract_info() -> (u32, String) {
    let args : Vec<String> = env::args().collect();
    if args.len() < 3 {
        eprintln!("Uso: cargo run --bin regional_coord <coord_id> <map_file>");
        std::process::exit(1);
    }
    let coord_id: u32 = match args[1].parse() {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Error: El ID '{}' no es un número válido", args[1]);
            std::process::exit(1);
        }
    };
    let file_name = args[2].to_string();
    (coord_id, file_name)
}

pub fn extract_config_map(file_name: String) -> HashMap<usize, ProcesoInfo> {
    let config_map = match config::load_config(&file_name) {
        Ok(map) => map,
        Err(e) => {
            eprintln!("[Error]: No se pudo cargar mapa.json: {}", e);
            std::process::exit(1);
        }
    };
    config_map
}