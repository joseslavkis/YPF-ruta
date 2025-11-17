use std::collections::HashMap;
use actix::prelude::*;
use tp_grupal_arustrados::config;
use tp_grupal_arustrados::config::ProcesoInfo;
use tp_grupal_arustrados::regional_coord::coordinator::RegionalCoordinator;

#[actix_rt::main]
async fn main() {
    let (coord_id, file_name) = extract_info();

    println!("[Coord. {}]: Iniciando...", coord_id);

    let config_map = extract_config_map(file_name);

    let coordinator = match RegionalCoordinator::new(coord_id as usize, config_map) {
        Ok(coord) => coord,
        Err(e) => {
            eprintln!(
                "[Coord. {}]: Error al crear RegionalCoordinator: {}",
                coord_id, e
            );
            std::process::exit(1);
        }
    };

    coordinator.start();

    println!(
        "[Coord. {}]: Actor Cerebro (RegionalCoordinator) iniciado.",
        coord_id
    );

    match tokio::signal::ctrl_c().await {
        Ok(()) => (),
        Err(e) => {
            eprintln!("[Coord. {}]: Error al esperar Ctrl+C: {}", coord_id, e);
            std::process::exit(1);
        }
    };
    println!("\n[Coord. {}]: Apagando...", coord_id);
    System::current().stop();
}

fn extract_info() -> (u32, String) {
    let args : Vec<String> = std::env::args().collect();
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