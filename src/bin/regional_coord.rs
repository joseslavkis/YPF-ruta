use actix::prelude::*;
use std::collections::HashMap;
use std::env;
use tp_grupal_arustrados::config;
use tp_grupal_arustrados::config::ProcesoInfo;
use tp_grupal_arustrados::regional_coord::coordinator::RegionalCoordinator;

#[actix_rt::main]
async fn main() {
    let coord_id = extract_id();

    println!("[Coord. {}]: Iniciando...", coord_id);

    let config_map = extract_config_map();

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

fn extract_config_map() -> HashMap<usize, ProcesoInfo> {
    let config_map = match config::load_config("mapa.json") {
        Ok(map) => map,
        Err(e) => {
            eprintln!("[Error]: No se pudo cargar mapa.json: {}", e);
            std::process::exit(1);
        }
    };
    config_map
}

fn extract_id() -> u32 {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Uso: cargo run --bin regional_coord <coord_id>");
        std::process::exit(1);
    }

    let coord_id: u32 = match args[1].parse() {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Error: El ID '{}' no es un número válido", args[1]);
            std::process::exit(1);
        }
    };
    coord_id
}
