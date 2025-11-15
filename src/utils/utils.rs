use crate::config;
use crate::config::ProcesoInfo;
use std::collections::HashMap;
use std::env;

pub fn extract_config_map() -> HashMap<usize, ProcesoInfo> {
    let config_map = match config::load_config("mapa.json") {
        Ok(map) => map,
        Err(e) => {
            eprintln!("[Error]: No se pudo cargar mapa.json: {}", e);
            std::process::exit(1);
        }
    };
    config_map
}

pub fn extract_id(entity_type: String) -> u32 {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Uso: cargo run --bin {entity_type} <server_id>");
        std::process::exit(1);
    }

    let server_id: u32 = match args[1].parse() {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Error: El ID '{}' no es un número válido", args[1]);
            std::process::exit(1);
        }
    };
    server_id
}
