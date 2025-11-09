use std::collections::HashMap;
use crate::config;
use crate::config::ProcesoInfo;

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
