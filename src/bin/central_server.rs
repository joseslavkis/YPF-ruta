use actix::prelude::*;
use std::collections::HashMap;
use tp_grupal_arustrados::central_server::server::CentralServer;
use tp_grupal_arustrados::config;
use tp_grupal_arustrados::config::ProcesoInfo;
use tp_grupal_arustrados::utils::aux::extract_id;

#[actix_rt::main]
async fn main() {
    let server_id = extract_id("central_server".to_string());

    println!("[Central {}]: Iniciando...", server_id);

    let config_map = extract_config_map("config_jsons/central_server_mapa.json".to_string());

    let server = match CentralServer::new(server_id as usize, config_map) {
        Ok(srv) => srv,
        Err(e) => {
            eprintln!(
                "[Central {}]: Error al crear CentralServer: {}",
                server_id, e
            );
            std::process::exit(1);
        }
    };

    server.start();

    println!(
        "[Central {}]: Actor Cerebro (CentralServer) iniciado.",
        server_id
    );

    match tokio::signal::ctrl_c().await {
        Ok(()) => (),
        Err(e) => {
            eprintln!("[Central {}]: Error al esperar Ctrl+C: {}", server_id, e);
            std::process::exit(1);
        }
    };
    println!("\n[Central {}]: Apagando...", server_id);
    System::current().stop();
}

/// Extrae el mapa de configuración desde un archivo JSON.
pub fn extract_config_map(file_name: String) -> HashMap<usize, ProcesoInfo> {
    match config::load_config(&file_name) {
        Ok(map) => map,
        Err(e) => {
            eprintln!("[Error]: No se pudo cargar mapa.json: {}", e);
            std::process::exit(1);
        }
    }
}
