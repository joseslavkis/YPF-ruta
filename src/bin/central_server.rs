use actix::prelude::*;
use std::collections::HashMap;
use std::env;
use tp_grupal_arustrados::central_server::server::CentralServer;
use tp_grupal_arustrados::config;
use tp_grupal_arustrados::config::ProcesoInfo;

#[actix_rt::main]
async fn main() {
    let server_id = extract_id();

    println!("[Central {}]: Iniciando...", server_id);

    let config_map = extract_config_map();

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

fn extract_config_map() -> HashMap<usize, ProcesoInfo> {
    let config_map = match config::load_config("mapa.json") {
        //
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
        eprintln!("Uso: cargo run --bin central_server <server_id>");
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
