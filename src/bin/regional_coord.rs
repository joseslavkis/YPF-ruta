use actix::prelude::*;
use std::collections::HashMap;
use std::env; // <--- 1. Importar 'env'
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tp_grupal_arustrados::config;
use tp_grupal_arustrados::regional_coord::coordinator::{
    InternalValidateSale, RegionalCoordinator,
};
use tp_grupal_arustrados::utils::messages::{MsgPaymentRequest, MsgPaymentResponse};

#[actix_rt::main]
async fn main() {
    let my_id = extract_id();

    let config_path = "map.json";
    let config_map = match config::load_config(config_path) {
        Ok(map) => map,
        Err(e) => {
            eprintln!("[Coord. {}] Error cargando `{}`: {}", my_id, config_path, e);
            std::process::exit(1);
        }
    };

    let my_info = match config_map.get(&my_id) {
        Some(info) => info,
        None => {
            eprintln!("Error: ID {} no encontrado en mapa.json", my_id);
            std::process::exit(1);
        }
    };

    let coord_addr = RegionalCoordinator::new(my_id, config_map).start();

    let listener = TcpListener::bind(format!("{}:{}", my_info.ip, my_info.port))
        .await
        .unwrap();
    println!("[Coord. {}] Escuchando en {}:{}", my_id, my_info.ip, my_info.port);

    while let Ok((stream, _)) = listener.accept().await {
        println!("[Coord. {}] Nueva conexión de Estación aceptada", my_id);
        tokio::spawn(handle_station(stream, coord_addr.clone()));
    }
}

fn extract_id() -> usize {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Error: Se requiere un ID de proceso.");
        eprintln!("Uso: cargo run --bin regional_coord <id_del_proceso>");
        std::process::exit(1);
    }

    let my_id: usize = match args[1].parse() {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Error: El ID '{}' no es un número válido.", args[1]);
            std::process::exit(1);
        }
    };
    my_id
}

async fn handle_station(mut stream: TcpStream, cerebro: Addr<RegionalCoordinator>) {
    let (reader, mut writer) = stream.split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();

    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
        let request: MsgPaymentRequest = match serde_json::from_str(&line) {
            Ok(req) => req,
            Err(_) => {
                line.clear();
                continue;
            }
        };

        match cerebro.send(InternalValidateSale(request)).await {
            Ok(MessageResult(response_struct)) => {
                // 6. Responde a la Estación
                let response_json = serde_json::to_string(&response_struct).unwrap();
                writer.write_all(response_json.as_bytes()).await.unwrap();
                writer.write_all(b"\n").await.unwrap(); // Importante: delimitador
            }
            Err(e) => println!("Error al procesar venta: {}", e),
        }
        line.clear();
    }
    println!("Estación desconectada.");
}