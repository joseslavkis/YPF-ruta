use actix::prelude::*;
use std::env;
use std::net::SocketAddr;
use std::time::Duration;
use tp_grupal_arustrados::config;
use tp_grupal_arustrados::config::ProcesoInfo;
use tp_grupal_arustrados::station::pump::Pump;
use tp_grupal_arustrados::station::station::Station;

#[actix_rt::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Uso: cargo run --bin station <station_id>");
        std::process::exit(1);
    }
    let station_id: u32 = args[1].parse().expect("El ID debe ser un número");

    println!("[Estación {}]: Iniciando...", station_id);

    let config_map = config::load_config("mapa.json").expect("No se pudo cargar mapa.json");

    let mut candidates: Vec<&ProcesoInfo> = config_map
        .values()
        .filter(|info| info.role == "subservidor")
        .collect();

    candidates.sort_by_key(|info| info.id);

    let leader_info = match candidates.last() {
        Some(info) => info,
        None => {
            eprintln!(
                "[Estación {}] Error: No se encontró ningún 'subservidor' en map.json",
                station_id
            );
            std::process::exit(1);
        }
    };

    let subserver_addr: SocketAddr = match format!("{}:{}", leader_info.ip, leader_info.port)
        .parse::<SocketAddr>()
    {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!(
                "[Estación {}] IP/Puerto de líder inválido en map.json (id: {}, ip: {}, port: {}): {}",
                station_id, leader_info.id, leader_info.ip, leader_info.port, e
            );
            std::process::exit(1);
        }
    };

    println!(
        "[Estación {}]: Subservidor líder inicial encontrado: ID {} en {}",
        station_id, leader_info.id, subserver_addr
    );

    let station_actor = Station::new(station_id, subserver_addr, config_map).start();

    let mut pump_addrs = Vec::new();
    for i in 0..4 {
        let pump_addr = Pump::new(i as usize, station_actor.clone()).start();
        pump_addrs.push(pump_addr);
    }

    println!(
        "[Estación {}]: Actores de Estación y Surtidores arrancados.",
        station_id
    );

    match tokio::signal::ctrl_c().await {
        Ok(()) => (),
        Err(e) => {
            eprintln!("[Estación {}]: Error al esperar Ctrl+C: {}", station_id, e);
            std::process::exit(1);
        }
    };

    println!("\n[Estación {}]: Apagando...", station_id);
    System::current().stop();
}
