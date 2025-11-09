use tp_grupal_arustrados::utils::utils::extract_id;
use tp_grupal_arustrados::utils::utils::extract_config_map;
use actix::prelude::*;
use std::collections::HashMap;
use std::env;
use tp_grupal_arustrados::config;
use tp_grupal_arustrados::config::ProcesoInfo;
use tp_grupal_arustrados::regional_coord::coordinator::RegionalCoordinator;

#[actix_rt::main]
async fn main() {
    let coord_id = extract_id("regional_coord".to_string());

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
