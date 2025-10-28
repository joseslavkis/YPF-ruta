use actix::prelude::*;
use std::time::Duration;
use tp_grupal_arustrados::station::pump::Pump;
use tp_grupal_arustrados::station::station::Station;
#[actix_rt::main]
async fn main() {
    println!("Iniciamos la estación de servicio con surtidores.");

    let station_actor = Station::new(1).start();

    let mut pump_addrs = Vec::new();
    for i in 0..4 {
        let pump_addr = Pump::new(i, station_actor.clone()).start();
        pump_addrs.push(pump_addr);
    }

    println!("Actores de Estación y Surtidores arrancados.");

    tokio::time::sleep(Duration::from_secs(5)).await;

    println!("Simulación terminada.");
    System::current().stop();
}