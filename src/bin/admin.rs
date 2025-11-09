use std::io::Write;
use actix::prelude::*;
use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::io::{self, AsyncBufReadExt, BufReader};
use tp_grupal_arustrados::config::ProcesoInfo;
use tp_grupal_arustrados::utils::messages::ActMsgCliCommand;
use tp_grupal_arustrados::utils::utils::{extract_config_map, extract_id};

#[actix_rt::main]
async fn main() {
    let admin_id = extract_id("admin".to_string());
    println!("[Admin {}]: Iniciando...", admin_id);

    let config_map = extract_config_map();

    let central_addr = match find_central_server_addr(&config_map) {
        Some(addr) => addr,
        None => {
            eprintln!("[Admin {}] Error: No se encontró 'central_server' en mapa.json", admin_id);
            std::process::exit(1);
        }
    };

    println!("[Admin {}]: Conectando al Servidor Central en {}", admin_id, central_addr);

    let admin_actor = Administrator::new(admin_id, central_addr).start();

    println!("[Admin {}]: Actor Cerebro (Administrator) iniciado.", admin_id);
    println!("--- Comandos disponibles (ACA VAMOS A IMPRIMIR LOS COMANDOS DISPONIBLES) ---");
    
    //Este task lee la terminal y envía los comandos al Cerebro
    let actor_addr_clone = admin_actor.clone();
    tokio::spawn(async move {
        read_stdin_loop(actor_addr_clone).await;
    });

    match tokio::signal::ctrl_c().await {
        Ok(()) => (),
        Err(e) => {
            eprintln!("[Admin {}]: Error al esperar Ctrl+C: {}", admin_id, e);
            std::process::exit(1);
        }
    };
    println!("\n[Admin {}]: Apagando...", admin_id);
    System::current().stop();
}

async fn read_stdin_loop(admin_addr: Addr<Administrator>) {
    let mut stdin = BufReader::new(io::stdin()).lines();
    print!("> ");
    Write::flush(&mut std::io::stdout()).ok();
    loop {
        match stdin.next_line().await {
            Ok(Some(line)) => {
                let command = line.trim().to_string();
                if command.is_empty() {
                    print!("> ");
                    Write::flush(&mut std::io::stdout()).ok();
                    continue;
                }
                if command == "exit" {
                    println!("[Admin STDIN]: Saliendo...");
                    System::current().stop();
                    break;
                }
                admin_addr.do_send(ActMsgCliCommand(command));
                
                //todo!: sacar este sleep y cambiarlo por algo mas elegante
                tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
                print!("> ");
                std::io::Write::flush(&mut std::io::stdout()).ok();
            }
            Ok(None) => {
                println!("\n[Admin STDIN]: Entrada cerrada. Saliendo...");
                System::current().stop();
                break;
            }
            Err(e) => {
                eprintln!("[Admin STDIN]: Error al leer línea: {}", e);
                break;
            }
        }
    }
}

fn find_central_server_addr(map: &HashMap<usize, ProcesoInfo>) -> Option<SocketAddr> {
    map.values()
        .find(|info| info.role == "central_server")
        .and_then(|info| {
            format!("{}:{}", info.ip, info.port).parse::<SocketAddr>().ok()
        })
}