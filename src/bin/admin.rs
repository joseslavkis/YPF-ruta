use actix::prelude::*;
use std::collections::HashMap;
use std::env;
use std::io::Write;
use std::net::SocketAddr;
use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tp_grupal_arustrados::admin::admin::Administrator;
use tp_grupal_arustrados::config::ProcesoInfo;
use tp_grupal_arustrados::utils::messages::ActMsgCliCommand;
use tp_grupal_arustrados::utils::utils::extract_config_map;

#[actix_rt::main]
async fn main() {
    let (admin_id, company_id) = extract_ids();
    println!(
        "[Admin {}]: Iniciando para compañía {}...",
        admin_id, company_id
    );

    let config_map = extract_config_map();

    let central_addr = match find_central_server_addr(&config_map) {
        Some(addr) => addr,
        None => {
            eprintln!(
                "[Admin {}] Error: No se encontró 'central_server' en mapa.json",
                admin_id
            );
            std::process::exit(1);
        }
    };

    println!(
        "[Admin {}]: Conectando al Servidor Central en {}",
        admin_id, central_addr
    );

    let admin_actor = Administrator::new(admin_id, central_addr, company_id as usize).start();

    println!(
        "[Admin {}]: Actor Cerebro (Administrator) iniciado.",
        admin_id
    );
    println!(
        r#"
--- Comandos disponibles ---
  create_company <company_id> <global_limit>  - Crea una nueva compañía
  create_card <card_id> <company_id> <limit>  - Crea una nueva tarjeta para una compañía

  see                                   - Muestra datos de la compañía (ID {})

  lock_card <card_id>                   - Bloquea una tarjeta para edición
  set_card <card_id> <new_limit>        - (Requiere lock) Establece límite de tarjeta
  release_card <card_id>                - Libera el lock de una tarjeta

  lock_company <company_id>             - Bloquea una compañía para edición
  set_company <company_id> <new_limit>  - (Requiere lock) Establece límite global
  release_company <company_id>          - Libera el lock de una compañía

  exit                                  - Cierra esta terminal
--------------------------------
"#,
        company_id
    );

    let actor_addr_clone = admin_actor.clone();
    let stdin_task: JoinHandle<()> = tokio::spawn(async move {
        read_stdin_loop(actor_addr_clone).await;
    });

    match tokio::signal::ctrl_c().await {
        Ok(()) => {
            println!("\n[Admin {}]: Apagando...", admin_id);
            stdin_task.abort();
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("[Admin {}]: Error al esperar Ctrl+C: {}", admin_id, e);
            std::process::exit(1);
        }
    }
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

                let (tx, rx) = oneshot::channel();

                admin_addr.do_send(ActMsgCliCommand {
                    command,
                    sender: tx,
                });

                let _ = rx.await;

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
            format!("{}:{}", info.ip, info.port)
                .parse::<SocketAddr>()
                .ok()
        })
}

pub fn extract_ids() -> (u32, u32) {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        eprintln!("Uso: cargo run --bin admin <id> <company_id>");
        std::process::exit(1);
    }

    let id: u32 = match args[1].parse() {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Error: El ID '{}' no es un número válido", args[1]);
            std::process::exit(1);
        }
    };

    let company_id = match args[2].parse::<u32>() {
        Ok(cid) => cid,
        Err(_) => {
            eprintln!("Error: El Company ID '{}' no es un número válido", args[2]);
            std::process::exit(1);
        }
    };
    (id, company_id)
}
