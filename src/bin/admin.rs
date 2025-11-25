use actix::prelude::*;
use std::env;
use std::io::Write;
use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tp_grupal_arustrados::administrator::admin::Administrator;
use tp_grupal_arustrados::utils::messages::ActMsgCliCommand;
use tp_grupal_arustrados::utils::aux::extract_config_map;

#[actix_rt::main]
async fn main() {
    let (admin_id, company_id) = extract_ids();
    println!(
        "[Admin {}]: Iniciando para compañía {}...",
        admin_id, company_id
    );

    let config_map = extract_config_map();
    println!("[Admin {}]: Iniciando sistema...", admin_id);

    let admin_actor = Administrator::new(admin_id, config_map, company_id as usize).start();

    println!(
        "[Admin {}]: Actor Cerebro (Administrator) iniciado.",
        admin_id
    );

    println!(
        r#"
--- Comandos disponibles ---
  create_company <company_id> <global_limit>
  create_card <card_id> <company_id> <limit>
  see
  lock_card <card_id>
  set_card <card_id> <new_limit>
  release_card <card_id>
  lock_company <company_id>
  set_company <company_id> <new_limit>
  release_company <company_id>
  exit
--------------------------------
"#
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

/// Lee líneas de stdin en un bucle y las envía al actor Administrator.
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

/// Extrae los IDs del administrador y la compañía desde los argumentos de línea de comandos.
pub fn extract_ids() -> (u32, u32) {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        eprintln!("Uso: cargo run --bin administrator <id> <company_id>");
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
