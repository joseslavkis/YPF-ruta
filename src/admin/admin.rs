use actix::prelude::*;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::oneshot;
use crate::utils::messages::*;
use crate::utils::types::*;

#[derive(Debug, Clone, PartialEq)]
pub enum AdminLockState {
    Idle,
    WaitingForLock(LockedResource),
    HasLock(LockedResource),
}

pub struct Administrator {
    id: u32,
    company_id: usize,
    central_addr: SocketAddr,
    conn_tx: Option<Sender<AdminToCentralMsg>>,
    lock_state: AdminLockState,
    is_connected: bool,
    pending_cli_response: Option<oneshot::Sender<()>>,
}

impl Administrator {
    pub fn new(id: u32, central_addr: SocketAddr, company_id: usize) -> Self {
        Self {
            id,
            company_id,
            central_addr,
            conn_tx: None,
            lock_state: AdminLockState::Idle,
            is_connected: false,
            pending_cli_response: None,
        }
    }

    fn handle_cli_command(&mut self, command: String) -> bool {
        let parts: Vec<&str> = command.split_whitespace().collect();
        if parts.is_empty() {
            return true;
        }

        if !self.is_connected {
            println!("\n[Admin {}] Error: No conectado al Servidor Central.", self.id);
            return true;
        }

        //el false es para esperar la respuesta del server central
        match parts[0] {
            "see" => {
                false
            }
            "lock" => {
                false
            }
            "set" => {
                false
            }
            "release" => {
                false
            }
            _ => {
                println!("Comando desconocido: '{}'", command);
                true
            }
        }
    }
}

impl Actor for Administrator {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Admin {}] (Cerebro): Actor iniciado.", self.id);

        let (tx, rx) = mpsc::channel(100);
        self.conn_tx = Some(tx);
        self.is_connected = false;

        actix::spawn(launch_admin_connector(self.id, ctx.address(), self.central_addr, rx));
    }
}

impl Handler<ActMsgCliCommand> for Administrator {
    type Result = ();
    fn handle(&mut self, msg: ActMsgCliCommand, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(tx) = self.pending_cli_response.take() {
            let _ = tx.send(());
        }
        self.pending_cli_response = Some(msg.sender);

        let respond_now = self.handle_cli_command(msg.command);

        if respond_now {
            if let Some(tx) = self.pending_cli_response.take() {
                let _ = tx.send(());
            }
        }
    }
}

impl Handler<ActMsgAdminResponse> for Administrator {
    type Result = ();
    fn handle(&mut self, msg: ActMsgAdminResponse, _ctx: &mut Context<Self>) -> Self::Result {
        println!("\n[Admin {}] (Cerebro): Recibida respuesta del Central.", self.id);

        match msg.0 {
            CentralToAdminMsg::DataResponse(data) => {
                todo!()
            }
            CentralToAdminMsg::LockGranted(lock) => {
                todo!()
            }
            CentralToAdminMsg::LockDenied(lock) => {
                todo!()
            }
            CentralToAdminMsg::UpdateResponse(resp) => {
                todo!()
            }
        }
        //despues de imprimir la info requerida, avisa al bucle de stdin que ya puede seguir

        if let Some(tx) = self.pending_cli_response.take() {
            let _ = tx.send(());
        }
    }
}

impl Handler<ActMsgAdminConnected> for Administrator {
    type Result = ();
    fn handle(&mut self, _msg: ActMsgAdminConnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("\n[Admin {}] (Cerebro): Conectado al Servidor Central.", self.id);
        self.is_connected = true;
        
        //opcional pero queda bien
        self.handle_cli_command("see".to_string());
    }
}

impl Handler<ActMsgToAdminDisconnected> for Administrator {
    type Result = ();
    fn handle(&mut self, _msg: ActMsgToAdminDisconnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("\n[Admin {}] (Cerebro): Desconectado del Servidor Central. Reintentando...", self.id);
        self.is_connected = false;
        self.lock_state = AdminLockState::Idle;

        if let Some(tx) = self.pending_cli_response.take() {
            let _ = tx.send(());
        }
    }
}

async fn launch_admin_connector(
    admin_id: u32,
    cerebro_addr: Addr<Administrator>,
    central_addr: SocketAddr,
    mut receiver: Receiver<AdminToCentralMsg>,
) {
    loop {
        println!(
            "[Admin {} Conn]: Intentando conectar a Servidor Central en {}...",
            admin_id, central_addr
        );

        match TcpStream::connect(central_addr).await {//no es busy wait por este await
            Ok(stream) => {
                println!("[Admin {} Conn]: Conectado.", admin_id);
                let (mut reader, mut writer) = stream.into_split();

                let handshake = MsgHandshakeCentralServer {
                    client_type: CentralServerClientType::AdminClient,
                    id: admin_id,
                };

                if let Ok(payload) = bincode::serialize(&handshake) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                        println!("[Admin {} Conn]: Error al enviar Handshake.", admin_id);
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                } else {
                    println!("[Admin {} Conn]: Error al serializar Handshake.", admin_id);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }

                cerebro_addr.do_send(ActMsgAdminConnected);

                loop {
                    tokio::select! {
                        //cerebro -> oreja -> server central (Lee del Receiver)
                        Some(msg_to_send) = receiver.recv() => {
                            let payload = match bincode::serialize(&msg_to_send) {
                                Ok(p) => p,
                                Err(e) => {
                                    println!("[Admin {} Conn]: Error al serializar: {}", admin_id, e);
                                    continue;
                                }
                            };

                            let len = payload.len() as u32;
                            if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                                println!("[Admin {} Conn]: Error al escribir payload.", admin_id);
                                break;
                            }
                        }

                        //Server central -> oreja -> cerebro (Lee del Socket Reader)
                        res = reader.read_u32() => {
                            match res {
                                Ok(len) if len > 0 => {
                                    let mut buf = vec![0u8; len as usize];
                                    if let Err(e) = reader.read_exact(&mut buf).await {
                                        println!("[Admin {} Conn]: Error al leer payload: {}.", admin_id, e);
                                        break;
                                    }

                                    match bincode::deserialize::<CentralToAdminMsg>(&buf) {
                                        Ok(msg_from_central) => {
                                            cerebro_addr.do_send(ActMsgAdminResponse(msg_from_central));
                                        }
                                        Err(e) => {
                                            println!("[Admin {} Conn]: Mensaje desconocido recibido: {}.", admin_id, e);
                                        }
                                    }
                                }
                                Ok(_) => {
                                    println!("[Admin {} Conn]: Servidor Central cerró conexión (len 0).", admin_id);
                                    break;
                                }
                                Err(e) => {
                                    println!("[Admin {} Conn]: Error de red: {}.", admin_id, e);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            Err(e) => {
                println!("[Admin {} Conn]: Error al conectar: {}.", admin_id, e);
            }
        }
        
        cerebro_addr.do_send(ActMsgToAdminDisconnected);
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}