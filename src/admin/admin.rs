use crate::utils::messages::*;
use crate::utils::types::*;
use actix::prelude::*;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::oneshot;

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
    pending_command: Option<AdminToCentralMsg>,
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
            pending_command: None,
        }
    }

    fn handle_cli_command(&mut self, command: String) -> bool {
        let parts: Vec<&str> = command.split_whitespace().collect();
        if parts.is_empty() {
            return true;
        }

        if !self.is_connected {
            println!(
                "\n[Admin {}] Error: No conectado al Servidor Central.",
                self.id
            );
            return true;
        }

        let conn_tx = match &self.conn_tx {
            Some(tx) => tx,
            None => {
                println!(
                    "\n[Admin {}] Error: Canal de conexión no disponible.",
                    self.id
                );
                return true;
            }
        };

        let msg_to_send: Option<AdminToCentralMsg>;

        match parts[0] {
            "see" => {
                msg_to_send = Some(AdminToCentralMsg::RequestData(MsgAdminRequestData {
                    admin_id: self.id,
                    company_id: self.company_id,
                }));
            }
            "lock_card" => {
                if parts.len() < 2 {
                    println!("Uso: lock_card <card_id>");
                    return true;
                }
                if let Ok(card_id) = parts[1].parse::<usize>() {
                    msg_to_send = Some(AdminToCentralMsg::RequestLock(MsgAdminRequestLock {
                        admin_id: self.id,
                        resource: LockedResource::Card(card_id),
                    }));
                } else {
                    println!("Error: <card_id> debe ser un número.");
                    return true;
                }
            }
            "set_card" => {
                if parts.len() < 3 {
                    println!("Uso: set_card <card_id> <new_limit>");
                    return true;
                }
                if let (Ok(card_id), Ok(new_limit)) =
                    (parts[1].parse::<usize>(), parts[2].parse::<u64>())
                {
                    msg_to_send = Some(AdminToCentralMsg::UpdateLimit(MsgAdminUpdateLimit {
                        admin_id: self.id,
                        resource: LockedResource::Card(card_id),
                        new_limit,
                    }));
                } else {
                    println!("Error: <card_id> o <new_limit> inválidos.");
                    return true;
                }
            }
            "release_card" => {
                if parts.len() < 2 {
                    println!("Uso: release_card <card_id>");
                    return true;
                }
                if let Ok(card_id) = parts[1].parse::<usize>() {
                    msg_to_send = Some(AdminToCentralMsg::ReleaseLock(MsgAdminReleaseLock {
                        admin_id: self.id,
                        resource: LockedResource::Card(card_id),
                    }));
                } else {
                    println!("Error: <card_id> debe ser un número.");
                    return true;
                }
            }
            "lock_company" => {
                if parts.len() < 2 {
                    println!("Uso: lock_company <company_id>");
                    return true;
                }
                if let Ok(company_id) = parts[1].parse::<usize>() {
                    msg_to_send = Some(AdminToCentralMsg::RequestLock(MsgAdminRequestLock {
                        admin_id: self.id,
                        resource: LockedResource::Company(company_id),
                    }));
                } else {
                    println!("Error: <company_id> debe ser un número.");
                    return true;
                }
            }
            "set_company" => {
                if parts.len() < 3 {
                    println!("Uso: set_company <company_id> <new_limit>");
                    return true;
                }
                if let (Ok(company_id), Ok(new_limit)) =
                    (parts[1].parse::<usize>(), parts[2].parse::<u64>())
                {
                    msg_to_send = Some(AdminToCentralMsg::UpdateLimit(MsgAdminUpdateLimit {
                        admin_id: self.id,
                        resource: LockedResource::Company(company_id),
                        new_limit,
                    }));
                } else {
                    println!("Error: <company_id> o <new_limit> inválidos.");
                    return true;
                }
            }
            "release_company" => {
                if parts.len() < 2 {
                    println!("Uso: release_company <company_id>");
                    return true;
                }
                if let Ok(company_id) = parts[1].parse::<usize>() {
                    msg_to_send = Some(AdminToCentralMsg::ReleaseLock(MsgAdminReleaseLock {
                        admin_id: self.id,
                        resource: LockedResource::Company(company_id),
                    }));
                } else {
                    println!("Error: <company_id> debe ser un número.");
                    return true;
                }
            }
            "create_company" => {
                if parts.len() < 3 {
                    println!("Uso: create_company <company_id> <global_limit>");
                    return true;
                }
                if let (Ok(company_id), Ok(global_limit)) =
                    (parts[1].parse::<usize>(), parts[2].parse::<u64>())
                {
                    msg_to_send = Some(AdminToCentralMsg::CreateCompany(MsgAdminCreateCompany {
                        admin_id: self.id,
                        company_id,
                        global_limit,
                    }));
                } else {
                    println!("Error: <company_id> o <global_limit> inválidos.");
                    return true;
                }
            }
            "create_card" => {
                if parts.len() < 4 {
                    println!("Uso: create_card <card_id> <company_id> <individual_limit>");
                    return true;
                }
                if let (Ok(card_id), Ok(company_id), Ok(individual_limit)) = (
                    parts[1].parse::<usize>(),
                    parts[2].parse::<usize>(),
                    parts[3].parse::<u64>(),
                ) {
                    msg_to_send = Some(AdminToCentralMsg::CreateCard(MsgAdminCreateCard {
                        admin_id: self.id,
                        card_id,
                        company_id,
                        individual_limit,
                    }));
                } else {
                    println!("Error: IDs o límite inválidos.");
                    return true;
                }
            }
            _ => {
                println!("Comando desconocido: '{}'", command);
                return true;
            }
        }
        if let Some(msg) = msg_to_send {
            if conn_tx.try_send(msg.clone()).is_ok() {
                self.pending_command = Some(msg.clone());
                match msg {
                    AdminToCentralMsg::ReleaseLock(_) => {
                        println!("[Admin {}] (Cerebro): Enviando ReleaseLock...", self.id);
                        true
                    }
                    _ => {
                        false
                    }
                }
            } else {
                println!("\n[Admin {}] Error: Canal de conexión lleno.", self.id);
                true
            }
        } else {
            true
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

        actix::spawn(launch_admin_connector(
            self.id,
            ctx.address(),
            self.central_addr,
            rx,
        ));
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
        println!(
            "\n[Admin {}] (Cerebro): Recibida respuesta del Central.",
            self.id
        );

        match &msg.0 {
            CentralToAdminMsg::NotLeader { .. } | CentralToAdminMsg::LeaderChanged { .. } => {
            }
            _ => {
                self.pending_command = None;
            }
        }

        match msg.0 {
            CentralToAdminMsg::DataResponse(data) => {
                println!("Datos de Compañía {}:\n{:#?}", self.company_id, data);
            }
            CentralToAdminMsg::LockGranted(lock) => {
                println!("Lock OBTENIDO para: {:?}", lock.resource);
                self.lock_state = AdminLockState::HasLock(lock.resource);
            }
            CentralToAdminMsg::LockDenied(lock) => {
                println!(
                    "Lock DENEGADO para: {:?}. Motivo: {}",
                    lock.resource, lock.reason
                );
                self.lock_state = AdminLockState::Idle;
            }
            CentralToAdminMsg::UpdateResponse(resp) => {
                if resp.success {
                    println!("Límite actualizado EXITOSAMENTE para {:?}", resp.resource);
                } else {
                    println!(
                        "Error al actualizar límite para {:?}: {:?}",
                        resp.resource, resp.reason
                    );
                }
            }
            CentralToAdminMsg::CreateResponse(resp) => {
                if resp.success {
                    println!("ÉXITO: {}", resp.message);
                } else {
                    println!("ERROR: {}", resp.message);
                }
            }
            CentralToAdminMsg::NotLeader { leader_id, leader_addr } => {
                println!(
                    "[Admin {}] Redirigido: líder {} en {}.",
                    self.id, leader_id, leader_addr
                );
                if let Ok(new_addr) = leader_addr.parse::<SocketAddr>() {
                    // Enviar mensaje interno para forzar reconexión
                    _ctx.address().do_send(ActMsgAdminForceReconnect(new_addr));
                }
            }
            CentralToAdminMsg::LeaderChanged(info) => {
                println!(
                    "[Admin {}] Nuevo líder {} en {} (broadcast).",
                    self.id, info.new_leader_id, info.new_leader_addr
                );
                if let Ok(new_addr) = info.new_leader_addr.parse::<SocketAddr>() {
                    _ctx.address().do_send(ActMsgAdminForceReconnect(new_addr));
                }
            }
        }

        if let Some(tx) = self.pending_cli_response.take() {
            let _ = tx.send(());
        }
    }
}

impl Handler<ActMsgAdminForceReconnect> for Administrator {
    type Result = (); fn handle(&mut self, msg: ActMsgAdminForceReconnect, ctx: &mut Context<Self>) -> Self::Result {
        if self.central_addr == msg.0 { return; }
        println!("[Admin {}] Forzando reconexión a nuevo líder en {}", self.id, msg.0);
        self.central_addr = msg.0;
        self.is_connected = false;
        // Crear nuevo canal y lanzar nuevo conector
        let (tx, rx) = mpsc::channel(100);
        self.conn_tx = Some(tx);
        let admin_id = self.id;
        let addr = self.central_addr;
        actix::spawn(launch_admin_connector(admin_id, ctx.address(), addr, rx));
    }
}

impl Handler<ActMsgAdminConnected> for Administrator {
    type Result = ();
    fn handle(&mut self, _msg: ActMsgAdminConnected, _ctx: &mut Context<Self>) -> Self::Result {
        self.is_connected = true;
        if let Some(cmd) = self.pending_command.clone() {
            println!("[Admin {}] (Cerebro): Reenviando comando pendiente al nuevo líder...", self.id);
            if let Some(tx) = &self.conn_tx {
                if tx.try_send(cmd).is_err() {
                    println!("[Admin {}] (Cerebro): Error al reenviar comando pendiente (canal lleno).", self.id);
                }
            }
        }
    }
}
impl Handler<ActMsgToAdminDisconnected> for Administrator {
    type Result = ();
    fn handle(
        &mut self,
        _msg: ActMsgToAdminDisconnected,
        _ctx: &mut Context<Self>,
    ) -> Self::Result {
        println!(
            "\n[Admin {}] (Cerebro): Desconectado del Servidor Central. Reintentando...",
            self.id
        );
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

        match TcpStream::connect(central_addr).await {
            //no es busy wait por este await
            Ok(stream) => {
                let (mut reader, mut writer) = stream.into_split();

                let handshake = MsgHandshakeCentralServer {
                    client_type: CentralServerClientType::AdminClient,
                    id: admin_id,
                };

                if let Ok(payload) = bincode::serialize(&handshake) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err()
                        || writer.write_all(&payload).await.is_err()
                    {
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
