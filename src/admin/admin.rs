use crate::config::ProcesoInfo;
use crate::utils::messages::*;
use crate::utils::types::*;
use actix::prelude::*;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::oneshot;
use tokio::time::Instant;

#[derive(Debug, Clone, PartialEq)]
/// Recursos que un Administrador puede bloquear.
pub enum AdminLockState {
    Idle,
    WaitingForLock(LockedResource),
    HasLock(LockedResource),
}

/// Actor que representa al Administrador (Cerebro) en el sistema.
/// Maneja comandos CLI y comunicación con servidores centrales.
pub struct Administrator {
    id: u32,
    company_id: usize,
    map: HashMap<usize, ProcesoInfo>,
    lock_state: AdminLockState,
    pending_cli_response: Option<oneshot::Sender<()>>,
    pending_command: Option<AdminToCentralMsg>,
    command_sent_at: Option<Instant>,
    central_connections: HashMap<usize, Sender<AdminToCentralMsg>>,
    current_leader_id: Option<usize>,
}

impl Administrator {
    pub fn new(id: u32, map: HashMap<usize, ProcesoInfo>, company_id: usize) -> Self {
        Self {
            id,
            company_id,
            map,
            lock_state: AdminLockState::Idle,
            pending_cli_response: None,
            pending_command: None,
            command_sent_at: None,
            central_connections: HashMap::new(),
            current_leader_id: None,
        }
    }

    /// Envía un mensaje al líder actual del servidor central.
    fn send_to_leader(&mut self, msg: AdminToCentralMsg, ctx: &mut Context<Self>) -> bool {
        if let Some(leader_id) = self.current_leader_id {
            if let Some(tx) = self.central_connections.get(&leader_id) {
                if tx.try_send(msg.clone()).is_ok() {
                    self.pending_command = Some(msg);
                    self.command_sent_at = Some(Instant::now());

                    self.schedule_command_timeout(ctx);

                    return true;
                }
                println!("[Admin {}] Canal lleno hacia líder {}.", self.id, leader_id);
            } else {
                println!(
                    "[Admin {}] Líder {} conocido pero sin conexión activa.",
                    self.id, leader_id
                );
            }
        } else {
            println!(
                "[Admin {}] No sé quién es el líder. Mensaje en espera/descartado.",
                self.id
            );
        }
        false
    }

    /// Programa un timeout para el comando pendiente.
    fn schedule_command_timeout(&self, ctx: &mut Context<Self>) {
        ctx.run_later(Duration::from_secs(COMMAND_TIMEOUT_SECS), |_act, ctx| {
            ctx.address().do_send(ActMsgAdminCommandTimeout);
        });
    }

    /// Maneja un comando CLI ingresado por el usuario.
    fn handle_cli_command(&mut self, command: String, ctx: &mut Context<Self>) -> bool {
        let parts: Vec<&str> = command.split_whitespace().collect();
        if parts.is_empty() {
            return true;
        }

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
            if self.send_to_leader(msg.clone(), ctx) {
                self.pending_command = Some(msg.clone());
                match msg {
                    AdminToCentralMsg::ReleaseLock(_) => {
                        println!("[Admin {}] (Cerebro): Enviando ReleaseLock...", self.id);
                        true
                    }
                    _ => false,
                }
            } else {
                println!(
                    "[Admin {}] No se pudo enviar comando (sin líder o canal lleno).",
                    self.id
                );
                true
            }
        } else {
            true
        }
    }

    /// Asegura que exista una conexión activa al líder del servidor central.
    fn ensure_connection_to_leader(
        &mut self,
        leader_id: usize,
        addr: Option<SocketAddr>,
        ctx: &mut Context<Self>,
    ) {
        if self.central_connections.contains_key(&leader_id) {
            return;
        }

        let Some(addr) = addr else {
            println!(
                "[Coord {}] No tengo dirección para el nuevo líder {}",
                self.id, leader_id
            );
            return;
        };

        let (tx, rx) = mpsc::channel(100);
        self.central_connections.insert(leader_id, tx);

        actix::spawn(launch_dedicated_admin_connector(
            self.id,
            leader_id,
            addr,
            ctx.address(),
            rx,
        ));
    }
}

impl Actor for Administrator {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        let my_id = self.id;
        let actor_addr = ctx.address();

        for (srv_id, info) in &self.map {
            if info.role == "central_server" {
                let target_id = *srv_id;
                let target_addr: SocketAddr = format!("{}:{}", info.ip, info.port)
                    .parse()
                    .expect("IP invalida");

                let (tx, rx) = mpsc::channel(100);
                self.central_connections.insert(target_id, tx);

                actix::spawn(launch_dedicated_admin_connector(
                    my_id,
                    target_id,
                    target_addr,
                    actor_addr.clone(),
                    rx,
                ));
            }
        }
    }
}

impl Handler<ActMsgAdminCommandTimeout> for Administrator {
    type Result = ();
    /// Maneja el timeout de un comando pendiente, reintentando si es necesario.
    fn handle(&mut self, _msg: ActMsgAdminCommandTimeout, ctx: &mut Context<Self>) -> Self::Result {
        let now = Instant::now();
        let timeout_duration = Duration::from_secs(COMMAND_TIMEOUT_SECS);

        if let (Some(cmd), Some(sent_at)) = (&self.pending_command, self.command_sent_at) {
            if now.duration_since(sent_at) >= timeout_duration {
                if !self.send_to_leader(cmd.clone(), ctx) {
                    println!(
                        "[Admin {}] Falla al reenviar comando. Reintentando en {}s.",
                        self.id, COMMAND_TIMEOUT_SECS
                    );
                    self.schedule_command_timeout(ctx);
                }
            } else {
                let remaining = timeout_duration
                    .checked_sub(now.duration_since(sent_at))
                    .unwrap_or_default();
                ctx.run_later(remaining, |_act, ctx| {
                    ctx.address().do_send(ActMsgAdminCommandTimeout);
                });
            }
        }
    }
}

impl Handler<ActMsgAdminCentralDisconnected> for Administrator {
    type Result = ();
    /// Maneja la desconexión de un servidor central, limpiando el estado si era el líder.
    fn handle(&mut self, msg: ActMsgAdminCentralDisconnected, _ctx: &mut Context<Self>) {
        if self.current_leader_id == Some(msg.central_id) {
            self.current_leader_id = None;
        }
    }
}

impl Handler<ActMsgCliCommand> for Administrator {
    type Result = ();
    /// Maneja un comando CLI ingresado por el usuario.
    fn handle(&mut self, msg: ActMsgCliCommand, ctx: &mut Context<Self>) -> Self::Result {
        if let Some(tx) = self.pending_cli_response.take() {
            let _ = tx.send(());
        }
        self.pending_cli_response = Some(msg.sender);

        let respond_now = self.handle_cli_command(msg.command, ctx);

        if respond_now {
            if let Some(tx) = self.pending_cli_response.take() {
                let _ = tx.send(());
            }
        }
    }
}

impl Handler<ActMsgAdminResponse> for Administrator {
    type Result = ();
    /// Maneja una respuesta recibida del servidor central.
    fn handle(&mut self, msg: ActMsgAdminResponse, ctx: &mut Context<Self>) -> Self::Result {
        match &msg.0 {
            CentralToAdminMsg::NotLeader {
                leader_id,
                leader_addr,
            } => {
                let lid = *leader_id as usize;
                let addr = leader_addr
                    .parse::<SocketAddr>()
                    .expect("Dirección inválida");
                self.current_leader_id = Some(lid);
                self.ensure_connection_to_leader(lid, Option::from(addr), ctx);

                if let Some(cmd) = &self.pending_command {
                    self.send_to_leader(cmd.clone(), ctx);
                }
                return;
            }
            CentralToAdminMsg::LeaderChanged(info) => {
                let lid = info.new_leader_id as usize;
                let addr = info
                    .new_leader_addr
                    .parse::<SocketAddr>()
                    .expect("Dirección inválida");
                self.current_leader_id = Some(lid);
                self.ensure_connection_to_leader(lid, Option::from(addr), ctx);
                return;
            }
            _ => {
                self.pending_command = None;
                self.command_sent_at = None;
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
            _ => {}
        }

        if let Some(tx) = self.pending_cli_response.take() {
            let _ = tx.send(());
        }
    }
}

impl Handler<ActMsgAdminConnected> for Administrator {
    type Result = ();
    fn handle(&mut self, _msg: ActMsgAdminConnected, _ctx: &mut Context<Self>) {
        println!("[Admin {}] Conectado a un servidor central.", self.id);
    }
}

/// Lanza un conector dedicado para comunicarse con un servidor central.
async fn launch_dedicated_admin_connector(
    admin_id: u32,
    central_id: usize,
    central_addr: SocketAddr,
    cerebro_addr: Addr<Administrator>,
    mut receiver: Receiver<AdminToCentralMsg>,
) {
    let mut retry_delay = Duration::from_secs(1);

    loop {
        if let Ok(stream) = TcpStream::connect(central_addr).await {
            retry_delay = Duration::from_secs(1);

            let (mut reader, mut writer) = stream.into_split();

            let handshake = MsgHandshakeCentralServer {
                client_type: CentralServerClientType::AdminClient,
                id: admin_id,
            };

            if let Ok(payload) = bincode::serialize(&handshake) {
                let len = payload.len() as u32;
                if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err()
                {
                    tokio::time::sleep(retry_delay).await;
                    retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
                    continue;
                }
            }

            cerebro_addr.do_send(ActMsgAdminConnected);

            loop {
                tokio::select! {
                    Some(msg) = receiver.recv() => {
                        let payload = match bincode::serialize(&msg) {
                            Ok(p) => p,
                            Err(_) => continue,
                        };
                        let len = payload.len() as u32;
                        if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                            break;
                        }
                    }
                    res = reader.read_u32() => {
                        match res {
                            Ok(len) if len > 0 => {
                                let mut buf = vec![0u8; len as usize];
                                if reader.read_exact(&mut buf).await.is_err() { break; }
                                if let Ok(msg) = bincode::deserialize::<CentralToAdminMsg>(&buf) {
                                    cerebro_addr.do_send(ActMsgAdminResponse(msg));
                                }
                            }
                            _ => break,
                        }
                    }
                }
            }
        }

        cerebro_addr.do_send(ActMsgAdminCentralDisconnected { central_id });
        tokio::time::sleep(retry_delay).await;
        retry_delay = (retry_delay * 2).min(MAX_RETRY_DELAY);
    }
}
