use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use actix::prelude::*;
use tokio::net::{TcpListener, TcpStream};
use tokio::io::AsyncReadExt;
use crate::utils::messages::*;
use crate::utils::types::*;
use crate::central_server::subserver_connection::SubserverConnection;
use crate::central_server::admin_connection::AdminConnection;

#[derive(Clone, Debug)]
pub struct CentralCardData {
    pub company_id: usize,
    pub individual_limit_price: u64,
    pub current_spent: u64,
    pub soft_limit: u64,
    pub hard_limit: u64,
}

#[derive(Clone, Debug)]
pub struct CentralCompanyData {
    pub global_limit_price: u64,
    pub current_global_spent: u64,
    pub cards_in_company: HashSet<usize>,
}

#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub enum LockedResource {
    Company(usize),
    Card(usize),
}

#[derive(Clone, Debug)]
pub struct LockRequest {
    pub admin_id: u32,
}

pub struct CentralServer {
    id: u32,
    map: HashMap<u32, (String, SocketAddr)>,
    all_companies: HashMap<usize, CentralCompanyData>,
    all_cards: HashMap<usize, CentralCardData>,
    active_subservers: HashMap<u32, Addr<SubserverConnection>>,
    active_admins: HashMap<u32, Addr<AdminConnection>>,
    locked_resources: HashMap<LockedResource, u32>,
    lock_wait_queue: HashMap<LockedResource, VecDeque<LockRequest>>,
}

impl Actor for CentralServer {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        if let Some(listen_addr) = self.get_my_listen_addr() {
            let addr = ctx.address();
            actix::spawn(async move {
                launch_unified_server(addr, listen_addr).await;
            });
        } else {
            eprintln!("[Central {}] No se encontró dirección de escucha en mapa.", self.id);
            ctx.stop();
        }
    }
}

impl CentralServer {
    fn get_my_listen_addr(&self) -> Option<SocketAddr> {
        self.map.get(&self.id).map(|(_, addr)| *addr)
    }
}

async fn launch_unified_server(central_addr: Addr<CentralServer>, listen_addr: SocketAddr) {
    let listener = match TcpListener::bind(listen_addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("[Central] Error al bindear en {}: {}", listen_addr, e);
            return;
        }
    };

    println!("[Central] Servidor escuchando en {}", listen_addr);

    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                println!("[Central] Nueva conexión entrante desde {}", peer);
                let central_clone = central_addr.clone();
                actix::spawn(async move {
                    handle_incoming_connection(central_clone, stream).await;
                });
            }
            Err(e) => {
                eprintln!("[Central] Error al aceptar conexión: {}", e);
            }
        }
    }
}

async fn handle_incoming_connection(central_addr: Addr<CentralServer>, mut stream: TcpStream) {
    let len = match stream.read_u32().await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("[Central] Error leyendo longitud del handshake: {}", e);
            return;
        }
    };

    let mut buf = vec![0u8; len as usize];
    if let Err(e) = stream.read_exact(&mut buf).await {
        eprintln!("[Central] Error leyendo payload handshake: {}", e);
        return;
    }

    match bincode::deserialize::<SubserverToCentralMsg>(&buf) {
        Ok(SubserverToCentralMsg::Handshake(handshake)) => {
            println!("[Central] Handshake recibido: client_type={:?} id={}", handshake.client_type, handshake.id);
            match handshake.client_type {
                CentralServerClientType::RegionalCoordinator => {
                    // Implementar
                }
                CentralServerClientType::AdminClient => {
                    // Implementar
                }
            }
        }
        Ok(other_msg) => {
            eprintln!("[Central] Handshake inesperado: {:?}", other_msg);
        }
        Err(e) => {
            eprintln!("[Central] Error deserializando handshake: {}", e);
        }
    }
}

impl Handler<MsgReportBulk> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: MsgReportBulk, _ctx: &mut Context<Self>) -> Self::Result {
        // Implementar
    }
}

impl Handler<MsgBalanceCheckQuery> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: MsgBalanceCheckQuery, _ctx: &mut Context<Self>) -> Self::Result {
        // Implementar
    }
}

impl Handler<MsgCoordinator> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: MsgCoordinator, _ctx: &mut Context<Self>) -> Self::Result {
        // Implementar
    }
}

impl Handler<MsgAdminRequestData> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: MsgAdminRequestData, _ctx: &mut Context<Self>) -> Self::Result {
        // Implementar
    }
}

impl Handler<MsgAdminRequestLock> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: MsgAdminRequestLock, _ctx: &mut Context<Self>) -> Self::Result {
        // Implementar
    }
}

impl Handler<MsgAdminUpdateLimit> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: MsgAdminUpdateLimit, _ctx: &mut Context<Self>) -> Self::Result {
        // Implementar
    }
}

impl Handler<MsgAdminReleaseLock> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: MsgAdminReleaseLock, _ctx: &mut Context<Self>) -> Self::Result {
        // Implementar
    }
}
