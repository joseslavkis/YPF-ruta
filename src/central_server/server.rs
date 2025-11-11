use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use actix::prelude::*;
use tokio::net::{TcpListener, TcpStream};
use tokio::io::AsyncReadExt;
use crate::utils::messages::*;
use crate::utils::types::*;
use crate::central_server::subserver_connection::SubserverConnection;
use crate::central_server::admin_connection::AdminConnection;
use crate::config::ProcesoInfo;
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
    id: usize,
    map: HashMap<usize, ProcesoInfo>,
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

    pub fn new(id: usize, map: HashMap<usize, ProcesoInfo>) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self {
            id,
            map,
            all_companies: HashMap::new(),
            all_cards: HashMap::new(),
            active_subservers: HashMap::new(),
            active_admins: HashMap::new(),
            locked_resources: HashMap::new(),
            lock_wait_queue: HashMap::new(),
        })
    }
    
    fn get_my_listen_addr(&self) -> Option<SocketAddr> {
        self.map
            .values()
            .find(|info| info.role == "central_server" && info.id == self.id)
            .and_then(|info| {
                format!("{}:{}", info.ip, info.port)
                    .parse::<SocketAddr>()
                    .ok()
            })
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

    match bincode::deserialize::<MsgHandshakeCentralServer>(&buf) {
        Ok(handshake) => {
            println!("[Central] Handshake recibido: client_type={:?} id={}", handshake.client_type, handshake.id);

            match handshake.client_type {
                CentralServerClientType::RegionalCoordinator => {
                    let conn = SubserverConnection::new(handshake.id as usize, stream, central_addr.clone());
                    let addr = conn.start();
                    central_addr.do_send(ActMsgRegisterSubserver {
                        subserver_id: handshake.id,
                        addr,
                    });
                }
                CentralServerClientType::AdminClient => {
                    let conn = AdminConnection::new(handshake.id, stream, central_addr.clone());
                    let addr = conn.start();
                    central_addr.do_send(ActMsgRegisterAdmin {
                        admin_id: handshake.id,
                        addr,
                    });
                }
            }
        }
        Err(e) => {
            eprintln!("[Central] Error deserializando handshake: {}", e);
        }
    }
}


impl Handler<ActMsgRegisterSubserver> for CentralServer {
    type Result = ();
    fn handle(&mut self, msg: ActMsgRegisterSubserver, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Central {}] Subservidor {} conectado y registrado.", self.id, msg.subserver_id);
        self.active_subservers.insert(msg.subserver_id, msg.addr);
    }
}

impl Handler<ActMsgSubserverDisconnected> for CentralServer {
    type Result = ();
    fn handle(&mut self, msg: ActMsgSubserverDisconnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Central {}] Subservidor {} desconectado.", self.id, msg.subserver_id);
        self.active_subservers.remove(&msg.subserver_id);
    }
}

impl Handler<ActMsgRegisterAdmin> for CentralServer {
    type Result = ();
    fn handle(&mut self, msg: ActMsgRegisterAdmin, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Central {}] Admin {} conectado y registrado.", self.id, msg.admin_id);
        self.active_admins.insert(msg.admin_id, msg.addr);
    }
}

impl Handler<ActMsgAdminDisconnected> for CentralServer {
    type Result = ();
    fn handle(&mut self, msg: ActMsgAdminDisconnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Central {}] Admin {} desconectado.", self.id, msg.admin_id);
        self.active_admins.remove(&msg.admin_id);
        // todo!: Liberar locks que este admin pudiera tener
    }
}

impl Handler<ActMsgAdminRequest> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: ActMsgAdminRequest, _ctx: &mut Context<Self>) -> Self::Result {
        match msg.0 {
            AdminToCentralMsg::RequestData(req) => {
                println!("[Central {}] Admin {} pide datos de compañía {}", self.id, req.admin_id, req.company_id);
                //todo!: implementar lógica de envío de datos
            }
            AdminToCentralMsg::RequestLock(req) => {
                println!("[Central {}] Admin {} pide lock sobre {:?}", self.id, req.admin_id, req.resource);
                //todo!: implementar lógica de locks
            }
            AdminToCentralMsg::UpdateLimit(req) => {
                println!("[Central {}] Admin {} actualiza límite de {:?}", self.id, req.admin_id, req.resource);
                //todo!: implementar lógica de actualización y propagación
            }
            AdminToCentralMsg::ReleaseLock(req) => {
                println!("[Central {}] Admin {} libera lock sobre {:?}", self.id, req.admin_id, req.resource);
                //todo!: implementar lógica de liberación de locks
            }
        }
    }
}

/// Handler del mensaje que reporta gastos desde los coordinadores regionales.
/// Actualiza los gastos para la tarjeta y la compañía correspondiente.
impl Handler<MsgReportBulk> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: MsgReportBulk, _ctx: &mut Context<Self>) -> Self::Result {
        for (card_id, charge_amount) in msg.bulks {
            if let Some(card_data) = self.all_cards.get_mut(&card_id) {
                card_data.current_spent += charge_amount;
                
                let company_id = card_data.company_id;
                
                if let Some(company_data) = self.all_companies.get_mut(&company_id) {
                    company_data.current_global_spent += charge_amount;
                } else {
                    println!(
                        "[Central {}] Advertencia: Tarjeta {} (Compañía {}) actualizada, pero la compañía no se encontró en all_companies.",
                        self.id, card_id, company_id
                    );
                }
            } else {
                println!(
                    "[Central {}] Advertencia: Se recibió un reporte Bulk para card_id {} desconocida (ignorado).",
                    self.id, card_id
                );
            }
        }
    }
}


impl Handler<MsgBalanceCheckQuery> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: MsgBalanceCheckQuery, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(card) = self.all_cards.get(&msg.card_id) {
            if msg.amount_price <= card.hard_limit {
                // Creo que hay que chequear soft limit
                println!("[Central] Card {} allowed for amount {}", msg.card_id, msg.amount_price);
            } else {
                println!("[Central] Card {} denied: amount {} exceeds hard limit {}", msg.card_id, msg.amount_price, card.hard_limit);
            }
        } else {
            // Manejar caso de tarjeta no encontrada
            println!("[Central] Card {} not found", msg.card_id);
        }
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
