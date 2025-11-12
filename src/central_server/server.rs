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

        println!("[Central {}] (Cerebro): Base de datos simulada cargada.", id);
        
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
        let admin_conn = match msg.0 {
            AdminToCentralMsg::RequestData(ref req) => self.active_admins.get(&req.admin_id),
            AdminToCentralMsg::RequestLock(ref req) => self.active_admins.get(&req.admin_id),
            AdminToCentralMsg::UpdateLimit(ref req) => self.active_admins.get(&req.admin_id),
            AdminToCentralMsg::ReleaseLock(ref req) => self.active_admins.get(&req.admin_id),
            AdminToCentralMsg::CreateCompany(ref req) => self.active_admins.get(&req.admin_id),
            AdminToCentralMsg::CreateCard(ref req) => self.active_admins.get(&req.admin_id),
        };

        let Some(admin_conn) = admin_conn else {
            println!("[Central {}] Advertencia: Mensaje de admin {} no registrado, ignorando.", self.id, match msg.0 {
                AdminToCentralMsg::RequestData(req) => req.admin_id,
                AdminToCentralMsg::RequestLock(req) => req.admin_id,
                AdminToCentralMsg::UpdateLimit(req) => req.admin_id,
                AdminToCentralMsg::ReleaseLock(req) => req.admin_id,
                AdminToCentralMsg::CreateCompany(req) => req.admin_id,
                AdminToCentralMsg::CreateCard(req) => req.admin_id,
            });
            return;
        };

        match msg.0 {
            AdminToCentralMsg::CreateCompany(req) => {
                println!("[Central {}] Admin {} pide crear compañía {}", self.id, req.admin_id, req.company_id);
                let message;
                if self.all_companies.contains_key(&req.company_id) {
                    message = format!("Error: Compañía {} ya existe.", req.company_id);
                } else {
                    let new_company = CentralCompanyData {
                        global_limit_price: req.global_limit,
                        current_global_spent: 0,
                        cards_in_company: HashSet::new(),
                    };
                    self.all_companies.insert(req.company_id, new_company);
                    message = format!("Compañía {} creada con límite {}.", req.company_id, req.global_limit);
                    println!("[Central {}] {}", self.id, message);
                }

                admin_conn.do_send(ActMsgSendToAdmin(CentralToAdminMsg::CreateResponse(
                    MsgAdminCreateResponse { success: !message.starts_with("Error"), message }
                )));
            }

            AdminToCentralMsg::CreateCard(req) => {
                println!("[Central {}] Admin {} pide crear tarjeta {}", self.id, req.admin_id, req.card_id);
                let message;

                if self.all_cards.contains_key(&req.card_id) {
                    message = format!("Error: Tarjeta {} ya existe.", req.card_id);
                } else if !self.all_companies.contains_key(&req.company_id) {
                    message = format!("Error: Compañía {} no existe. Debe crearla primero.", req.company_id);
                } else {
                    let hard_limit = req.individual_limit;
                    let soft_limit = (hard_limit as f64 * 0.8) as u64;

                    let new_card = CentralCardData {
                        company_id: req.company_id,
                        individual_limit_price: req.individual_limit,
                        current_spent: 0,
                        soft_limit,
                        hard_limit,
                    };

                    self.all_cards.insert(req.card_id, new_card.clone());
                    if let Some(company) = self.all_companies.get_mut(&req.company_id) {
                        company.cards_in_company.insert(req.card_id);
                    }

                    message = format!("Tarjeta {} creada para Compañía {}.", req.card_id, req.company_id);
                    println!("[Central {}] {}", self.id, message);

                    let update_msg = CentralToSubserverMsg::GlobalCacheUpdate(MsgGlobalCacheUpdate {
                        card_id: req.card_id,
                        data: new_card.into(),
                    });
                    for sub_conn in self.active_subservers.values() {
                        sub_conn.do_send(ActMsgSendToSubserver(update_msg.clone()));
                    }
                }

                admin_conn.do_send(ActMsgSendToAdmin(CentralToAdminMsg::CreateResponse(
                    MsgAdminCreateResponse { success: !message.starts_with("Error"), message }
                )));
            }

            AdminToCentralMsg::RequestData(req) => {
                println!("[Central {}] Admin {} pide datos de compañía {}", self.id, req.admin_id, req.company_id);
                let (company_data, cards_data) =
                    if let Some(company) = self.all_companies.get(&req.company_id) {
                        let cards: HashMap<usize, CentralCardData> = company.cards_in_company.iter()
                            .filter_map(|card_id| self.all_cards.get(card_id).map(|card| (*card_id, card.clone())))
                            .collect();
                        (Some(company.clone()), cards)
                    } else {
                        (None, HashMap::new())
                    };

                let mut warning = None;
                let company_resource = LockedResource::Company(req.company_id);

                if let Some(owner_id) = self.locked_resources.get(&company_resource) {
                    warning = Some(format!("ADVERTENCIA: La compañía está siendo modificada por Admin {}", owner_id));
                } else {
                    for card_id in cards_data.keys() {
                        let card_resource = LockedResource::Card(*card_id);
                        if let Some(owner_id) = self.locked_resources.get(&card_resource) {
                            warning = Some(format!("ADVERTENCIA: Tarjeta {} está siendo modificada por Admin {}", card_id, owner_id));
                            break;
                        }
                    }
                }

                if let Some(company) = company_data {
                    admin_conn.do_send(ActMsgSendToAdmin(CentralToAdminMsg::DataResponse(
                        MsgAdminDataResponse {
                            company_data: company,
                            cards_data,
                            warning
                        }
                    )));
                }
            }

            AdminToCentralMsg::RequestLock(req) => {
                println!("[Central {}] Admin {} pide lock sobre {:?}", self.id, req.admin_id, req.resource);

                let resource_exists = match req.resource {
                    LockedResource::Company(id) => self.all_companies.contains_key(&id),
                    LockedResource::Card(id) => self.all_cards.contains_key(&id),
                };

                if !resource_exists {
                    println!("[Central {}] Admin {} pide lock sobre {:?} que NO EXISTE.", self.id, req.admin_id, req.resource);
                    admin_conn.do_send(ActMsgSendToAdmin(CentralToAdminMsg::LockDenied(
                        MsgAdminLockDenied { resource: req.resource, reason: "Recurso no existe".to_string() }
                    )));
                    return;
                }

                if !self.locked_resources.contains_key(&req.resource){
                    self.locked_resources.insert(req.resource.clone(), req.admin_id);
                    admin_conn.do_send(ActMsgSendToAdmin(CentralToAdminMsg::LockGranted(
                        MsgAdminLockGranted { resource: req.resource }
                    )));
                } else {
                    println!("[Central {}] Recurso {:?} ocupado. Encolando a Admin {}.", self.id, req.resource, req.admin_id);
                    let request = LockRequest { admin_id: req.admin_id };
                    self.lock_wait_queue.entry(req.resource.clone()).or_default().push_back(request);

                    admin_conn.do_send(ActMsgSendToAdmin(CentralToAdminMsg::LockDenied(
                        MsgAdminLockDenied { resource: req.resource, reason: "Recurso ocupado, solicitud encolada".to_string() }
                    )));
                }
            }

            AdminToCentralMsg::UpdateLimit(req) => {
                println!("[Central {}] Admin {} actualiza límite de {:?}", self.id, req.admin_id, req.resource);
                let mut success = false;
                let mut reason = None;

                if self.locked_resources.get(&req.resource) == Some(&req.admin_id) {

                    match req.resource {
                        LockedResource::Card(card_id) => {
                            if let Some(card_data) = self.all_cards.get_mut(&card_id) {

                                let safe_limit = (card_data.current_spent as f64 * 1.15) as u64;

                                if req.new_limit >= card_data.current_spent && req.new_limit < safe_limit {
                                    success = false;
                                    reason = Some(format!(
                                        "Rechazado: El nuevo límite ({}) es menor que el gasto actual + 15% de margen ({}).",
                                        req.new_limit, safe_limit
                                    ));
                                } else if req.new_limit < card_data.current_spent {
                                    success = false;
                                    reason = Some(format!(
                                        "Rechazado: El nuevo límite ({}) es menor que el gasto actual ({}).",
                                        req.new_limit, card_data.current_spent
                                    ));
                                } else {
                                    card_data.individual_limit_price = req.new_limit;
                                    card_data.hard_limit = req.new_limit;
                                    card_data.soft_limit = (req.new_limit as f64 * 0.8) as u64;
                                    success = true;

                                    let update_msg = CentralToSubserverMsg::GlobalCacheUpdate(MsgGlobalCacheUpdate {
                                        card_id,
                                        data: card_data.clone().into(),
                                    });
                                    for sub_conn in self.active_subservers.values() {
                                        sub_conn.do_send(ActMsgSendToSubserver(update_msg.clone()));
                                    }
                                }
                            } else {
                                reason = Some("La tarjeta ya no existe".to_string());
                            }
                        }
                        LockedResource::Company(company_id) => {
                            if let Some(company_data) = self.all_companies.get_mut(&company_id) {

                                let safe_limit = (company_data.current_global_spent as f64 * 1.15) as u64;

                                if req.new_limit >= company_data.current_global_spent && req.new_limit < safe_limit {
                                    success = false;
                                    reason = Some(format!(
                                        "Rechazado: Límite ({}) es menor que gasto global + 15% ({}).",
                                        req.new_limit, safe_limit
                                    ));
                                } else if req.new_limit < company_data.current_global_spent {
                                    success = false;
                                    reason = Some(format!(
                                        "Rechazado: Límite ({}) es menor que gasto global ({}).",
                                        req.new_limit, company_data.current_global_spent
                                    ));
                                } else {
                                    company_data.global_limit_price = req.new_limit;
                                    success = true;
                                }
                            } else {
                                reason = Some("La compañía ya no existe".to_string());
                            }
                        }
                    }
                } else {
                    reason = Some("No posee el lock para este recurso".to_string());
                }

                admin_conn.do_send(ActMsgSendToAdmin(CentralToAdminMsg::UpdateResponse(
                    MsgAdminUpdateResponse { resource: req.resource, success, reason }
                )));
            }

            AdminToCentralMsg::ReleaseLock(req) => {
                println!("[Central {}] Admin {} libera lock sobre {:?}", self.id, req.admin_id, req.resource);
                if self.locked_resources.get(&req.resource) == Some(&req.admin_id) {
                    self.locked_resources.remove(&req.resource);

                    if let Some(queue) = self.lock_wait_queue.get_mut(&req.resource) {
                        if let Some(next_in_line) = queue.pop_front() {
                            let next_admin_id = next_in_line.admin_id;
                            self.locked_resources.insert(req.resource.clone(), next_admin_id);

                            if let Some(next_admin_conn) = self.active_admins.get(&next_admin_id) {
                                next_admin_conn.do_send(ActMsgSendToAdmin(CentralToAdminMsg::LockGranted(
                                    MsgAdminLockGranted { resource: req.resource }
                                )));
                            }
                        }
                    }
                }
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
        let mut approved = false;
        let mut reason = Some("Tarjeta no encontrada".to_string());
        let mut cache_data: Option<FullCardData> = None;

        if let Some(card) = self.all_cards.get_mut(&msg.card_id) {
            let estimated_spent = card.current_spent + msg.amount_price;
            
            if estimated_spent <= card.individual_limit_price {
                approved = true;
                reason = None;
                card.current_spent += msg.amount_price;
                if let Some(company) = self.all_companies.get_mut(&card.company_id) {
                    company.current_global_spent += msg.amount_price;
                } else {
                    println!(
                        "[Central {}] Advertencia: Tarjeta {} aprobada, pero la compañía {} no se encontró en all_companies.",
                        self.id, msg.card_id, card.company_id
                    );
                }
            } else {
                reason = Some(format!("Límite individual excedido ({} > {})", estimated_spent, card.individual_limit_price));
            }
            cache_data = Some(card.clone().into());
        }

        let response = MsgBalanceCheckResponse {
            card_id: msg.card_id,
            transaction_id: msg.transaction_id,
            station_id: msg.station_id,
            approved,
            reason,
            updated_cache_data: cache_data,
        };

        if let Some(sub_conn) = self.active_subservers.get(&msg.subserver_id) {
            sub_conn.do_send(ActMsgSendToSubserver(
                CentralToSubserverMsg::BalanceCheckResponse(response)
            ));
        } else {
            println!("[Central {}] Error: No se encontró el subservidor {} para responderle.", self.id, msg.subserver_id);
        }
    }
}

impl Handler<MsgCoordinator> for CentralServer {
    type Result = ();

    fn handle(&mut self, _msg: MsgCoordinator, _ctx: &mut Context<Self>) -> Self::Result {
        todo!()
    }
}