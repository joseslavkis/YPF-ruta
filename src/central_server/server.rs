use crate::central_server::admin_connection::AdminConnection;
use crate::config::ProcesoInfo;
use crate::utils::messages::*;
use crate::utils::types::*;
use actix::prelude::*;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{
    tcp::{OwnedReadHalf, OwnedWriteHalf},
    TcpListener, TcpStream,
};
use tokio::sync::mpsc::{self, Receiver, Sender};
pub struct CentralServer {
    id: usize,
    map: HashMap<usize, ProcesoInfo>,
    all_companies: HashMap<usize, CentralCompanyData>,
    all_cards: HashMap<usize, CentralCardData>,
    active_subservers: HashMap<u32, Sender<CentralToSubserverMsg>>,
    active_admins: HashMap<u32, Sender<CentralToAdminMsg>>,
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
            eprintln!(
                "[Central {}] No se encontró dirección de escucha en mapa.",
                self.id
            );
            ctx.stop();
        }
    }
}

impl CentralServer {
    pub fn new(
        id: usize,
        map: HashMap<usize, ProcesoInfo>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        println!(
            "[Central {}] (Cerebro): Base de datos simulada cargada.",
            id
        );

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

    fn create_company(&mut self, admin_tx: &Sender<CentralToAdminMsg>, req: &MsgAdminCreateCompany) {
        println!(
            "[Central {}] Admin {} pide crear compañía {}",
            self.id, req.admin_id, req.company_id
        );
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
            message = format!(
                "Compañía {} creada con límite {}.",
                req.company_id, req.global_limit
            );
            println!("[Central {}] {}", self.id, message);
        }
        if admin_tx.try_send(CentralToAdminMsg::CreateResponse(
            MsgAdminCreateResponse {
                success: !message.starts_with("Error"),
                message,
            }
        )).is_err() {
            println!(
                "[Central {}] Error enviando CreateResponse a Admin {} (canal lleno)",
                self.id, req.admin_id
            );
        }
    }

    fn create_card(&mut self, admin_tx: &Sender<CentralToAdminMsg>, req: &MsgAdminCreateCard) {
        println!(
            "[Central {}] Admin {} pide crear tarjeta {}",
            self.id, req.admin_id, req.card_id
        );

        let result = self.validate_and_create_card(req);

        match result {
            Ok(message) => {
                if admin_tx.try_send(CentralToAdminMsg::CreateResponse(
                    MsgAdminCreateResponse {
                        success: true,
                        message,
                    },
                )).is_err() {
                    println!(
                        "[Central {}] Error enviando CreateResponse a Admin {} (canal lleno)",
                        self.id, req.admin_id
                    );
                }
            }
            Err(error_message) => {
                if admin_tx.try_send(CentralToAdminMsg::CreateResponse(
                    MsgAdminCreateResponse {
                        success: false,
                        message: error_message,
                    },
                )).is_err() {
                    println!(
                        "[Central {}] Error enviando CreateResponse a Admin {} (canal lleno)",
                        self.id, req.admin_id
                    );
                }
            }
        }
    }

    fn validate_and_create_card(&mut self, req: &MsgAdminCreateCard) -> Result<String, String> {
        if self.all_cards.contains_key(&req.card_id) {
            return Err(format!("Error: Tarjeta {} ya existe.", req.card_id));
        }

        if !self.all_companies.contains_key(&req.company_id) {
            return Err(format!(
                "Error: Compañía {} no existe. Debe crearla primero.",
                req.company_id
            ));
        }

        self.validate_company_limit(req)?;
        self.create_and_register_card(req);
        self.broadcast_card_creation(req);

        Ok(format!(
            "Tarjeta {} creada para Compañía {}.",
            req.card_id, req.company_id
        ))
    }

    fn validate_company_limit(&self, req: &MsgAdminCreateCard) -> Result<(), String> {
        let company = self.all_companies.get(&req.company_id).ok_or_else(|| {
            format!(
                "Error inesperado: Compañía {} no encontrada.",
                req.company_id
            )
        })?;

        let total_assigned: u64 = self
            .all_cards
            .values()
            .filter(|card| card.company_id == req.company_id)
            .map(|card| card.individual_limit_price)
            .sum();

        if total_assigned + req.individual_limit > company.global_limit_price {
            return Err(format!(
                "Error: No se puede asignar límite {} a tarjeta {}. Límite global de compañía {} es {}, ya se han asignado {} a otras tarjetas.",
                req.individual_limit, req.card_id, req.company_id, company.global_limit_price, total_assigned
            ));
        }

        Ok(())
    }

    fn create_and_register_card(&mut self, req: &MsgAdminCreateCard) {
        let hard_limit = req.individual_limit;
        let soft_limit = (hard_limit as f64 * 0.8) as u64;

        let new_card = CentralCardData {
            company_id: req.company_id,
            individual_limit_price: req.individual_limit,
            current_spent: 0,
            soft_limit,
            hard_limit,
        };

        self.all_cards.insert(req.card_id, new_card);

        if let Some(company) = self.all_companies.get_mut(&req.company_id) {
            company.cards_in_company.insert(req.card_id);
        }

        println!(
            "[Central {}] Tarjeta {} creada para Compañía {}.",
            self.id, req.card_id, req.company_id
        );
    }

    fn broadcast_card_creation(&self, req: &MsgAdminCreateCard) {
        if let Some(card) = self.all_cards.get(&req.card_id) {
            let update_msg = CentralToSubserverMsg::GlobalCacheUpdate(MsgGlobalCacheUpdate {
                card_id: req.card_id,
                data: card.clone().into(),
            });

            for (id, sub_tx) in self.active_subservers.iter() {
                if sub_tx.try_send(update_msg.clone()).is_err() {
                    println!(
                        "[Central {}] Error enviando GlobalCacheUpdate a Subservidor {} (canal lleno)",
                        self.id, id
                    );
                }
            }
        }
    }

    fn request_data(&mut self, admin_tx: &Sender<CentralToAdminMsg>, req: &MsgAdminRequestData) {
        println!(
            "[Central {}] Admin {} pide datos de compañía {}",
            self.id, req.admin_id, req.company_id
        );
        let (company_data, cards_data) =
            if let Some(company) = self.all_companies.get(&req.company_id) {
                let cards: HashMap<usize, CentralCardData> = company
                    .cards_in_company
                    .iter()
                    .filter_map(|card_id| {
                        self.all_cards
                            .get(card_id)
                            .map(|card| (*card_id, card.clone()))
                    })
                    .collect();
                (Some(company.clone()), cards)
            } else {
                (None, HashMap::new())
            };

        let mut warning = None;
        let company_resource = LockedResource::Company(req.company_id);

        if let Some(owner_id) = self.locked_resources.get(&company_resource) {
            warning = Some(format!(
                "ADVERTENCIA: La compañía está siendo modificada por Admin {}",
                owner_id
            ));
        } else {
            for card_id in cards_data.keys() {
                let card_resource = LockedResource::Card(*card_id);
                if let Some(owner_id) = self.locked_resources.get(&card_resource) {
                    warning = Some(format!(
                        "ADVERTENCIA: Tarjeta {} está siendo modificada por Admin {}",
                        card_id, owner_id
                    ));
                    break;
                }
            }
        }

        if let Some(company) = company_data {
            if admin_tx.try_send(CentralToAdminMsg::DataResponse(
                MsgAdminDataResponse {
                    company_data: company,
                    cards_data,
                    warning,
                },
            )).is_err() {
                println!(
                    "[Central {}] Error enviando DataResponse a Admin {} (canal lleno)",
                    self.id, req.admin_id
                );
            }
        }
    }

    fn request_lock(&mut self, admin_tx: &Sender<CentralToAdminMsg>, req: &MsgAdminRequestLock) {
        println!(
            "[Central {}] Admin {} pide lock sobre {:?}",
            self.id, req.admin_id, req.resource
        );

        if let Some(reason) = self.validate_lock_request(req) {
            println!(
                "[Central {}] Lock denegado para Admin {}: {}",
                self.id, req.admin_id, reason
            );
            if admin_tx.try_send(CentralToAdminMsg::LockDenied(
                MsgAdminLockDenied {
                    resource: req.resource.clone(),
                    reason,
                },
            )).is_err() {
                println!(
                    "[Central {}] Error enviando LockDenied a Admin {} (canal lleno)",
                    self.id, req.admin_id
                );
            }
            return;
        }

        self.grant_or_enqueue_lock(admin_tx, req);
    }

    fn validate_lock_request(&self, req: &MsgAdminRequestLock) -> Option<String> {
        if !self.resource_exists(&req.resource) {
            return Some("Recurso no existe".to_string());
        }

        match req.resource {
            LockedResource::Company(company_id) => {
                if let Some(company) = self.all_companies.get(&company_id) {
                    for card_id in &company.cards_in_company {
                        if let Some(owner_id) =
                            self.locked_resources.get(&LockedResource::Card(*card_id))
                        {
                            return Some(format!(
                                "Tarjeta hija {} está lockeada por Admin {}",
                                card_id, owner_id
                            ));
                        }
                    }
                }
            }
            LockedResource::Card(card_id) => {
                if let Some(card) = self.all_cards.get(&card_id) {
                    let parent_company_resource = LockedResource::Company(card.company_id);
                    if let Some(owner_id) = self.locked_resources.get(&parent_company_resource) {
                        return Some(format!(
                            "Compañía padre {} está lockeada por Admin {}",
                            card.company_id, owner_id
                        ));
                    }
                }
            }
        }

        None
    }

    fn resource_exists(&self, resource: &LockedResource) -> bool {
        match resource {
            LockedResource::Company(id) => self.all_companies.contains_key(id),
            LockedResource::Card(id) => self.all_cards.contains_key(id),
        }
    }

    fn grant_or_enqueue_lock(
        &mut self,
        admin_conn: &Sender<CentralToAdminMsg>,
        req: &MsgAdminRequestLock,
    ) {
        if !self.locked_resources.contains_key(&req.resource) {
            println!(
                "[Central {}] Lock de {:?} asignado a Admin {}",
                self.id, req.resource, req.admin_id
            );
            self.locked_resources
                .insert(req.resource.clone(), req.admin_id);

            if admin_conn.try_send(CentralToAdminMsg::LockGranted(
                MsgAdminLockGranted {
                    resource: req.resource.clone(),
                },
            )).is_err() {
                println!(
                    "[Central {}] Error enviando LockGranted a Admin {} (canal lleno)",
                    self.id, req.admin_id
                );
            }
        } else {
            println!(
                "[Central {}] Recurso {:?} ocupado. Encolando a Admin {}.",
                self.id, req.resource, req.admin_id
            );
            let request = LockRequest {
                admin_id: req.admin_id,
            };
            self.lock_wait_queue
                .entry(req.resource.clone())
                .or_default()
                .push_back(request);

            if admin_conn.try_send(CentralToAdminMsg::LockDenied(
                MsgAdminLockDenied {
                    resource: req.resource.clone(),
                    reason: "Recurso ocupado, solicitud encolada".to_string(),
                },
            )).is_err() {
                println!(
                    "[Central {}] Error enviando LockDenied a Admin {} (canal lleno)",
                    self.id, req.admin_id
                );
            }
        }
    }

    fn update_limit(&mut self, admin_tx: &Sender<CentralToAdminMsg>, req: &MsgAdminUpdateLimit) {
        println!(
            "[Central {}] Admin {} actualiza límite de {:?}",
            self.id, req.admin_id, req.resource
        );

        let (success, reason) = if self.locked_resources.get(&req.resource) == Some(&req.admin_id) {
            match req.resource {
                LockedResource::Card(card_id) => self.update_card_limit(card_id, req.new_limit),
                LockedResource::Company(company_id) => {
                    self.update_company_limit(company_id, req.new_limit)
                }
            }
        } else {
            (
                false,
                Some("No posee el lock para este recurso".to_string()),
            )
        };

        if admin_tx.try_send(CentralToAdminMsg::UpdateResponse(
            MsgAdminUpdateResponse {
                resource: req.resource.clone(),
                success,
                reason,
            },
        )).is_err() {
            println!(
                "[Central {}] Error enviando UpdateResponse a Admin {} (canal lleno)",
                self.id, req.admin_id
            );
        }
    }

    fn update_card_limit(&mut self, card_id: usize, new_limit: u64) -> (bool, Option<String>) {
        let Some(card_data) = self.all_cards.get_mut(&card_id) else {
            return (false, Some("La tarjeta ya no existe".to_string()));
        };

        let safe_limit = (card_data.current_spent as f64 * 1.15) as u64;

        if new_limit >= card_data.current_spent && new_limit < safe_limit {
            return (false, Some(format!(
                "Rechazado: El nuevo límite ({}) es menor que el gasto actual + 15% de margen ({}).",
                new_limit, safe_limit
            )));
        }

        if new_limit < card_data.current_spent {
            return (
                false,
                Some(format!(
                    "Rechazado: El nuevo límite ({}) es menor que el gasto actual ({}).",
                    new_limit, card_data.current_spent
                )),
            );
        }

        card_data.individual_limit_price = new_limit;
        card_data.hard_limit = new_limit;
        card_data.soft_limit = (new_limit as f64 * 0.8) as u64;

        let update_msg = CentralToSubserverMsg::GlobalCacheUpdate(MsgGlobalCacheUpdate {
            card_id,
            data: card_data.clone().into(),
        });
        for (id, sub_tx) in self.active_subservers.iter() {
            if sub_tx.try_send(update_msg.clone()).is_err() {
                println!(
                    "[Central {}] Error enviando GlobalCacheUpdate a Subservidor {} (canal lleno)",
                    self.id, id
                );
            }
        }

        (true, None)
    }

    fn update_company_limit(
        &mut self,
        company_id: usize,
        new_limit: u64,
    ) -> (bool, Option<String>) {
        let Some(company_data) = self.all_companies.get_mut(&company_id) else {
            return (false, Some("La compañía ya no existe".to_string()));
        };

        let safe_limit = (company_data.current_global_spent as f64 * 1.15) as u64;

        if new_limit >= company_data.current_global_spent && new_limit < safe_limit {
            return (
                false,
                Some(format!(
                    "Rechazado: Límite ({}) es menor que gasto global + 15% ({}).",
                    new_limit, safe_limit
                )),
            );
        }

        if new_limit < company_data.current_global_spent {
            return (
                false,
                Some(format!(
                    "Rechazado: Límite ({}) es menor que gasto global ({}).",
                    new_limit, company_data.current_global_spent
                )),
            );
        }

        company_data.global_limit_price = new_limit;
        (true, None)
    }

    fn release_lock(&mut self, req: &MsgAdminReleaseLock) {
        println!(
            "[Central {}] Admin {} libera lock sobre {:?}",
            self.id, req.admin_id, req.resource
        );
        if self.locked_resources.get(&req.resource) == Some(&req.admin_id) {
            self.locked_resources.remove(&req.resource);

            if let Some(queue) = self.lock_wait_queue.get_mut(&req.resource) {
                if let Some(next_in_line) = queue.pop_front() {
                    let next_admin_id = next_in_line.admin_id;
                    self.locked_resources
                        .insert(req.resource.clone(), next_admin_id);

                    if let Some(next_admin_conn) = self.active_admins.get(&next_admin_id) {
                        if next_admin_conn.try_send(CentralToAdminMsg::LockGranted(
                            MsgAdminLockGranted {
                                resource: req.resource.clone(),
                            },
                        )).is_err() {
                            println!(
                                "[Central {}] Error enviando LockGranted a Admin {} (canal lleno)",
                                self.id, next_admin_id
                            );
                        }
                    }
                }
            }
        }
    }
}

impl Handler<ActMsgRegisterSubserver> for CentralServer {
    type Result = ();
    fn handle(&mut self, msg: ActMsgRegisterSubserver, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Central {}] Subservidor {} conectado y registrado.",
            self.id, msg.subserver_id
        );
        self.active_subservers.insert(msg.subserver_id, msg.tx);
    }
}
impl Handler<ActMsgSubserverDisconnected> for CentralServer {
    type Result = ();
    fn handle(
        &mut self,
        msg: ActMsgSubserverDisconnected,
        _ctx: &mut Context<Self>,
    ) -> Self::Result {
        println!(
            "[Central {}] Subservidor {} desconectado.",
            self.id, msg.subserver_id
        );
        self.active_subservers.remove(&msg.subserver_id);
    }
}

impl Handler<ActMsgRegisterAdmin> for CentralServer {
    type Result = ();
    fn handle(&mut self, msg: ActMsgRegisterAdmin, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Central {}] Admin {} conectado y registrado.",
            self.id, msg.admin_id
        );
        self.active_admins.insert(msg.admin_id, msg.tx);
    }
}
impl Handler<ActMsgAdminDisconnected> for CentralServer {
    type Result = ();
    fn handle(&mut self, msg: ActMsgAdminDisconnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Central {}] Admin {} desconectado.", self.id, msg.admin_id);
        self.active_admins.remove(&msg.admin_id);

        println!(
            "[Central {}] Limpiando locks de Admin {}...",
            self.id, msg.admin_id
        );
        let mut resources_to_release: Vec<LockedResource> = Vec::new();

        for (resource, admin_id) in &self.locked_resources {
            if *admin_id == msg.admin_id {
                resources_to_release.push(resource.clone());
            }
        }

        for resource in resources_to_release {
            println!(
                "[Central {}] Liberando recurso {:?} (Admin {} desconectado)",
                self.id, resource, msg.admin_id
            );

            self.locked_resources.remove(&resource);

            if let Some(queue) = self.lock_wait_queue.get_mut(&resource) {
                if let Some(next_in_line) = queue.pop_front() {
                    let next_admin_id = next_in_line.admin_id;
                    println!(
                        "[Central {}] Asignando lock de {:?} al siguiente admin en cola: {}",
                        self.id, resource, next_admin_id
                    );
                    self.locked_resources
                        .insert(resource.clone(), next_admin_id);

                    if let Some(admin_conn) = self.active_admins.get(&next_admin_id) {
                        if admin_conn.try_send(CentralToAdminMsg::LockGranted(
                            MsgAdminLockGranted { resource },
                        )).is_err() {
                            println!(
                                "[Central {}] Error enviando LockGranted a Admin {} (canal lleno)",
                                self.id, next_admin_id
                            );
                        }
                    }
                }
            }
        }
    }
}

impl Handler<ActMsgAdminRequest> for CentralServer {
    type Result = ();

    fn handle(&mut self, msg: ActMsgAdminRequest, _ctx: &mut Context<Self>) -> Self::Result {
        let admin_id = match &msg.0 {
            AdminToCentralMsg::RequestData(req) => req.admin_id,
            AdminToCentralMsg::RequestLock(req) => req.admin_id,
            AdminToCentralMsg::UpdateLimit(req) => req.admin_id,
            AdminToCentralMsg::ReleaseLock(req) => req.admin_id,
            AdminToCentralMsg::CreateCompany(req) => req.admin_id,
            AdminToCentralMsg::CreateCard(req) => req.admin_id,
        };

        let Some(admin_tx) = self.active_admins.get(&admin_id) else {
            println!(
                "[Central {}] Advertencia: Mensaje de admin {} no registrado, ignorando.",
                self.id, admin_id
            );
            return;
        };
        let admin_tx = admin_tx.clone();

        match msg.0 {
            AdminToCentralMsg::CreateCompany(req) => self.create_company(&admin_tx, &req),
            AdminToCentralMsg::CreateCard(req) => self.create_card(&admin_tx, &req),
            AdminToCentralMsg::RequestData(req) => self.request_data(&admin_tx, &req),
            AdminToCentralMsg::RequestLock(req) => {
                self.request_lock(&admin_tx, &req);
            }
            AdminToCentralMsg::UpdateLimit(req) => self.update_limit(&admin_tx, &req),
            AdminToCentralMsg::ReleaseLock(req) => self.release_lock(&req),
        }
    }
}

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
                reason = Some(format!(
                    "Límite individual excedido ({} > {})",
                    estimated_spent, card.individual_limit_price
                ));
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

        if let Some(sub_tx) = self.active_subservers.get(&msg.subserver_id) {
            if sub_tx
                .try_send(CentralToSubserverMsg::BalanceCheckResponse(response))
                .is_err()
            {
                println!("[Central {}] Error enviando BalanceCheckResponse a Subservidor {} (canal lleno)", self.id, msg.subserver_id);
            }
        } else {
            println!(
                "[Central {}] Error: No se encontró el subservidor {} para responderle.",
                self.id, msg.subserver_id
            );
        }
    }
}

impl Handler<MsgCoordinator> for CentralServer {
    type Result = ();

    fn handle(&mut self, _msg: MsgCoordinator, _ctx: &mut Context<Self>) -> Self::Result {
        todo!()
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
            println!(
                "[Central] Handshake recibido: client_type={:?} id={}",
                handshake.client_type, handshake.id
            );

            match handshake.client_type {
                CentralServerClientType::RegionalCoordinator => {
                    let subserver_id = handshake.id;
                    let (tx, rx) = mpsc::channel(100);

                    central_addr.do_send(ActMsgRegisterSubserver { subserver_id, tx });

                    let (reader, writer) = stream.into_split();

                    run_subserver_connection_loop(
                        subserver_id as usize,
                        central_addr.clone(),
                        rx,
                        reader,
                        writer,
                    )
                    .await;

                    central_addr.do_send(ActMsgSubserverDisconnected { subserver_id });
                }
                CentralServerClientType::AdminClient => {
                    let admin_id = handshake.id;
                    let (tx, rx) = mpsc::channel(100);

                    central_addr.do_send(ActMsgRegisterAdmin {
                        admin_id,
                        tx,
                    });

                    let (reader, writer) = stream.into_split();

                    run_admin_connection_loop(
                        admin_id,
                        central_addr.clone(),
                        rx,
                        reader,
                        writer,
                    ).await;

                    central_addr.do_send(ActMsgAdminDisconnected { admin_id });
                }
            }
        }
        Err(e) => {
            eprintln!("[Central] Error deserializando handshake: {}", e);
        }
    }
}

async fn run_admin_connection_loop(
    admin_id: u32,
    central_addr: Addr<CentralServer>,
    mut mpsc_rx: Receiver<CentralToAdminMsg>,
    mut reader: OwnedReadHalf,
    mut writer: OwnedWriteHalf,
) {
    println!("[AdminLoop {}] Iniciado.", admin_id);
    loop {
        tokio::select! {
            //mensajes del Cerebro (Central) -> Socket
            Some(msg_to_send) = mpsc_rx.recv() => {
                if let Ok(payload) = bincode::serialize(&msg_to_send) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                        println!("[AdminLoop {}] Error escribiendo en socket. Desconectando.", admin_id);
                        break;
                    }
                }
            }

            //Mensajes del Socket -> Cerebro (Central)
            read_result = reader.read_u32() => {
                 match read_result {
                    Ok(len) if len > 0 => {
                        let mut buf = vec![0u8; len as usize];
                        if reader.read_exact(&mut buf).await.is_err() {
                            println!("[AdminLoop {}] Error leyendo payload. Desconectando.", admin_id);
                            break;
                        }

                        match bincode::deserialize::<AdminToCentralMsg>(&buf) {
                            Ok(msg) => {
                                central_addr.do_send(ActMsgAdminRequest(msg));
                            }
                            Err(e) => {
                                println!("[AdminLoop {}] Error deserializando: {}", admin_id, e);
                            }
                        }
                    }
                    _ => {
                        println!("[AdminLoop {}] Conexión cerrada por admin.", admin_id);
                        break;
                    }
                }
            }
        }
    }
    println!("[AdminLoop {}] Detenido.", admin_id);
}

async fn run_subserver_connection_loop(
    subserver_id: usize,
    central_addr: Addr<CentralServer>,
    mut mpsc_rx: Receiver<CentralToSubserverMsg>,
    mut reader: OwnedReadHalf,
    mut writer: OwnedWriteHalf,
) {
    println!("[SubserverLoop {}] Iniciado.", subserver_id);
    loop {
        tokio::select! {
            Some(msg_to_send) = mpsc_rx.recv() => {
                if let Ok(payload) = bincode::serialize(&msg_to_send) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                        println!("[SubserverLoop {}] Error escribiendo en socket. Desconectando.", subserver_id);
                        break;
                    }
                }
            }

            read_result = reader.read_u32() => {
                match read_result {
                    Ok(len) if len > 0 => {
                        let mut buf = vec![0u8; len as usize];
                        if reader.read_exact(&mut buf).await.is_err() {
                            println!("[SubserverLoop {}] Error leyendo payload. Desconectando.", subserver_id);
                            break;
                        }

                        match bincode::deserialize::<SubserverToCentralMsg>(&buf) {
                            Ok(SubserverToCentralMsg::ReportBulk(msg)) => {
                                central_addr.do_send(msg);
                            }
                            Ok(SubserverToCentralMsg::BalanceCheckQuery(msg)) => {
                                central_addr.do_send(msg);
                            }
                            Ok(SubserverToCentralMsg::Coordinator(msg)) => {
                                central_addr.do_send(msg);
                            }
                            Ok(SubserverToCentralMsg::Handshake(_)) => {}
                            Err(e) => println!("[SubserverLoop {}] Error deserializando: {}", subserver_id, e),
                        }
                    }
                    _ => {
                        println!("[SubserverLoop {}] Conexión cerrada por peer.", subserver_id);
                        break;
                    }
                }
            }
        }
    }
    println!("[SubserverLoop {}] Detenido.", subserver_id);
}
