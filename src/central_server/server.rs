use crate::central_server::database::CentralDatabase;
use crate::central_server::database::DbEvent;
use crate::central_server::database::MsgOverwriteDb;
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
use tokio::time::{interval, Instant};
pub struct CentralServer {
    id: usize,
    map: HashMap<usize, ProcesoInfo>,
    all_companies: HashMap<usize, CentralCompanyData>,
    all_cards: HashMap<usize, CentralCardData>,
    active_subservers: HashMap<u32, Sender<CentralToSubserverMsg>>,
    active_admins: HashMap<u32, Sender<CentralToAdminMsg>>,
    locked_resources: HashMap<LockedResource, u32>,
    lock_wait_queue: HashMap<LockedResource, VecDeque<LockRequest>>,
    active_peers: HashMap<u32, Sender<CentralPeerWireMsg>>,
    is_leader: bool,
    leader_id: Option<usize>,
    waiting_for_ok: bool,
    state_version: u64,
    broadcast_accumulator: usize,
    db_addr: Addr<CentralDatabase>,
}

impl Actor for CentralServer {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Central {}] Recuperando estado de disco...", self.id);

        self.db_addr
            .send(MsgLoadDbState)
            .into_actor(self)
            .map(|res, act, ctx| {
                match res {
                    Ok(Ok((companies, cards))) => {
                        act.all_companies = companies;
                        act.all_cards = cards;
                        println!(
                            "[Central {}] Estado cargado: {} Comps, {} Cards.",
                            act.id,
                            act.all_companies.len(),
                            act.all_cards.len()
                        );
                    }
                    Ok(Err(_)) => eprintln!("[Central {}] Error interno cargando DB", act.id),
                    Err(e) => eprintln!("[Central {}] Error de comunicación con DB: {}", act.id, e),
                }
                act.launch_network_services(ctx);
            })
            .then(|_, act, _| {
                act.db_addr.send(MsgLoadStateVersion).into_actor(act)
            })
            .map(|res, act, ctx| {
                if let Ok(ver) = res {
                    act.state_version = ver;
                    println!("[Central {}] Versión inicial establecida en: {}", act.id, ver);
                }

                act.launch_network_services(ctx);
            })
            .wait(ctx);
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

        let db_addr = CentralDatabase::new(id).start();

        Ok(Self {
            id,
            map,
            all_companies: HashMap::new(),
            all_cards: HashMap::new(),
            active_subservers: HashMap::new(),
            active_admins: HashMap::new(),
            locked_resources: HashMap::new(),
            lock_wait_queue: HashMap::new(),
            active_peers: HashMap::new(),
            is_leader: false,
            leader_id: None,
            waiting_for_ok: false,
            state_version: 0,
            broadcast_accumulator: 0,
            db_addr,
        })
    }

    /// Obtiene la dirección de escucha del servidor central desde el mapa de procesos.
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
    fn next_version(&mut self) -> u64 {
        self.state_version += 1;
        self.db_addr.do_send(MsgSaveStateVersion(self.state_version));
        self.state_version
    }

    /// Lanza los servicios de red del servidor central.
    fn launch_network_services(&self, ctx: &mut Context<Self>) {
        // 1. Iniciar el servidor TCP unificado (escucha conexiones de Admin, Subserver y Peers)
        if let Some(listen_addr) = self.get_my_listen_addr() {
            let addr = ctx.address();
            let id = self.id;
            println!(
                "[Central {}] Lanzando servidor unificado en {}...",
                id, listen_addr
            );
            actix::spawn(async move {
                launch_unified_server(id, addr, listen_addr).await;
            });
        } else {
            eprintln!(
                "[Central {}] No se encontró dirección de escucha en mapa.",
                self.id
            );
            ctx.stop();
            return;
        }

        let self_id = self.id;
        let cerebro_addr = ctx.address();

        for (peer_id_usize, info) in &self.map {
            if *peer_id_usize < self_id
                && info.role == "central_server"
                && *peer_id_usize != self_id
            {
                let peer_info_clone = info.clone();
                let cerebro_clone = cerebro_addr.clone();
                println!(
                    "[Central {}] Iniciando tarea de conexión P2P a central peer {}",
                    self_id, peer_id_usize
                );
                actix::spawn(async move {
                    launch_peer_connector(self_id, cerebro_clone, peer_info_clone).await;
                });
            }
        }

        ctx.run_later(std::time::Duration::from_secs(5), |act, ctx| {
            if act.leader_id.is_none() {
                println!(
                    "[Central {}] Timeout inicial sin líder. Iniciando elección...",
                    act.id
                );
                act.start_election(ctx);
            }
        });
    }

    /// Verifica si el acumulador de broadcast supera el umbral y envía un BulkUpdate si es así.
    fn check_and_broadcast_accumulated(&mut self) {
        if self.broadcast_accumulator >= CENTRAL_BROADCAST_THRESHOLD {
            println!(
                "[Central {}] Umbral de cambios superado ({} >= {}). Propagando BulkUpdate...",
                self.id, self.broadcast_accumulator, CENTRAL_BROADCAST_THRESHOLD
            );

            let mut all_cards_map: HashMap<usize, FullCardData> = HashMap::new();
            for (card_id, card_data) in &self.all_cards {
                all_cards_map.insert(*card_id, card_data.clone().into());
            }

            let bulk_msg = CentralToSubserverMsg::GlobalCacheBulkUpdate(MsgGlobalCacheBulkUpdate {
                all_cards: all_cards_map,
            });

            for (sub_id, tx) in &self.active_subservers {
                if tx.try_send(bulk_msg.clone()).is_err() {
                    println!(
                        "[Central {}] Canal lleno hacia Subservidor {}.",
                        self.id, sub_id
                    );
                }
            }
            self.broadcast_accumulator = 0;
        }
    }

    /// Obtiene la dirección de escucha de un servidor central por su ID.
    fn get_listen_addr_by_id(&self, id: usize) -> Option<SocketAddr> {
        self.map
            .values()
            .find(|info| info.role == "central_server" && info.id == id)
            .and_then(|info| {
                format!("{}:{}", info.ip, info.port)
                    .parse::<SocketAddr>()
                    .ok()
            })
    }

    /// Maneja la creación de una nueva compañía solicitada por un administrador.
    fn create_company(
        &mut self,
        admin_tx: &Sender<CentralToAdminMsg>,
        req: &MsgAdminCreateCompany,
    ) {
        println!(
            "[Central {}] Admin {} pide crear compañía {}",
            self.id, req.admin_id, req.company_id
        );
        let message;

        if let std::collections::hash_map::Entry::Vacant(e) =
            self.all_companies.entry(req.company_id)
        {
            let new_company = CentralCompanyData {
                global_limit_price: req.global_limit,
                current_global_spent: 0,
                cards_in_company: HashSet::new(),
            };
            e.insert(new_company);
            self.db_addr
                .do_send(MsgPersistEvent(DbEvent::CompanyCreated {
                    id: req.company_id,
                    limit: req.global_limit,
                }));
            message = format!(
                "Compañía {} creada con límite {}.",
                req.company_id, req.global_limit
            );
            println!("[Central {}] {}", self.id, message);
            let ver = self.next_version();
            self.replicate_if_leader(CentralReplicationMsg::ApplyCompanyCreate {
                version: ver,
                company_id: req.company_id,
                global_limit: req.global_limit,
            });
        } else {
            message = format!("Error: Compañía {} ya existe.", req.company_id);
        }

        if admin_tx
            .try_send(CentralToAdminMsg::CreateResponse(MsgAdminCreateResponse {
                success: !message.starts_with("Error"),
                message,
            }))
            .is_err()
        {
            println!(
                "[Central {}] Error enviando CreateResponse a Admin {} (canal lleno)",
                self.id, req.admin_id
            );
        }
    }

    /// Maneja la creación de una nueva tarjeta solicitada por un administrador.
    fn create_card(&mut self, admin_tx: &Sender<CentralToAdminMsg>, req: &MsgAdminCreateCard) {
        println!(
            "[Central {}] Admin {} pide crear tarjeta {}",
            self.id, req.admin_id, req.card_id
        );

        let result = self.validate_and_create_card(req);

        match result {
            Ok(message) => {
                if admin_tx
                    .try_send(CentralToAdminMsg::CreateResponse(MsgAdminCreateResponse {
                        success: true,
                        message,
                    }))
                    .is_err()
                {
                    println!(
                        "[Central {}] Error enviando CreateResponse a Admin {} (canal lleno)",
                        self.id, req.admin_id
                    );
                }
            }
            Err(error_message) => {
                if admin_tx
                    .try_send(CentralToAdminMsg::CreateResponse(MsgAdminCreateResponse {
                        success: false,
                        message: error_message,
                    }))
                    .is_err()
                {
                    println!(
                        "[Central {}] Error enviando CreateResponse a Admin {} (canal lleno)",
                        self.id, req.admin_id
                    );
                }
            }
        }
    }

    /// Valida y crea una nueva tarjeta, retornando un mensaje de éxito o error.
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

    /// Valida el límite de la compañía para la tarjeta a crear.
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
        if total_assigned + req.individual_limit > (company.global_limit_price as f64 * 0.85) as u64 {
            return Err(format!(
                "Error: El nuevo límite total excedería el límite global de la compañía ({}).",
                company.global_limit_price
            ));
        }

        Ok(())
    }

    /// Crea y registra una nueva tarjeta en la base de datos.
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
        self.db_addr.do_send(MsgPersistEvent(DbEvent::CardCreated {
            id: req.card_id,
            company_id: req.company_id,
            limit: req.individual_limit,
        }));

        println!(
            "[Central {}] Tarjeta {} creada para Compañía {}.",
            self.id, req.card_id, req.company_id
        );
        let ver = self.next_version();
        self.replicate_if_leader(CentralReplicationMsg::ApplyCardCreate {
            version: ver,
            card_id: req.card_id,
            company_id: req.company_id,
            individual_limit: req.individual_limit,
        });
    }

    /// Difunde la creación de una nueva tarjeta a todos los subservidores activos.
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

    /// Maneja la solicitud de datos de un administrador.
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
            if admin_tx
                .try_send(CentralToAdminMsg::DataResponse(MsgAdminDataResponse {
                    company_data: company,
                    cards_data,
                    warning,
                }))
                .is_err()
            {
                println!(
                    "[Central {}] Error enviando DataResponse a Admin {} (canal lleno)",
                    self.id, req.admin_id
                );
            }
        }
    }

    /// Maneja la solicitud de lock de un administrador.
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
            if admin_tx
                .try_send(CentralToAdminMsg::LockDenied(MsgAdminLockDenied {
                    resource: req.resource.clone(),
                    reason,
                }))
                .is_err()
            {
                println!(
                    "[Central {}] Error enviando LockDenied a Admin {} (canal lleno)",
                    self.id, req.admin_id
                );
            }
            return;
        }

        self.grant_or_enqueue_lock(admin_tx, req);
    }

    /// Valida la solicitud de lock de un administrador.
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

    /// Verifica si un recurso existe en la base de datos.
    fn resource_exists(&self, resource: &LockedResource) -> bool {
        match resource {
            LockedResource::Company(id) => self.all_companies.contains_key(id),
            LockedResource::Card(id) => self.all_cards.contains_key(id),
        }
    }

    /// Concede el lock solicitado o encola la solicitud si el recurso está ocupado.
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
            // Replicación líder: concesión de lock
            let ver = self.next_version();
            self.replicate_if_leader(CentralReplicationMsg::GrantLock {
                version: ver,
                resource: req.resource.clone(),
                owner_admin: req.admin_id,
            });

            if admin_conn
                .try_send(CentralToAdminMsg::LockGranted(MsgAdminLockGranted {
                    resource: req.resource.clone(),
                }))
                .is_err()
            {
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

            if admin_conn
                .try_send(CentralToAdminMsg::LockDenied(MsgAdminLockDenied {
                    resource: req.resource.clone(),
                    reason: "Recurso ocupado, solicitud encolada".to_string(),
                }))
                .is_err()
            {
                println!(
                    "[Central {}] Error enviando LockDenied a Admin {} (canal lleno)",
                    self.id, req.admin_id
                );
            }
        }
    }

    /// Maneja la actualización de límite solicitada por un administrador.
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

        if admin_tx
            .try_send(CentralToAdminMsg::UpdateResponse(MsgAdminUpdateResponse {
                resource: req.resource.clone(),
                success,
                reason,
            }))
            .is_err()
        {
            println!(
                "[Central {}] Error enviando UpdateResponse a Admin {} (canal lleno)",
                self.id, req.admin_id
            );
        }
    }

    /// Actualiza el límite de una tarjeta, retornando éxito o razón de fallo.
    fn update_card_limit(&mut self, card_id: usize, new_limit: u64) -> (bool, Option<String>) {
        let company_id = if let Some(c) = self.all_cards.get(&card_id) {
            c.company_id
        } else {
            return (false, Some("La tarjeta ya no existe".to_string()));
        };

        if let Some(company) = self.all_companies.get(&company_id) {
            let current_assigned_sum: u64 = self.all_cards.iter()
                .filter(|(&id, card)| card.company_id == company_id && id != card_id)
                .map(|(_, card)| card.individual_limit_price)
                .sum();

            if (current_assigned_sum as f64 * 0.85) as u64 + new_limit > company.global_limit_price {
                return (false, Some(format!(
                    "Rechazado: El nuevo límite total ({}) excedería el límite global de la compañía ({})",
                    current_assigned_sum + new_limit,
                    company.global_limit_price
                )));
            }
        } else {
            return (false, Some("Error interno: Compañía asociada no encontrada".to_string()));
        }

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

        let old_limit = card_data.hard_limit;
        card_data.individual_limit_price = new_limit;
        card_data.hard_limit = new_limit;
        card_data.soft_limit = (new_limit as f64 * 0.8) as u64;

        self.db_addr
            .do_send(MsgPersistEvent(DbEvent::CardLimitUpdated {
                id: card_id,
                new_limit,
            }));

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

        let limit_delta = new_limit.abs_diff(old_limit);
        self.broadcast_accumulator += limit_delta as usize;
        self.check_and_broadcast_accumulated();

        let ver = self.next_version();
        self.replicate_if_leader(CentralReplicationMsg::ApplyCardLimitUpdate {
            version: ver,
            card_id,
            new_limit,
        });

        (true, None)
    }

    /// Actualiza el límite de una compañía, retornando éxito o razón de fallo.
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
        let old_limit = company_data.global_limit_price;
        company_data.global_limit_price = new_limit;
        self.db_addr
            .do_send(MsgPersistEvent(DbEvent::CompanyLimitUpdated {
                id: company_id,
                new_limit,
            }));
        let limit_delta = new_limit.abs_diff(old_limit);
        self.broadcast_accumulator += limit_delta as usize;
        self.check_and_broadcast_accumulated();

        let ver = self.next_version();
        self.replicate_if_leader(CentralReplicationMsg::ApplyCompanyLimitUpdate {
            version: ver,
            company_id,
            new_limit,
        });
        (true, None)
    }

    /// Maneja la liberación de un lock solicitada por un administrador.
    fn release_lock(&mut self, req: &MsgAdminReleaseLock) {
        println!(
            "[Central {}] Admin {} libera lock sobre {:?}",
            self.id, req.admin_id, req.resource
        );
        if self.locked_resources.get(&req.resource) == Some(&req.admin_id) {
            self.locked_resources.remove(&req.resource);
            let ver_rel = self.next_version();
            self.replicate_if_leader(CentralReplicationMsg::ReleaseLock {
                version: ver_rel,
                resource: req.resource.clone(),
            });

            if let Some(queue) = self.lock_wait_queue.get_mut(&req.resource) {
                if let Some(next_in_line) = queue.pop_front() {
                    let next_admin_id = next_in_line.admin_id;
                    self.locked_resources
                        .insert(req.resource.clone(), next_admin_id);
                    let ver_grant = self.next_version();
                    self.replicate_if_leader(CentralReplicationMsg::GrantLock {
                        version: ver_grant,
                        resource: req.resource.clone(),
                        owner_admin: next_admin_id,
                    });

                    if let Some(next_admin_conn) = self.active_admins.get(&next_admin_id) {
                        if next_admin_conn
                            .try_send(CentralToAdminMsg::LockGranted(MsgAdminLockGranted {
                                resource: req.resource.clone(),
                            }))
                            .is_err()
                        {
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

    /// Inicia una elección Bully.
    fn start_election(&mut self, ctx: &mut Context<Self>) {
        if self.waiting_for_ok {
            println!(
                "[Central {}] Ya esperando OKs, no reinicio elección.",
                self.id
            );
            return;
        }
        println!("[Central {}] Iniciando elección Bully...", self.id);
        self.leader_id = None;
        let mut any_higher = false;
        let election_msg = PeerToPeerMsg::Election(self.id as u32);
        for (peer_id, tx) in &self.active_peers {
            if *peer_id > self.id as u32 {
                any_higher = true;
                if tx
                    .try_send(CentralPeerWireMsg::Peer(election_msg.clone()))
                    .is_err()
                {
                    println!(
                        "[Central {}] Canal lleno al enviar Election a peer {}",
                        self.id, peer_id
                    );
                }
            }
        }
        if any_higher {
            self.waiting_for_ok = true;
            ctx.run_later(std::time::Duration::from_secs(5), |act, ctx| {
                if act.waiting_for_ok {
                    ctx.address().do_send(ActMsgElectionTimeout);
                }
            });
        } else {
            self.become_leader(ctx);
        }
    }

    /// Convierte este servidor en líder del cluster.
    fn become_leader(&mut self, ctx: &mut Context<Self>) {
        println!("[Central {}] Me convierto en LÍDER del cluster.", self.id);
        self.is_leader = true;
        self.leader_id = Some(self.id);
        self.waiting_for_ok = false;

        // Notificar coordinator
        let coordinator_msg = PeerToPeerMsg::Coordinator(self.id as u32);
        for tx in self.active_peers.values() {
            let _ = tx.try_send(CentralPeerWireMsg::Peer(coordinator_msg.clone()));
        }

        // Notificar clientes
        if let Some(addr) = self.get_my_listen_addr() {
            let info = MsgNewLeader {
                new_leader_id: self.id as u32,
                new_leader_addr: addr.to_string(),
            };
            for tx in self.active_subservers.values() {
                let _ = tx.try_send(CentralToSubserverMsg::NewLeader(info.clone()));
            }
            for tx in self.active_admins.values() {
                let _ = tx.try_send(CentralToAdminMsg::LeaderChanged(info.clone()));
            }
        }

        if self.state_version > 0 || !self.all_companies.is_empty() || !self.all_cards.is_empty() {
            println!(
                "[Central {}] Tengo estado válido (v{}), enviando snapshot a followers...",
                self.id, self.state_version
            );
            self.broadcast_full_snapshot();
        } else {
            println!(
                "[Central {}] Soy líder pero NO tengo estado → solicitando snapshot a followers...",
                self.id
            );
            self.request_snapshot_from_peers();
        }

        ctx.run_later(std::time::Duration::from_secs(10), |act, ctx| {
            act.schedule_leader_check(ctx);
        });
    }

    /// Solicita un snapshot completo a los peers.
    fn request_snapshot_from_peers(&self) {
        let req = CentralPeerWireMsg::Repl(CentralReplicationMsg::RequestFullSnapshot {
            server_id: self.id as u64,
        });
        for tx in self.active_peers.values() {
            let _ = tx.try_send(req.clone());
        }
    }

    /// Programa la verificación periódica del liderazgo.
    fn schedule_leader_check(&self, ctx: &mut Context<Self>) {
        ctx.run_later(std::time::Duration::from_secs(10), |act, ctx| {
            if act.leader_id.is_none() {
                act.start_election(ctx);
            }
            act.schedule_leader_check(ctx);
        });
    }

    /// Difunde un snapshot completo a todos los peers.
    fn broadcast_full_snapshot(&self) {
        if !self.is_leader {
            return;
        }
        let snapshot = CentralReplicationMsg::FullSnapshot {
            version: self.state_version,
            companies: self.all_companies.clone(),
            cards: self.all_cards.clone(),
            locked: self.locked_resources.clone(),
        };
        for (peer_id, tx) in &self.active_peers {
            if tx
                .try_send(CentralPeerWireMsg::Repl(snapshot.clone()))
                .is_err()
            {
                println!(
                    "[Central {}] Error enviando FullSnapshot a peer {}",
                    self.id, peer_id
                );
            }
        }
    }

    /// Replica un mensaje de replicación a todos los peers si este servidor es líder.
    fn replicate_if_leader(&self, msg: CentralReplicationMsg) {
        if !self.is_leader {
            return;
        }
        for (peer_id, tx) in &self.active_peers {
            if tx.try_send(CentralPeerWireMsg::Repl(msg.clone())).is_err() {
                println!(
                    "[Central {}] Error replicando {:?} a peer {}",
                    self.id, msg, peer_id
                );
            }
        }
    }

    /// Aplica un mensaje de replicación recibido.
    fn apply_replication(&mut self, rep: CentralReplicationMsg) {
        match rep {
            CentralReplicationMsg::FullSnapshot {
                version,
                companies,
                cards,
                locked,
            } => {
                if version >= self.state_version || (self.state_version == 0 && !companies.is_empty()) {                    self.state_version = version;
                    self.db_addr.do_send(MsgSaveStateVersion(version));
                    self.all_companies = companies;
                    self.all_cards = cards;
                    self.locked_resources = locked;
                    println!(
                        "[Central {}] Snapshot aplicado (version {}).",
                        self.id, version
                    );
                    self.db_addr.do_send(MsgOverwriteDb {
                        companies: self.all_companies.clone(),
                        cards: self.all_cards.clone(),
                    });
                    if self.is_leader {
                        println!("[Central {}] Propagando estado recuperado a Subservers...", self.id);

                        let mut all_cards_map: HashMap<usize, FullCardData> = HashMap::new();
                        for (card_id, card_data) in &self.all_cards {
                            all_cards_map.insert(*card_id, card_data.clone().into());
                        }
                        let bulk_msg = CentralToSubserverMsg::GlobalCacheBulkUpdate(MsgGlobalCacheBulkUpdate {
                            all_cards: all_cards_map,
                        });

                        for tx in self.active_subservers.values() {
                            let _ = tx.try_send(bulk_msg.clone());
                        }
                    }
                }
            }
            CentralReplicationMsg::ApplyCompanyCreate {
                version,
                company_id,
                global_limit,
            } => {
                if version > self.state_version {
                    self.state_version = version;
                    self.db_addr.do_send(MsgSaveStateVersion(version));
                    self.db_addr
                        .do_send(MsgPersistEvent(DbEvent::CompanyCreated {
                            id: company_id,
                            limit: global_limit,
                        }));
                }
                self.all_companies
                    .entry(company_id)
                    .or_insert(CentralCompanyData {
                        global_limit_price: global_limit,
                        current_global_spent: 0,
                        cards_in_company: HashSet::new(),
                    });
            }
            CentralReplicationMsg::ApplyCardCreate {
                version,
                card_id,
                company_id,
                individual_limit,
            } => {
                if version > self.state_version {
                    self.state_version = version;
                    self.db_addr.do_send(MsgSaveStateVersion(version));
                    self.db_addr.do_send(MsgPersistEvent(DbEvent::CardCreated {
                        id: card_id,
                        company_id,
                        limit: individual_limit,
                    }));
                }
                let hard_limit = individual_limit;
                let soft_limit = (hard_limit as f64 * 0.8) as u64;
                self.all_cards.entry(card_id).or_insert(CentralCardData {
                    company_id,
                    individual_limit_price: individual_limit,
                    current_spent: 0,
                    soft_limit,
                    hard_limit,
                });
                if let Some(comp) = self.all_companies.get_mut(&company_id) {
                    comp.cards_in_company.insert(card_id);
                }
            }
            CentralReplicationMsg::ApplyCompanyLimitUpdate {
                version,
                company_id,
                new_limit,
            } => {
                if version > self.state_version {
                    self.state_version = version;
                    self.db_addr.do_send(MsgSaveStateVersion(version));
                    self.db_addr
                        .do_send(MsgPersistEvent(DbEvent::CompanyLimitUpdated {
                            id: company_id,
                            new_limit,
                        }));
                }
                if let Some(c) = self.all_companies.get_mut(&company_id) {
                    c.global_limit_price = new_limit;
                }
            }
            CentralReplicationMsg::ApplyCardLimitUpdate {
                version,
                card_id,
                new_limit,
            } => {
                if version > self.state_version {
                    self.state_version = version;
                    self.db_addr.do_send(MsgSaveStateVersion(version));
                    self.db_addr
                        .do_send(MsgPersistEvent(DbEvent::CardLimitUpdated {
                            id: card_id,
                            new_limit,
                        }));
                }
                if let Some(card) = self.all_cards.get_mut(&card_id) {
                    card.individual_limit_price = new_limit;
                    card.hard_limit = new_limit;
                    card.soft_limit = (new_limit as f64 * 0.8) as u64;
                }
            }
            CentralReplicationMsg::ApplyBulkSpend { version, bulks } => {
                if version > self.state_version {
                    self.state_version = version;
                    self.db_addr.do_send(MsgSaveStateVersion(version));
                }
                for (card_id, amount) in bulks {
                    if let Some(card) = self.all_cards.get_mut(&card_id) {
                        card.current_spent += amount;
                        if let Some(company) = self.all_companies.get_mut(&card.company_id) {
                            company.current_global_spent += amount;
                        }
                        self.db_addr
                            .do_send(MsgPersistEvent(DbEvent::BalanceUpdated { card_id, amount }));
                    }
                }
            }
            CentralReplicationMsg::ReleaseLock { version, resource } => {
                if version > self.state_version {
                    self.state_version = version;
                    self.db_addr.do_send(MsgSaveStateVersion(version));
                }
                self.locked_resources.remove(&resource);
            }
            CentralReplicationMsg::GrantLock {
                version,
                resource,
                owner_admin,
            } => {
                if version > self.state_version {
                    self.state_version = version;
                    self.db_addr.do_send(MsgSaveStateVersion(version));
                }
                self.locked_resources.insert(resource, owner_admin);
            }
            CentralReplicationMsg::RequestFullSnapshot { server_id } => {
                println!(
                    "[Central {}] Recibida petición de snapshot de peer {}",
                    self.id, server_id
                );

                if self.state_version > 0 || !self.all_companies.is_empty() {
                    let snapshot = CentralPeerWireMsg::Repl(CentralReplicationMsg::FullSnapshot {
                        version: self.state_version,
                        companies: self.all_companies.clone(),
                        cards: self.all_cards.clone(),
                        locked: self.locked_resources.clone(),
                    });

                    if let Some(tx) = self.active_peers.get(&(server_id as u32)) {
                        let _ = tx.try_send(snapshot);
                        println!(
                            "[Central {}] Snapshot v{} enviado directamente a peer {}",
                            self.id, self.state_version, server_id
                        );
                    } else {
                        println!(
                            "[Central {}] No tengo canal al peer {} que pidió snapshot",
                            self.id, server_id
                        );
                    }
                } else {
                    println!(
                        "[Central {}] No tengo estado para enviar snapshot (v{})",
                        self.id, self.state_version
                    );
                }
            }
        }
    }
}

impl Handler<ActMsgRegisterSubserver> for CentralServer {
    type Result = ();
    /// Maneja el registro de un subservidor.
    fn handle(&mut self, msg: ActMsgRegisterSubserver, _ctx: &mut Context<Self>) -> Self::Result {
        self.active_subservers
            .insert(msg.subserver_id, msg.tx.clone());
        println!(
            "[Central {}] Subservidor {} registrado (Total: {}).",
            self.id,
            msg.subserver_id,
            self.active_subservers.len()
        );

        if !self.is_leader {
            println!(
                "[Central {}] (Replica) Notificando a Subservidor {} sobre el líder actual.",
                self.id, msg.subserver_id
            );
            if let Some(leader_id) = self.leader_id {
                if let Some(addr) = self.get_listen_addr_by_id(leader_id) {
                    let _ = msg.tx.try_send(CentralToSubserverMsg::NotLeader {
                        leader_id: leader_id as u32,
                        leader_addr: addr.to_string(),
                    });
                }
            }
        } else {
            println!(
                "[Central {}] (Líder) Enviando snapshot a Subservidor {}.",
                self.id, msg.subserver_id
            );

            let mut all_cards_map: HashMap<usize, FullCardData> = HashMap::new();
            for (card_id, card_data) in &self.all_cards {
                all_cards_map.insert(*card_id, card_data.clone().into());
            }
            let bulk_msg = CentralToSubserverMsg::GlobalCacheBulkUpdate(MsgGlobalCacheBulkUpdate {
                all_cards: all_cards_map,
            });
            let _ = msg.tx.try_send(bulk_msg);

            if let Some(addr) = self.get_my_listen_addr() {
                let info = MsgNewLeader {
                    new_leader_id: self.id as u32,
                    new_leader_addr: addr.to_string(),
                };
                let _ = msg.tx.try_send(CentralToSubserverMsg::NewLeader(info));
            }
        }
    }
}
impl Handler<ActMsgSubserverDisconnected> for CentralServer {
    type Result = ();
    /// Maneja la desconexión de un subservidor.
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
    /// Maneja el registro de un administrador.
    fn handle(&mut self, msg: ActMsgRegisterAdmin, _ctx: &mut Context<Self>) -> Self::Result {
        self.active_admins.insert(msg.admin_id, msg.tx.clone());
        println!(
            "[Central {}] Admin {} registrado (Total: {}).",
            self.id,
            msg.admin_id,
            self.active_admins.len()
        );

        if !self.is_leader {
            // Caso Seguidor: Avisar quién es el líder actual (si se sabe)
            println!(
                "[Central {}] (Replica) Notificando a Admin {} sobre líder actual.",
                self.id, msg.admin_id
            );
            if let Some(leader_id) = self.leader_id {
                if let Some(addr) = self.get_listen_addr_by_id(leader_id) {
                    let _ = msg.tx.try_send(CentralToAdminMsg::NotLeader {
                        leader_id: leader_id as u32,
                        leader_addr: addr.to_string(),
                    });
                }
            }
        } else {
            println!(
                "[Central {}] (Líder) Admin {} conectado.",
                self.id, msg.admin_id
            );
            if let Some(addr) = self.get_my_listen_addr() {
                let info = MsgNewLeader {
                    new_leader_id: self.id as u32,
                    new_leader_addr: addr.to_string(),
                };
                let _ = msg.tx.try_send(CentralToAdminMsg::LeaderChanged(info));
            }
        }
    }
}
impl Handler<ActMsgAdminDisconnected> for CentralServer {
    type Result = ();
    /// Maneja la desconexión de un administrador.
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
            let ver_rel = self.next_version();
            self.replicate_if_leader(CentralReplicationMsg::ReleaseLock {
                version: ver_rel,
                resource: resource.clone(),
            });

            if let Some(queue) = self.lock_wait_queue.get_mut(&resource) {
                if let Some(next_in_line) = queue.pop_front() {
                    let next_admin_id = next_in_line.admin_id;
                    println!(
                        "[Central {}] Asignando lock de {:?} al siguiente administrator en cola: {}",
                        self.id, resource, next_admin_id
                    );
                    self.locked_resources
                        .insert(resource.clone(), next_admin_id);
                    let ver_grant = self.next_version();
                    self.replicate_if_leader(CentralReplicationMsg::GrantLock {
                        version: ver_grant,
                        resource: resource.clone(),
                        owner_admin: next_admin_id,
                    });

                    if let Some(admin_conn) = self.active_admins.get(&next_admin_id) {
                        if admin_conn
                            .try_send(CentralToAdminMsg::LockGranted(MsgAdminLockGranted {
                                resource,
                            }))
                            .is_err()
                        {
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

    /// Maneja las solicitudes de los administradores.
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
                "[Central {}] Advertencia: Mensaje de administrator {} no registrado, ignorando.",
                self.id, admin_id
            );
            return;
        };
        let admin_tx = admin_tx.clone();

        // Redirección: este nodo no es líder
        if !self.is_leader {
            if let Some(leader_id) = self.leader_id {
                if let Some(addr) = self.get_listen_addr_by_id(leader_id) {
                    let _ = admin_tx.try_send(CentralToAdminMsg::NotLeader {
                        leader_id: leader_id as u32,
                        leader_addr: addr.to_string(),
                    });
                    return;
                }
            }
        }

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

    /// Maneja los reportes bulk de los subservidores.
    fn handle(&mut self, msg: MsgReportBulk, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_leader {
            if let Some(leader_id) = self.leader_id {
                if let Some(addr) = self.get_listen_addr_by_id(leader_id) {
                    if let Some(tx) = self.active_subservers.get(&(msg.subserver_id as u32)) {
                        let _ = tx.try_send(CentralToSubserverMsg::NotLeader {
                            leader_id: leader_id as u32,
                            leader_addr: addr.to_string(),
                        });
                    }
                }
            }
            return;
        }
        let subserver_id = msg.subserver_id;
        let bulk_id = msg.bulk_id;
        let mut success = true;
        let mut repl_bulks: HashMap<usize, u64> = HashMap::new();

        let mut total_delta: u64 = 0;

        for (card_id, charge_amount) in msg.bulks {
            if let Some(card_data) = self.all_cards.get_mut(&card_id) {
                card_data.current_spent += charge_amount;
                total_delta += charge_amount;
                repl_bulks
                    .entry(card_id)
                    .and_modify(|v| *v += charge_amount)
                    .or_insert(charge_amount);
                self.db_addr
                    .do_send(MsgPersistEvent(DbEvent::BalanceUpdated {
                        card_id,
                        amount: charge_amount,
                    }));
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
                success = true;
            }
        }
        if !repl_bulks.is_empty() {
            let ver = self.next_version();
            self.replicate_if_leader(CentralReplicationMsg::ApplyBulkSpend {
                version: ver,
                bulks: repl_bulks,
            });
        }
        if let Some(tx) = self.active_subservers.get(&(subserver_id as u32)) {
            let ack_msg = CentralToSubserverMsg::BulkAck(MsgBulkAck {
                subserver_id: subserver_id as u32,
                bulk_id,
                success,
            });
            if tx.try_send(ack_msg).is_err() {
                println!(
                    "[Central {}] Error enviando BulkAck ID {} a Subservidor {} (canal lleno).",
                    self.id, bulk_id, subserver_id
                );
            }
        }
        if total_delta > 0 {
            self.broadcast_accumulator += total_delta as usize;
            self.check_and_broadcast_accumulated();
        }
    }
}

impl Handler<MsgBalanceCheckQuery> for CentralServer {
    type Result = ();

    /// Maneja las consultas de verificación de saldo de los subservidores.
    fn handle(&mut self, msg: MsgBalanceCheckQuery, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_leader {
            if let Some(leader_id) = self.leader_id {
                if let Some(addr) = self.get_listen_addr_by_id(leader_id) {
                    if let Some(sub_tx) = self.active_subservers.get(&msg.subserver_id) {
                        let _ = sub_tx.try_send(CentralToSubserverMsg::NotLeader {
                            leader_id: leader_id as u32,
                            leader_addr: addr.to_string(),
                        });
                    }
                    return;
                }
            }
            // Si no conocemos líder, no respondemos -> subservidor reintentará
        }
        let mut approved = false;
        let mut reason = Some("Tarjeta no encontrada".to_string());
        let mut cache_data: Option<FullCardData> = None;

        let mut replicate_single: Option<(usize, u64)> = None;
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
                replicate_single = Some((msg.card_id, msg.amount_price));
            } else {
                reason = Some(format!(
                    "Límite individual excedido ({} > {})",
                    estimated_spent, card.individual_limit_price
                ));
            }
            cache_data = Some(card.clone().into());
        }
        if let Some((cid, amt)) = replicate_single {
            let mut one = HashMap::new();
            one.insert(cid, amt);
            let ver = self.next_version();

            self.db_addr
                .do_send(MsgPersistEvent(DbEvent::BalanceUpdated {
                    card_id: cid,
                    amount: amt,
                }));
            self.replicate_if_leader(CentralReplicationMsg::ApplyBulkSpend {
                version: ver,
                bulks: one,
            });

            self.broadcast_accumulator += amt as usize;
            self.check_and_broadcast_accumulated();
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

    /// Maneja la notificación de un nuevo líder.
    fn handle(&mut self, msg: MsgCoordinator, _ctx: &mut Context<Self>) -> Self::Result {
        let leader_id = msg.leader_id;
        println!(
            "[Central {}] Notificación recibida: Subservidor {} es el nuevo LÍDER.",
            self.id, leader_id
        );

        let Some(leader_tx) = self.active_subservers.get(&leader_id) else {
            println!(
                "[Central {}] Advertencia: Nuevo líder {} notificó, pero no se encontró en 'active_subservers'.",
                self.id, leader_id
            );
            return;
        };

        println!(
            "[Central {}] Enviando snapshot de caché de {} tarjetas al nuevo LÍDER {}...",
            self.id,
            self.all_cards.len(),
            leader_id
        );

        let mut all_cards_map: HashMap<usize, FullCardData> = HashMap::new();
        for (card_id, card_data) in &self.all_cards {
            all_cards_map.insert(*card_id, card_data.clone().into());
        }

        let bulk_msg = CentralToSubserverMsg::GlobalCacheBulkUpdate(MsgGlobalCacheBulkUpdate {
            all_cards: all_cards_map,
        });

        if let Err(e) = leader_tx.try_send(bulk_msg) {
            println!(
                "[Central {}] Error enviando GlobalCacheBulkUpdate al LÍDER {}: {}",
                self.id, leader_id, e
            );
        } else {
            println!(
                "[Central {}] Sincronización de caché inicial para LÍDER {} completada.",
                self.id, leader_id
            );
        }
    }
}

impl Handler<ActMsgRegisterCentralPeer> for CentralServer {
    type Result = ();
    /// Maneja el registro de un peer central.
    fn handle(&mut self, msg: ActMsgRegisterCentralPeer, ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Central {}] Peer central {} registrado.",
            self.id, msg.peer_id
        );
        self.active_peers.insert(msg.peer_id, msg.tx);
        if self.leader_id.is_none() {
            ctx.run_later(std::time::Duration::from_millis(200), |act, ctx| {
                if act.leader_id.is_none() {
                    act.start_election(ctx);
                }
            });
        }
    }
}

impl Handler<ActMsgCentralPeerDisconnected> for CentralServer {
    type Result = ();

    /// Maneja la desconexión de un peer central.
    fn handle(
        &mut self,
        msg: ActMsgCentralPeerDisconnected,
        ctx: &mut Context<Self>,
    ) -> Self::Result {
        println!(
            "[Central {}] Peer central {} desconectado.",
            self.id, msg.peer_id
        );
        self.active_peers.remove(&msg.peer_id);
        if Some(msg.peer_id as usize) == self.leader_id {
            println!(
                "[Central {}] Líder desconectado → iniciar elección.",
                self.id
            );
            self.start_election(ctx);
        }
    }
}

impl Handler<ActMsgElectionTimeout> for CentralServer {
    type Result = ();
    /// Maneja el timeout de elección.
    fn handle(&mut self, _msg: ActMsgElectionTimeout, ctx: &mut Context<Self>) -> Self::Result {
        if self.waiting_for_ok {
            self.become_leader(ctx);
        } else {
            println!(
                "[Central {}] Timeout elección pero no esperaba OKs.",
                self.id
            );
        }
    }
}

impl Handler<ActMsgPeerMessage> for CentralServer {
    type Result = ();
    /// Maneja los mensajes peer-to-peer.
    fn handle(&mut self, msg: ActMsgPeerMessage, ctx: &mut Context<Self>) -> Self::Result {
        if !matches!(msg.msg, PeerToPeerMsg::Ping(_) | PeerToPeerMsg::Pong(_)) {
            println!(
                "[Central {}] Mensaje peer {}: {:?}",
                self.id, msg.peer_id, msg.msg
            );
        }
        match msg.msg {
            PeerToPeerMsg::Election(id) => {
                if id < self.id as u32 {
                    if let Some(tx) = self.active_peers.get(&id) {
                        tx.try_send(CentralPeerWireMsg::Peer(PeerToPeerMsg::Ok(self.id as u32)))
                            .ok();
                    }
                    if self.is_leader {
                        if let Some(tx) = self.active_peers.get(&id) {
                            tx.try_send(CentralPeerWireMsg::Peer(PeerToPeerMsg::Coordinator(
                                self.id as u32,
                            )))
                            .ok();
                        }
                        return;
                    }
                }
                self.start_election(ctx);
            }
            PeerToPeerMsg::Ok(_) => {
                self.waiting_for_ok = false;
                self.is_leader = false;
            }
            PeerToPeerMsg::Coordinator(id) => {
                println!("[Central {}] Nuevo líder anunciado: {}", self.id, id);
                self.leader_id = Some(id as usize);
                self.is_leader = id == self.id as u32;
                self.waiting_for_ok = false;
                // Notificar a clientes el nuevo líder
                if let Some(addr) = self.get_listen_addr_by_id(id as usize) {
                    let info = MsgNewLeader {
                        new_leader_id: id,
                        new_leader_addr: addr.to_string(),
                    };
                    for (sid, tx) in &self.active_subservers {
                        let _ = tx.try_send(CentralToSubserverMsg::NewLeader(info.clone()));
                        println!(
                            "[Central {}] Anunciando nuevo líder a Subservidor {}",
                            self.id, sid
                        );
                    }
                    for (aid, tx) in &self.active_admins {
                        let _ = tx.try_send(CentralToAdminMsg::LeaderChanged(info.clone()));
                        println!(
                            "[Central {}] Anunciando nuevo líder a Admin {}",
                            self.id, aid
                        );
                    }
                }
            }
            _ => {}
        }
    }
}

impl Handler<ActMsgApplyReplication> for CentralServer {
    type Result = ();
    /// Maneja la aplicación de mensajes de replicación.
    fn handle(&mut self, msg: ActMsgApplyReplication, _ctx: &mut Context<Self>) -> Self::Result {
        self.apply_replication(msg.0);
    }
}

impl Handler<ActMsgSendToCentralPeer> for CentralServer {
    type Result = ();
    /// Maneja el envío de mensajes a todos los peers centrales.
    fn handle(&mut self, msg: ActMsgSendToCentralPeer, _ctx: &mut Context<Self>) -> Self::Result {
        for tx in self.active_peers.values() {
            tx.try_send(CentralPeerWireMsg::Peer(msg.0.clone())).ok();
        }
    }
}

impl Handler<ActMsgQueryLeader> for CentralServer {
    type Result = Option<usize>;
    /// Maneja la consulta del líder actual.
    fn handle(&mut self, _msg: ActMsgQueryLeader, _ctx: &mut Context<Self>) -> Self::Result {
        self.leader_id
    }
}

#[derive(Message)]
#[rtype(result = "bool")]
/// Consulta si existe un administrador con el ID dado.
pub struct ActMsgQueryHasAdmin(pub u32);

impl Handler<ActMsgQueryHasAdmin> for CentralServer {
    type Result = bool;
    /// Maneja la consulta de existencia de un administrador.
    fn handle(&mut self, msg: ActMsgQueryHasAdmin, _ctx: &mut Context<Self>) -> Self::Result {
        self.active_admins.contains_key(&msg.0)
    }
}

#[derive(Message)]
#[rtype(result = "bool")]
/// Consulta si existe un subservidor con el ID dado.
pub struct ActMsgQueryHasSubserver(pub u32);

impl Handler<ActMsgQueryHasSubserver> for CentralServer {
    type Result = bool;
    /// Maneja la consulta de existencia de un subservidor.
    fn handle(&mut self, msg: ActMsgQueryHasSubserver, _ctx: &mut Context<Self>) -> Self::Result {
        self.active_subservers.contains_key(&msg.0)
    }
}

/// Lanza el servidor unificado que maneja conexiones entrantes.
async fn launch_unified_server(
    id: usize,
    central_addr: Addr<CentralServer>,
    listen_addr: SocketAddr,
) {
    let listener = match TcpListener::bind(listen_addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("[Central {id}] Error al bindear en {}: {}", listen_addr, e);
            return;
        }
    };

    println!("[Central {id}] Servidor escuchando en {}", listen_addr);

    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                println!("[Central {id}] Nueva conexión entrante desde {}", peer);
                let central_clone = central_addr.clone();
                actix::spawn(async move {
                    handle_incoming_connection(id, central_clone, stream).await;
                });
            }
            Err(e) => {
                eprintln!("[Central {id}] Error al aceptar conexión: {}", e);
            }
        }
    }
}

/// Maneja una conexión entrante y realiza el handshake.
async fn handle_incoming_connection(
    id: usize,
    central_addr: Addr<CentralServer>,
    mut stream: TcpStream,
) {
    let len = match stream.read_u32().await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("[Central {id}] Error leyendo longitud del handshake: {}", e);
            return;
        }
    };

    let mut buf = vec![0u8; len as usize];
    if let Err(e) = stream.read_exact(&mut buf).await {
        eprintln!("[Central {id}] Error leyendo payload handshake: {}", e);
        return;
    }

    match bincode::deserialize::<MsgHandshakeCentralServer>(&buf) {
        Ok(handshake) => {
            println!(
                "[Central {id}] Handshake recibido: client_type={:?} id={}",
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

                    central_addr.do_send(ActMsgRegisterAdmin { admin_id, tx });

                    let (reader, writer) = stream.into_split();

                    run_admin_connection_loop(admin_id, central_addr.clone(), rx, reader, writer)
                        .await;

                    central_addr.do_send(ActMsgAdminDisconnected { admin_id });
                }
                CentralServerClientType::CentralPeer => {
                    let peer_id = handshake.id;
                    let (tx, rx) = mpsc::channel(100);
                    central_addr.do_send(ActMsgRegisterCentralPeer { peer_id, tx });
                    let (reader, writer) = stream.into_split();
                    run_peer_connection_loop(peer_id, central_addr.clone(), rx, reader, writer)
                        .await;
                    central_addr.do_send(ActMsgCentralPeerDisconnected { peer_id });
                }
            }
        }
        Err(e) => {
            eprintln!("[Central {id}] Error deserializando handshake: {}", e);
        }
    }
}

/// Lanza un conector para un peer central específico.
async fn launch_peer_connector(
    central_id: usize,
    cerebro_addr: Addr<CentralServer>,
    peer_info: ProcesoInfo,
) {
    let peer_id = peer_info.id as u32;
    let peer_addr: SocketAddr = match format!("{}:{}", peer_info.ip, peer_info.port).parse() {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!(
                "[Central {} PeerConn->{}] IP/Puerto inválido: {}",
                central_id, peer_id, e
            );
            return;
        }
    };

    loop {
        println!(
            "[Central {} PeerConn->{}] Intentando conectar a {}...",
            central_id, peer_id, peer_addr
        );
        match TcpStream::connect(peer_addr).await {
            Ok(mut stream) => {
                let handshake = MsgHandshakeCentralServer {
                    client_type: CentralServerClientType::CentralPeer,
                    id: central_id as u32,
                };
                if let Ok(payload) = bincode::serialize(&handshake) {
                    let len = payload.len() as u32;
                    if stream.write_u32(len).await.is_err()
                        || stream.write_all(&payload).await.is_err()
                        || stream.flush().await.is_err()
                    {
                        println!(
                            "[Central {} PeerConn->{}] Error enviando handshake.",
                            central_id, peer_id
                        );
                        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                        continue;
                    }
                } else {
                    println!(
                        "[Central {} PeerConn->{}] Error serializando handshake.",
                        central_id, peer_id
                    );
                    return;
                }
                println!(
                    "[Central {} PeerConn->{}] Conectado y handshake enviado.",
                    central_id, peer_id
                );
                let (tx, rx) = mpsc::channel(100);
                cerebro_addr.do_send(ActMsgRegisterCentralPeer { peer_id, tx });
                let (reader, writer) = stream.into_split();
                run_peer_connection_loop(
                    central_id as u32,
                    cerebro_addr.clone(),
                    rx,
                    reader,
                    writer,
                )
                .await;
                cerebro_addr.do_send(ActMsgCentralPeerDisconnected { peer_id });
            }
            Err(e) => {
                println!(
                    "[Central {} PeerConn->{}] Error al conectar: {}. Reintentando en 5s...",
                    central_id, peer_id, e
                );
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

/// Ejecuta el bucle de conexión para un peer central.
async fn run_peer_connection_loop(
    my_id: u32,
    central_addr: Addr<CentralServer>,
    mut mpsc_rx: Receiver<CentralPeerWireMsg>,
    mut reader: OwnedReadHalf,
    mut writer: OwnedWriteHalf,
) {
    println!("[CentralPeerLoop {}] Iniciado.", my_id);
    let mut last_pong_received = Instant::now();
    let mut ping_timer = interval(std::time::Duration::from_secs(10));
    let mut pong_timeout_timer = interval(std::time::Duration::from_secs(5));
    loop {
        tokio::select! {
            Some(msg_to_send) = mpsc_rx.recv() => {
                if let Ok(payload) = bincode::serialize(&msg_to_send) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                        println!("[CentralPeerLoop {}] Error escribiendo payload; desconectando.", my_id);
                        break;
                    }
                }
            }
            read_result = reader.read_u32() => {
                match read_result {
                    Ok(len) if len > 0 => {
                        let mut buf = vec![0u8; len as usize];
                        if reader.read_exact(&mut buf).await.is_err() { println!("[CentralPeerLoop {}] Error leyendo payload; desconectando.", my_id); break; }
                        match bincode::deserialize::<CentralPeerWireMsg>(&buf) {
                            Ok(CentralPeerWireMsg::Peer(PeerToPeerMsg::Ping(peer_id))) => {
                                last_pong_received = Instant::now();
                                let pong = CentralPeerWireMsg::Peer(PeerToPeerMsg::Pong(my_id));
                                if let Ok(payload) = bincode::serialize(&pong) {
                                    let len = payload.len() as u32;
                                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() { println!("[CentralPeerLoop {}] Error enviando Pong; desconectando.", my_id); break; }
                                }
                                central_addr.do_send(ActMsgPeerMessage { peer_id, msg: PeerToPeerMsg::Ping(peer_id) });
                            }
                            Ok(CentralPeerWireMsg::Peer(PeerToPeerMsg::Pong(peer_id))) => {
                                last_pong_received = Instant::now();
                                central_addr.do_send(ActMsgPeerMessage { peer_id, msg: PeerToPeerMsg::Pong(peer_id) });
                            }
                            Ok(CentralPeerWireMsg::Peer(msg)) => {
                                let peer_id_extracted = match &msg {
                                    PeerToPeerMsg::Election(id) => *id,
                                    PeerToPeerMsg::Ok(id) => *id,
                                    PeerToPeerMsg::Coordinator(id) => *id,
                                    PeerToPeerMsg::Ping(id) => *id,
                                    PeerToPeerMsg::Pong(id) => *id,
                                    PeerToPeerMsg::ReadLoopFailed() => my_id,
                                };
                                central_addr.do_send(ActMsgPeerMessage { peer_id: peer_id_extracted, msg });
                            }
                            Ok(CentralPeerWireMsg::Repl(rep)) => {
                                central_addr.do_send(ActMsgApplyReplication(rep));
                            }
                            Err(e) => println!("[CentralPeerLoop {}] Error deserializando CentralPeerWireMsg: {}", my_id, e),
                        }
                    }
                    _ => { println!("[CentralPeerLoop {}] Conexión cerrada por peer.", my_id); break; }
                }
            }
            _ = ping_timer.tick() => {
                let ping = CentralPeerWireMsg::Peer(PeerToPeerMsg::Ping(my_id));
                if let Ok(payload) = bincode::serialize(&ping) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() { println!("[CentralPeerLoop {}] Error enviando Ping; desconectando.", my_id); break; }
                }
            }
            _ = pong_timeout_timer.tick() => {
                if last_pong_received.elapsed() > std::time::Duration::from_secs(15) {
                    println!("[CentralPeerLoop {}] Timeout de Pong; desconectando.", my_id);
                    break;
                }
            }
        }
    }
    println!("[CentralPeerLoop {}] Detenido.", my_id);
}

/// Ejecuta el bucle de conexión para un administrador.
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
                        println!("[AdminLoop {}] Conexión cerrada por administrator.", admin_id);
                        break;
                    }
                }
            }
        }
    }
    println!("[AdminLoop {}] Detenido.", admin_id);
}

/// Ejecuta el bucle de conexión para un subservidor.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ProcesoInfo;
    use crate::utils::messages::ActMsgQueryLeader;
    use std::net::Ipv4Addr;

    fn mk_proc(id: usize, role: &str, port: u16) -> ProcesoInfo {
        ProcesoInfo {
            id,
            role: role.to_string(),
            ip: Ipv4Addr::new(127, 0, 0, 1),
            port,
        }
    }

    #[actix_rt::test]
    /// Prueba la aplicación de mensajes de replicación completos e incrementales.
    async fn apply_replication_full_and_incrementals() {
        let mut map = HashMap::new();
        map.insert(1, mk_proc(1, "central_server", 18001));
        let mut cs = CentralServer::new(1, map).unwrap();

        let mut companies = HashMap::new();
        let mut cards = HashMap::new();
        companies.insert(
            10,
            CentralCompanyData {
                global_limit_price: 5000,
                current_global_spent: 0,
                cards_in_company: HashSet::new(),
            },
        );
        cards.insert(
            100,
            CentralCardData {
                company_id: 10,
                individual_limit_price: 1000,
                current_spent: 0,
                soft_limit: 800,
                hard_limit: 1000,
            },
        );
        let snap = CentralReplicationMsg::FullSnapshot {
            version: 1,
            companies: companies.clone(),
            cards: cards.clone(),
            locked: HashMap::new(),
        };
        cs.apply_replication(snap);
        assert_eq!(cs.state_version, 1);
        assert_eq!(cs.all_companies.len(), 1);
        assert_eq!(cs.all_cards.len(), 1);

        // incrementa el limite de la tarjeta
        cs.apply_replication(CentralReplicationMsg::ApplyCardLimitUpdate {
            version: 2,
            card_id: 100,
            new_limit: 1500,
        });
        assert_eq!(cs.state_version, 2);
        assert_eq!(cs.all_cards.get(&100).unwrap().individual_limit_price, 1500);

        // incrementa el limite de la empresa
        cs.apply_replication(CentralReplicationMsg::ApplyCompanyLimitUpdate {
            version: 3,
            company_id: 10,
            new_limit: 9000,
        });
        assert_eq!(cs.state_version, 3);
        assert_eq!(cs.all_companies.get(&10).unwrap().global_limit_price, 9000);

        // incrementa el gasto bulk
        let mut bulks = HashMap::new();
        bulks.insert(100, 200);
        cs.apply_replication(CentralReplicationMsg::ApplyBulkSpend { version: 4, bulks });
        assert_eq!(cs.state_version, 4);
        assert_eq!(cs.all_cards.get(&100).unwrap().current_spent, 200);

        // locks
        let res = LockedResource::Company(10);
        cs.apply_replication(CentralReplicationMsg::GrantLock {
            version: 5,
            resource: res.clone(),
            owner_admin: 77,
        });
        assert_eq!(cs.locked_resources.get(&res), Some(&77));
        cs.apply_replication(CentralReplicationMsg::ReleaseLock {
            version: 6,
            resource: res.clone(),
        });
        assert!(cs.locked_resources.get(&res).is_none());
    }

    #[actix_rt::test]
    /// Prueba el algoritmo de elección Bully.
    async fn bully_election_highest_id_becomes_leader() {
        // Creamos un mapa con 3 servidores centrales con diferentes IDs
        let mut base: HashMap<usize, ProcesoInfo> = HashMap::new();
        base.insert(1, mk_proc(1, "central_server", 18101));
        base.insert(6, mk_proc(6, "central_server", 18106));
        base.insert(7, mk_proc(7, "central_server", 18107));

        let cs1 = CentralServer::new(1, base.clone()).unwrap().start();
        let cs6 = CentralServer::new(6, base.clone()).unwrap().start();
        let cs7 = CentralServer::new(7, base.clone()).unwrap().start();

        // Esperar un tiempo para conectores + elección (delay inicial 5s + margen)
        actix_rt::time::sleep(std::time::Duration::from_secs(7)).await;

        let l1 = cs1.send(ActMsgQueryLeader).await.unwrap();
        let l6 = cs6.send(ActMsgQueryLeader).await.unwrap();
        let l7 = cs7.send(ActMsgQueryLeader).await.unwrap();

        assert_eq!(l1, Some(7));
        assert_eq!(l6, Some(7));
        assert_eq!(l7, Some(7));
    }

    #[actix_rt::test]
    /// Prueba la redirección de requests cuando el servidor no es líder.
    async fn redirect_notleader_admin_and_subserver() {
        let mut base: HashMap<usize, ProcesoInfo> = HashMap::new();
        base.insert(2, mk_proc(2, "central_server", 18112));
        base.insert(9, mk_proc(9, "central_server", 18119)); // Este tendria que ser lider

        let cs2 = CentralServer::new(2, base.clone()).unwrap().start(); // replica, luego de la eleccion
        let _cs9 = CentralServer::new(9, base.clone()).unwrap().start(); // lider candidato

        // Registrar administrator y subservidor en la replica (2)
        use tokio::sync::mpsc::channel;
        let (admin_tx, mut admin_rx) = channel(10);
        cs2.do_send(ActMsgRegisterAdmin {
            admin_id: 500,
            tx: admin_tx,
        });
        let (sub_tx, mut sub_rx) = channel(10);
        cs2.do_send(ActMsgRegisterSubserver {
            subserver_id: 700,
            tx: sub_tx,
        });

        // Esperar elección (delay inicial 5s + margen)
        actix_rt::time::sleep(std::time::Duration::from_secs(7)).await;
        let leader_2 = cs2.send(ActMsgQueryLeader).await.unwrap();
        assert_eq!(leader_2, Some(9)); // confirmar que la replica reconoce líder 9

        // Drenar mensajes previos (LeaderChanged/NewLeader) antes de probar redirección
        while let Ok(res) =
            tokio::time::timeout(std::time::Duration::from_millis(50), admin_rx.recv()).await
        {
            if res.is_none() {
                break;
            }
        }
        while let Ok(res) =
            tokio::time::timeout(std::time::Duration::from_millis(50), sub_rx.recv()).await
        {
            if res.is_none() {
                break;
            }
        }

        // Enviar request administrator a la replica -> debe responder NotLeader
        cs2.do_send(ActMsgAdminRequest(AdminToCentralMsg::RequestData(
            MsgAdminRequestData {
                admin_id: 500,
                company_id: 999,
            },
        )));
        let admin_msg = tokio::time::timeout(std::time::Duration::from_secs(2), admin_rx.recv())
            .await
            .expect("timeout administrator recv")
            .expect("administrator channel closed");
        match admin_msg {
            CentralToAdminMsg::NotLeader { leader_id, .. } => assert_eq!(leader_id, 9),
            _ => panic!("Esperaba NotLeader"),
        }

        // Enviar query de balance a la replica -> debe responder NotLeader
        cs2.do_send(MsgBalanceCheckQuery {
            subserver_id: 700,
            card_id: 12345,
            transaction_id: 1,
            station_id: 42,
            amount_price: 10,
        });
        let sub_msg = tokio::time::timeout(std::time::Duration::from_secs(2), sub_rx.recv())
            .await
            .expect("timeout sub recv")
            .expect("sub channel closed");
        match sub_msg {
            CentralToSubserverMsg::NotLeader { leader_id, .. } => assert_eq!(leader_id, 9),
            _ => panic!("Esperaba NotLeader para subservidor"),
        }
    }

    #[actix_rt::test]
    /// Prueba la difusión de cambios de líder a los clientes.
    async fn broadcast_leader_change_to_clients() {
        let mut base: HashMap<usize, ProcesoInfo> = HashMap::new();
        base.insert(3, mk_proc(3, "central_server", 18113));
        base.insert(11, mk_proc(11, "central_server", 18111)); // líder esperado

        let cs3 = CentralServer::new(3, base.clone()).unwrap().start();
        let cs11 = CentralServer::new(11, base.clone()).unwrap().start();

        // Registrar administrator y subservidor en ambos nodos ANTES de la elección
        use tokio::sync::mpsc::channel;
        let (admin_tx_3, mut admin_rx_3) = channel(10);
        cs3.do_send(ActMsgRegisterAdmin {
            admin_id: 800,
            tx: admin_tx_3,
        });
        let (sub_tx_3, mut sub_rx_3) = channel(10);
        cs3.do_send(ActMsgRegisterSubserver {
            subserver_id: 801,
            tx: sub_tx_3,
        });

        let (admin_tx_11, mut admin_rx_11) = channel(10);
        cs11.do_send(ActMsgRegisterAdmin {
            admin_id: 900,
            tx: admin_tx_11,
        });
        let (sub_tx_11, mut sub_rx_11) = channel(10);
        cs11.do_send(ActMsgRegisterSubserver {
            subserver_id: 901,
            tx: sub_tx_11,
        });

        // Esperar elección
        actix_rt::time::sleep(std::time::Duration::from_secs(7)).await;
        let leader_3 = cs3.send(ActMsgQueryLeader).await.unwrap();
        let leader_11 = cs11.send(ActMsgQueryLeader).await.unwrap();
        assert_eq!(leader_3, Some(11));
        assert_eq!(leader_11, Some(11));

        // Cada nodo debe haber enviado broadcast a SUS clientes
        // Replica (3) debe haber recibido LeaderChanged y NewLeader en sus canales
        let mut saw_admin_leader_changed_3 = false;
        let mut saw_sub_new_leader_3 = false;
        while let Ok(Some(msg)) =
            tokio::time::timeout(std::time::Duration::from_millis(100), admin_rx_3.recv()).await
        {
            if let CentralToAdminMsg::LeaderChanged(info) = msg {
                if info.new_leader_id == 11 {
                    saw_admin_leader_changed_3 = true;
                    break;
                }
            }
        }
        while let Ok(Some(msg)) =
            tokio::time::timeout(std::time::Duration::from_millis(100), sub_rx_3.recv()).await
        {
            if let CentralToSubserverMsg::NewLeader(info) = msg {
                if info.new_leader_id == 11 {
                    saw_sub_new_leader_3 = true;
                    break;
                }
            }
        }
        assert!(
            saw_admin_leader_changed_3,
            "Follower admin no recibió LeaderChanged"
        );
        assert!(
            saw_sub_new_leader_3,
            "Follower subservidor no recibió NewLeader"
        );

        // Líder (11) también debe haber enviado broadcast a SUS clientes
        let mut saw_admin_leader_changed_11 = false;
        let mut saw_sub_new_leader_11 = false;
        while let Ok(Some(msg)) =
            tokio::time::timeout(std::time::Duration::from_millis(100), admin_rx_11.recv()).await
        {
            if let CentralToAdminMsg::LeaderChanged(info) = msg {
                if info.new_leader_id == 11 {
                    saw_admin_leader_changed_11 = true;
                    break;
                }
            }
        }
        while let Ok(Some(msg)) =
            tokio::time::timeout(std::time::Duration::from_millis(100), sub_rx_11.recv()).await
        {
            if let CentralToSubserverMsg::NewLeader(info) = msg {
                if info.new_leader_id == 11 {
                    saw_sub_new_leader_11 = true;
                    break;
                }
            }
        }
        assert!(
            saw_admin_leader_changed_11,
            "Líder admin no recibió LeaderChanged propio"
        );
        assert!(
            saw_sub_new_leader_11,
            "Líder subservidor no recibió NewLeader propio"
        );
    }
}
