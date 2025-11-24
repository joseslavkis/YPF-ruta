use crate::config::ProcesoInfo;
pub use crate::utils::messages::{
    ActMsgAddRetries, ActMsgBulkTimeout, ActMsgCentralConnected, ActMsgCentralDisconnected,
    ActMsgCentralForceReconnect, ActMsgCentralMessage, ActMsgElectionTimeout,
    ActMsgPeerDisconnected, ActMsgPeerMessage, ActMsgRegisterFailedNotifications,
    ActMsgRegisterPeer, ActMsgRegisterStation, ActMsgRetryNotifyStations, ActMsgSendToCentral,
    ActMsgSendToPeer, ActMsgSendToStation, ActMsgStationDisconnected, ActMsgStationOfflineSale,
    ActMsgStationPaymentRequest, CentralToSubserverMsg, MsgBalanceCheckQuery,
    MsgHandshakeCentralServer, MsgHandshakeStation, MsgHandshakeSubserver, MsgNewLeader,
    MsgPaymentRequest, MsgPaymentResponse, MsgReportBulk, PeerToPeerMsg, StationListenerClientType,
    StationToSubserverMsg, SubserverToCentralMsg, SubserverToStationMsg,
};
use crate::utils::messages::{
    ActMsgBulkRetry, ActMsgPeriodicStationCheck, ActMsgReportOfflineSalesBulk, MsgCoordinator,
    MsgGlobalCacheBulkUpdate, MsgOfflineAck,
};
use crate::utils::types::{
    BulkId, CentralServerClientType, FullCardData, OfflineBatchId, PendingBulk,
    SubserverClientType, BULK_ACK_TIMEOUT_SECS, BULK_MIN_AMOUNT, BULK_TIMEOUT_SECS,
    MAX_RETRY_DELAY, STATION_BROADCAST_THRESHOLD,
};
use actix::prelude::*;
use std::cmp::min;
use std::collections::HashMap;
use std::mem::take;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::time::{interval, Instant};

#[derive(Debug, Clone)]
/// Estructura para manejar reintentos de notificación a estaciones.
pub struct StationNotificationRetry {
    pub station_id: usize,
    pub station_addr: SocketAddr,
    pub retry_count: u32,
    pub last_attempt: Instant,
}

impl StationNotificationRetry {
    fn new(station_id: usize, station_addr: SocketAddr) -> Self {
        Self {
            station_id,
            station_addr,
            retry_count: 0,
            last_attempt: Instant::now(),
        }
    }

    /// Calcula el tiempo de espera antes del próximo reintento.
    fn next_delay(&self) -> Duration {
        match self.retry_count {
            0 => Duration::from_secs(5),
            1 => Duration::from_secs(10),
            2 => Duration::from_secs(20),
            3 => Duration::from_secs(30),
            _ => Duration::from_secs(60),
        }
    }

    /// Verifica si es momento de intentar nuevamente la notificación.
    fn should_retry(&self) -> bool {
        self.last_attempt.elapsed() >= self.next_delay()
    }
}

/// Actor que coordina las operaciones regionales entre estaciones y servidores centrales.
pub struct RegionalCoordinator {
    id: usize,
    map: HashMap<usize, ProcesoInfo>,
    card_cache: HashMap<usize, FullCardData>,
    unreported_spent: HashMap<usize, u64>,
    is_leader: bool,
    pending_risk_checks: HashMap<(u32, u64), MsgPaymentRequest>,
    leader_id: Option<usize>, //leader id entre los subservers
    active_stations: HashMap<u32, Sender<SubserverToStationMsg>>,
    active_peers: HashMap<u32, Sender<PeerToPeerMsg>>,
    waiting_for_ok: bool,
    pending_station_notifications: Vec<StationNotificationRetry>,
    central_connections: HashMap<usize, Sender<SubserverToCentralMsg>>,
    current_leader_id: Option<usize>, //leader id de los servers centrales
    pending_bulks: HashMap<BulkId, PendingBulk>,
    bulk_id_counter: BulkId,
    last_processed_batch_per_station: HashMap<u32, OfflineBatchId>,
    station_broadcast_accumulator: usize,
}

impl RegionalCoordinator {
    pub fn new(
        id: usize,
        map: HashMap<usize, ProcesoInfo>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        println!("[Coord. {}] (Cerebro): Creado", id);

        if !map.values().any(|info| info.role == "central_server") {
            let msg = format!(
                "[Coord. {}] Error: 'central_server' no encontrado en map.",
                id
            );
            eprintln!("{}", msg);
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                msg,
            )));
        }

        Ok(RegionalCoordinator {
            id,
            map,
            card_cache: HashMap::new(),
            unreported_spent: HashMap::new(),
            is_leader: false,
            pending_risk_checks: HashMap::new(),
            leader_id: None,
            active_stations: HashMap::new(),
            active_peers: HashMap::new(),
            waiting_for_ok: false,
            pending_station_notifications: Vec::new(),
            central_connections: HashMap::new(),
            current_leader_id: None,
            pending_bulks: HashMap::new(),
            bulk_id_counter: 1,
            last_processed_batch_per_station: HashMap::new(),
            station_broadcast_accumulator: 0,
        })
    }

    /// Obtiene la dirección de escucha del coordinador regional.
    fn get_my_listen_addr(&self) -> Option<SocketAddr> {
        let id_usize = self.id;
        self.map.get(&id_usize).and_then(|info| {
            format!("{}:{}", info.ip, info.port)
                .parse::<SocketAddr>()
                .ok()
        })
    }

    /// Envía un acuse de recibo de ventas offline a una estación específica.
    fn send_offline_ack(&mut self, station_id: u32, batch_id: u64) {
        if let Some(tx) = self.active_stations.get(&station_id) {
            let ack = SubserverToStationMsg::OfflineAck(MsgOfflineAck {
                station_id,
                batch_id,
            });
            let _ = tx.try_send(ack);
        }
    }

    /// Programa la verificación periódica de acuses de recibo de bulks enviados.
    fn schedule_bulk_ack_check(&self, ctx: &mut Context<Self>) {
        ctx.run_later(Duration::from_secs(5), |act, ctx| {
            ctx.address().do_send(ActMsgBulkRetry);
            act.schedule_bulk_ack_check(ctx);
        });
    }

    /// Asegura que exista una conexión dedicada al líder del servidor central.
    fn ensure_connection_to_leader(
        &mut self,
        leader_id: usize,
        addr: Option<SocketAddr>,
        ctx: &mut Context<Self>,
    ) {
        // Si ya existe una conexión, no hacer nada.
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

        println!(
            "[Coord {}] Lanzando conexión dedicada al nuevo líder Central {} en {}",
            self.id, leader_id, addr
        );

        let (tx, rx) = mpsc::channel(100);
        self.central_connections.insert(leader_id, tx);

        actix::spawn(launch_dedicated_central_connector(
            self.id,
            leader_id,
            addr,
            ctx.address(),
            rx,
        ));
    }

    /// Envía un mensaje al líder del servidor central.
    fn send_to_leader(&mut self, msg: SubserverToCentralMsg) {
        println!(
            "[Coord {}] Enviando mensaje al líder Central {:?}...",
            self.id, self.current_leader_id
        );
        if let Some(leader_id) = self.current_leader_id {
            if let Some(tx) = self.central_connections.get(&leader_id) {
                if tx.try_send(msg).is_ok() {
                    return;
                }
                println!(
                    "[Coord {}] Canal lleno o cerrado hacia líder {}",
                    self.id, leader_id
                );
            } else {
                println!(
                    "[Coord {}] Sé que el líder es {}, pero no tengo conexión con él.",
                    self.id, leader_id
                );
            }
        } else {
            println!(
                "[Coord {}] No puedo enviar mensaje: No conozco al líder actual.",
                self.id
            );
        }
    }

    /// Programa la verificación periódica de timeout de bulks enviados.
    fn schedule_bulk_timeout_check(&self, ctx: &mut Context<Self>) {
        ctx.run_later(Duration::from_secs(BULK_TIMEOUT_SECS), |act, ctx| {
            ctx.address().do_send(ActMsgBulkTimeout);
            act.schedule_bulk_timeout_check(ctx);
        });
    }

    /// Envía bulks acumulados si se cumplen las condiciones.
    fn send_bulk_if_needed(&mut self, force: bool) {
        if self.unreported_spent.is_empty() {
            return;
        }

        let total: u64 = self.unreported_spent.values().sum();
        if !force && total < BULK_MIN_AMOUNT {
            return;
        }

        let current_bulk_id = self.bulk_id_counter;
        self.bulk_id_counter += 1;
        let bulk_to_send = take(&mut self.unreported_spent);

        for (card_id, amount) in &bulk_to_send {
            if let Some(cache) = self.card_cache.get_mut(card_id) {
                cache.last_known_global_spent += amount;

                self.station_broadcast_accumulator += *amount as usize;
            }
        }

        if self.station_broadcast_accumulator >= STATION_BROADCAST_THRESHOLD {
            self.update_stations_cache();
        }

        let pending = PendingBulk {
            bulk_id: current_bulk_id,
            bulks: bulk_to_send.clone(),
            timestamp: Instant::now(),
        };
        self.pending_bulks.insert(current_bulk_id, pending);

        println!(
            "[Coord {}]: Enviando bulk ID {} al Servidor Central...",
            self.id, current_bulk_id
        );

        let bulk_msg = SubserverToCentralMsg::ReportBulk(MsgReportBulk {
            subserver_id: self.id,
            bulk_id: current_bulk_id,
            bulks: bulk_to_send,
        });

        self.send_to_leader(bulk_msg);
    }

    /// Inicia una elección Bully entre los coordinadores regionales.
    fn start_election(&mut self, ctx: &mut Context<Self>) {
        if self.waiting_for_ok {
            return;
        }

        println!("[Coord. {}] Iniciando elección Bully...", self.id);
        self.leader_id = None;
        let mut any_higher = false;

        let msg = PeerToPeerMsg::Election(self.id as u32);
        for (peer_id, peer_tx) in &self.active_peers {
            if *peer_id > self.id as u32 {
                if peer_tx.try_send(msg.clone()).is_ok() {
                    self.waiting_for_ok = true;
                    any_higher = true;
                } else {
                    println!(
                        "[Coord. {}] Error enviando Election a peer {}",
                        self.id, peer_id
                    );
                }
            }
        }

        if any_higher {
            ctx.run_later(Duration::from_secs(5), |_, ctx| {
                ctx.address().do_send(ActMsgElectionTimeout);
            });
        } else {
            self.become_leader(ctx);
        }
    }

    /// Convierte este coordinador en el líder y notifica a los demás.
    fn become_leader(&mut self, ctx: &mut Context<Self>) {
        println!("[Coord. {}] ¡Me convierto en LÍDER! Anunciando...", self.id);
        self.is_leader = true;
        self.leader_id = Some(self.id);

        let msg = PeerToPeerMsg::Coordinator(self.id as u32);
        for (peer_id, peer_tx) in &self.active_peers {
            if peer_tx.try_send(msg.clone()).is_err() {
                println!(
                    "[Coord. {}] Error anunciando liderazgo a peer {}",
                    self.id, peer_id
                );
            }
        }
        self.waiting_for_ok = false;
        self.notify_stations_new_leader(ctx);

        println!("[Coord. {}] Notificando al Servidor Central...", self.id);
        let central_msg = SubserverToCentralMsg::Coordinator(MsgCoordinator {
            leader_id: self.id as u32,
        });
        self.send_to_leader(central_msg);
    }

    /// Notifica a todas las estaciones sobre el nuevo líder coordinador.
    fn notify_stations_new_leader(&mut self, ctx: &mut Context<Self>) {
        let my_addr_str = if let Some(my_info) = self.map.get(&self.id) {
            format!("{}:{}", my_info.ip, my_info.port)
        } else {
            println!(
                "[Coord. {}] Advertencia: No se pudo obtener mi dirección.",
                self.id
            );
            return;
        };

        let new_leader_msg = MsgNewLeader {
            new_leader_id: self.id as u32,
            new_leader_addr: my_addr_str.clone(),
        };

        let stations_in_map: Vec<(usize, SocketAddr)> = self
            .map
            .iter()
            .filter(|(_, info)| info.role == "station")
            .filter_map(|(id, info)| {
                format!("{}:{}", info.ip, info.port)
                    .parse::<SocketAddr>()
                    .ok()
                    .map(|addr| (*id, addr))
            })
            .collect();

        if stations_in_map.is_empty() {
            println!("[Coord. {}] No hay estaciones para notificar.", self.id);
            return;
        }

        println!(
            "[Coord. {}] Notificando activamente a {} estaciones...",
            self.id,
            stations_in_map.len()
        );

        let coord_id = self.id;
        let msg = new_leader_msg.clone();
        let self_addr = ctx.address();

        actix::spawn(async move {
            let mut failed_stations = Vec::new();
            for (station_id, station_addr) in stations_in_map {
                if let Err(e) =
                    notify_station_new_leader(coord_id, station_id, station_addr, msg.clone()).await
                {
                    println!(
                        "[Coord. {}] Falló notificar Estación {}: {}",
                        coord_id, station_id, e
                    );
                    failed_stations.push((station_id, station_addr));
                }
            }
            if !failed_stations.is_empty() {
                self_addr.do_send(ActMsgRegisterFailedNotifications { failed_stations });
            }
        });
    }

    /// Función que se encarga de actualizar las caches de todas las estaciones
    fn update_stations_cache(&mut self) {
        println!("Propagando cache a todas las estaciones");
        let msg = SubserverToStationMsg::GlobalCacheBulkUpdate(MsgGlobalCacheBulkUpdate {
            all_cards: self.card_cache.clone(),
        });

        for tx in self.active_stations.values() {
            if tx.try_send(msg.clone()).is_err() {
                println!(
                    "[Coord {}] Error propagando caché a Estación (canal lleno).",
                    self.id
                );
            }
        }

        self.station_broadcast_accumulator = 0;
    }
}

/// Notifica a una estación específica sobre el nuevo líder coordinador.
async fn notify_station_new_leader(
    coord_id: usize,
    station_id: usize,
    station_addr: SocketAddr,
    msg: MsgNewLeader,
) -> Result<(), String> {
    let mut stream = TcpStream::connect(station_addr)
        .await
        .map_err(|e| format!("Error al conectar: {}", e))?;

    println!(
        "[Coord. {}] → Conectado a Estación {} en {} para notificar nuevo líder",
        coord_id, station_id, station_addr
    );

    let handshake = MsgHandshakeStation {
        client_type: StationListenerClientType::Coordinator(coord_id as u32),
    };

    let handshake_payload =
        bincode::serialize(&handshake).map_err(|e| format!("Serializar handshake: {}", e))?;

    let len = handshake_payload.len() as u32;
    stream
        .write_u32(len)
        .await
        .map_err(|e| format!("Enviar len handshake: {}", e))?;
    stream
        .write_all(&handshake_payload)
        .await
        .map_err(|e| format!("Enviar handshake: {}", e))?;

    let new_leader_wrapped = SubserverToStationMsg::NewLeader(msg);
    let payload = bincode::serialize(&new_leader_wrapped)
        .map_err(|e| format!("Serializar mensaje: {}", e))?;

    let len = payload.len() as u32;
    stream
        .write_u32(len)
        .await
        .map_err(|e| format!("Enviar len mensaje: {}", e))?;
    stream
        .write_all(&payload)
        .await
        .map_err(|e| format!("Enviar mensaje: {}", e))?;

    println!(
        "[Coord. {}] ✓ Notificación enviada a Estación {}",
        coord_id, station_id
    );
    drop(stream);
    Ok(())
}

impl Actor for RegionalCoordinator {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Coordinador Regional {}] (Cerebro): Iniciado.", self.id);

        let listen_addr = match self.get_my_listen_addr() {
            Some(addr) => addr,
            None => {
                eprintln!(
                    "[Coord. {}] Error: No se pudo obtener la dirección de escucha.",
                    self.id
                );
                ctx.stop();
                return;
            }
        };
        let self_addr = ctx.address();
        let coord_id = self.id;
        actix::spawn(async move {
            launch_unified_server(coord_id, self_addr, listen_addr).await;
        });

        let self_id = self.id;
        let cerebro_addr = ctx.address();

        for (peer_id_usize, info) in &self.map {
            if *peer_id_usize < self_id && info.role == "subservidor" {
                println!(
                    "[Coord. {}] Iniciando tarea de conexión P2P para peer {}",
                    self_id, peer_id_usize
                );
                let peer_info_clone = info.clone();
                let cerebro_clone = cerebro_addr.clone();
                actix::spawn(async move {
                    launch_peer_connector(self_id, cerebro_clone, peer_info_clone).await;
                });
            }
        }

        let cerebro_addr = ctx.address();

        for (srv_id, info) in &self.map {
            if info.role == "central_server" {
                let target_addr: SocketAddr = match format!("{}:{}", info.ip, info.port).parse() {
                    Ok(addr) => addr,
                    Err(e) => {
                        eprintln!(
                            "[Coord. {}] Error parseando dirección de Central {}: {}",
                            self.id, srv_id, e
                        );
                        continue;
                    }
                };

                let target_id = *srv_id;
                let my_id = self.id;

                let (tx, rx) = mpsc::channel(100);

                self.central_connections.insert(target_id, tx);

                println!(
                    "[Coord. {}] Lanzando conector dedicado a Central {} ({})",
                    my_id, target_id, target_addr
                );

                actix::spawn(launch_dedicated_central_connector(
                    my_id,
                    target_id,
                    target_addr,
                    cerebro_addr.clone(),
                    rx,
                ));
            }
        }

        self.schedule_bulk_timeout_check(ctx);
        self.schedule_bulk_ack_check(ctx);

        // 1. Iniciar reintentos de notificación a estaciones faltantes
        ctx.run_later(Duration::from_secs(1), |_, ctx| {
            ctx.address().do_send(ActMsgRetryNotifyStations);
        });

        // 2. Iniciar el Heartbeat (Chequeo Periódico) para detectar estaciones faltantes
        ctx.run_later(Duration::from_secs(5), |_, ctx| {
            ctx.address().do_send(ActMsgPeriodicStationCheck);
        });

        // 3. Iniciar elección si no hay líder conocido
        ctx.run_later(Duration::from_secs(5), |act, ctx| {
            if act.leader_id.is_none() {
                act.start_election(ctx);
            }
        });
    }
}

/// Lanza un servidor TCP unificado para aceptar conexiones de estaciones y otros coordinadores.
async fn launch_dedicated_central_connector(
    coord_id: usize,
    central_id: usize,
    central_addr: SocketAddr,
    cerebro_addr: Addr<RegionalCoordinator>,
    mut receiver: Receiver<SubserverToCentralMsg>,
) {
    let mut retry_delay = Duration::from_secs(1);

    loop {
        println!(
            "[Coord. {}] Conectando a Central {} en {}...",
            coord_id, central_id, central_addr
        );

        match TcpStream::connect(central_addr).await {
            Ok(stream) => {
                println!("[Coord. {}] Conectado a Central {}", coord_id, central_id);
                retry_delay = Duration::from_secs(1);
                let (mut reader, mut writer) = stream.into_split();

                let handshake = MsgHandshakeCentralServer {
                    client_type: CentralServerClientType::RegionalCoordinator,
                    id: coord_id as u32,
                };

                if let Ok(payload) = bincode::serialize(&handshake) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err()
                        || writer.write_all(&payload).await.is_err()
                        || writer.flush().await.is_err()
                    {
                        println!(
                            "[Coord. {}] Error enviando handshake a Central {}",
                            coord_id, central_id
                        );
                        tokio::time::sleep(retry_delay).await;
                        retry_delay = min(retry_delay * 2, MAX_RETRY_DELAY);
                        continue;
                    }
                }

                cerebro_addr.do_send(ActMsgCentralConnected);

                loop {
                    tokio::select! {
                        Some(msg) = receiver.recv() => {
                            if !handle_outgoing(coord_id, &mut writer, msg).await {
                                break;
                            }
                        }
                        should_close = handle_incoming(coord_id, &mut reader, &cerebro_addr) => {
                            if !should_close {
                                break;
                            }
                        }
                    }
                }
            }
            Err(e) => {
                println!(
                    "[Coord. {}] Error conectando a Central {}: {}. Reintentando en {:?}...",
                    coord_id, central_id, e, retry_delay
                );
            }
        }

        cerebro_addr.do_send(ActMsgCentralDisconnected { central_id });
        tokio::time::sleep(retry_delay).await;
        retry_delay = min(retry_delay * 2, MAX_RETRY_DELAY);
    }
}

/// Lanza un conector peer-to-peer hacia otro coordinador regional.
async fn launch_peer_connector(
    coord_id: usize,
    cerebro_addr: Addr<RegionalCoordinator>,
    peer_info: ProcesoInfo,
) {
    let peer_id = peer_info.id as u32;
    let peer_addr: SocketAddr = match format!("{}:{}", peer_info.ip, peer_info.port).parse() {
        Ok(addr) => addr,
        Err(_) => return,
    };

    loop {
        println!(
            "[Coord. {} PeerConn to {}]: Intentando conectar...",
            coord_id, peer_id
        );

        match TcpStream::connect(peer_addr).await {
            Ok(mut stream) => {
                let handshake = MsgHandshakeSubserver {
                    client_type: SubserverClientType::PeerSubserver,
                    id: coord_id as u32,
                };
                if let Ok(payload) = bincode::serialize(&handshake) {
                    let len = payload.len() as u32;
                    if stream.write_u32(len).await.is_err()
                        || stream.write_all(&payload).await.is_err()
                        || stream.flush().await.is_err()
                    {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                } else {
                    return;
                }

                println!("[Coord. {} PeerConn to {}]: Conectado.", coord_id, peer_id);

                let (tx, rx) = mpsc::channel(100);
                cerebro_addr.do_send(ActMsgRegisterPeer { peer_id, tx });

                let (reader, writer) = stream.into_split();

                run_peer_connection_loop(
                    coord_id as u32,
                    peer_id,
                    cerebro_addr.clone(),
                    rx,
                    reader,
                    writer,
                )
                .await;
            }
            Err(_) => {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
        cerebro_addr.do_send(ActMsgPeerDisconnected { peer_id });
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

/// Ejecuta el bucle de conexión peer-to-peer con otro coordinador regional.
async fn run_peer_connection_loop(
    my_id: u32,
    peer_id: u32,
    coordinator_addr: Addr<RegionalCoordinator>,
    mut mpsc_rx: Receiver<PeerToPeerMsg>,
    mut reader: tokio::net::tcp::OwnedReadHalf,
    mut writer: tokio::net::tcp::OwnedWriteHalf,
) {
    println!("[PeerLoop {} -> {}] Iniciado.", my_id, peer_id);
    let mut last_pong_received = Instant::now();
    let mut ping_timer = interval(Duration::from_secs(10));
    let mut pong_timeout_timer = interval(Duration::from_secs(5));

    loop {
        tokio::select! {
            Some(msg_to_send) = mpsc_rx.recv() => {
                if let Ok(payload) = bincode::serialize(&msg_to_send) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                        break;
                    }
                }
            }
            read_result = reader.read_u32() => {
                match read_result {
                    Ok(len) if len > 0 => {
                        let mut buf = vec![0u8; len as usize];
                        if reader.read_exact(&mut buf).await.is_err() { break; }
                        match bincode::deserialize::<PeerToPeerMsg>(&buf) {
                            Ok(PeerToPeerMsg::Ping(sender_id)) => {
                                let pong = PeerToPeerMsg::Pong(my_id);
                                if let Ok(payload) = bincode::serialize(&pong) {
                                    let len = payload.len() as u32;
                                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() { break; }
                                }
                                coordinator_addr.do_send(ActMsgPeerMessage { peer_id, msg: PeerToPeerMsg::Ping(sender_id) });
                            }
                            Ok(PeerToPeerMsg::Pong(_)) => {
                                last_pong_received = Instant::now();
                            }
                            Ok(msg) => {
                                coordinator_addr.do_send(ActMsgPeerMessage { peer_id, msg });
                            }
                            Err(_) => {}
                        }
                    }
                    _ => { break; }
                }
            }
            _ = ping_timer.tick() => {
                let ping = PeerToPeerMsg::Ping(my_id);
                if let Ok(payload) = bincode::serialize(&ping) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() { break; }
                }
            }
            _ = pong_timeout_timer.tick() => {
                if last_pong_received.elapsed() > Duration::from_secs(15) {
                    break;
                }
            }
        }
    }
    println!("[PeerLoop {} -> {}] Detenido.", my_id, peer_id);
}

/// Lanza un servidor TCP unificado para aceptar conexiones de estaciones y otros coordinadores.
async fn launch_unified_server(
    coord_id: usize,
    coordinator_addr: Addr<RegionalCoordinator>,
    listen_addr: SocketAddr,
) {
    let listener = match TcpListener::bind(listen_addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("[Coord. {}] Error bind: {}", coord_id, e);
            return;
        }
    };

    println!("[Coord. {}] Escuchando en {}", coord_id, listen_addr);

    loop {
        if let Ok((stream, _)) = listener.accept().await {
            let addr_clone = coordinator_addr.clone();
            actix::spawn(async move {
                handle_incoming_connection(coord_id, addr_clone, stream).await;
            });
        }
    }
}

/// Maneja una conexión entrante, diferenciando entre estaciones y peers.
async fn handle_incoming_connection(
    coord_id: usize,
    coordinator_addr: Addr<RegionalCoordinator>,
    mut stream: TcpStream,
) {
    let len = match stream.read_u32().await {
        Ok(l) => l,
        Err(_) => return,
    };

    let mut buf = vec![0u8; len as usize];
    if stream.read_exact(&mut buf).await.is_err() {
        return;
    }

    let handshake: MsgHandshakeSubserver = match bincode::deserialize(&buf) {
        Ok(msg) => msg,
        Err(_) => return,
    };

    match handshake.client_type {
        SubserverClientType::Station => {
            let station_id = handshake.id;
            let (tx, rx) = mpsc::channel(100);
            coordinator_addr.do_send(ActMsgRegisterStation { station_id, tx });
            let (reader, writer) = stream.into_split();
            run_station_connection_loop(station_id, coordinator_addr.clone(), rx, reader, writer)
                .await;
            coordinator_addr.do_send(ActMsgStationDisconnected { station_id });
        }
        SubserverClientType::PeerSubserver => {
            let peer_id = handshake.id;
            let (tx, rx) = mpsc::channel(100);
            coordinator_addr.do_send(ActMsgRegisterPeer { peer_id, tx });
            let (reader, writer) = stream.into_split();
            run_peer_connection_loop(
                coord_id as u32,
                peer_id,
                coordinator_addr.clone(),
                rx,
                reader,
                writer,
            )
            .await;
            coordinator_addr.do_send(ActMsgPeerDisconnected { peer_id });
        }
    }
}

/// Ejecuta el bucle de conexión con una estación.
async fn run_station_connection_loop(
    station_id: u32,
    coordinator_addr: Addr<RegionalCoordinator>,
    mut mpsc_rx: Receiver<SubserverToStationMsg>,
    mut reader: tokio::net::tcp::OwnedReadHalf,
    mut writer: tokio::net::tcp::OwnedWriteHalf,
) {
    loop {
        tokio::select! {
            Some(msg_to_send) = mpsc_rx.recv() => {
                if let Ok(payload) = bincode::serialize(&msg_to_send) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() { break; }
                }
            }
            read_result = reader.read_u32() => {
                 match read_result {
                    Ok(len) if len > 0 => {
                        let mut buf = vec![0u8; len as usize];
                        if reader.read_exact(&mut buf).await.is_err() { break; }
                        match bincode::deserialize::<StationToSubserverMsg>(&buf) {
                            Ok(StationToSubserverMsg::PaymentRequest(req)) => {
                                coordinator_addr.do_send(ActMsgStationPaymentRequest { station_id, request: req });
                            }
                            Ok(StationToSubserverMsg::ReportOfflineSalesBulk(report)) => {
                                coordinator_addr.do_send(ActMsgReportOfflineSalesBulk(report));
                            }
                            Err(_) => {}
                        }
                    }
                    _ => { break; }
                }
            }
        }
    }
}

/// Maneja el envío de mensajes salientes al servidor central.
async fn handle_outgoing(
    coord_id: usize,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    msg_to_send: SubserverToCentralMsg,
) -> bool {
    let payload = match bincode::serialize(&msg_to_send) {
        Ok(p) => p,
        Err(e) => {
            println!(
                "[Coord. {} CentralConn]: Error al serializar: {}",
                coord_id, e
            );
            return true;
        }
    };
    let len = payload.len() as u32;
    if writer.write_u32(len).await.is_err() {
        return false;
    }
    if writer.write_all(&payload).await.is_err() {
        return false;
    }
    true
}

/// Maneja la recepción de mensajes entrantes desde el servidor central.
async fn handle_incoming(
    coord_id: usize,
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    cerebro_addr: &Addr<RegionalCoordinator>,
) -> bool {
    match reader.read_u32().await {
        Ok(len) if len > 0 => {
            let mut buf = vec![0u8; len as usize];
            if reader.read_exact(&mut buf).await.is_err() {
                return false;
            }

            let msg_from_central = match bincode::deserialize::<CentralToSubserverMsg>(&buf) {
                Ok(msg) => msg,
                Err(_) => return true,
            };

            cerebro_addr.do_send(ActMsgCentralMessage(msg_from_central.clone()));

            match msg_from_central {
                CentralToSubserverMsg::NotLeader { .. }
                | CentralToSubserverMsg::NewLeader { .. } => {
                    println!(
                        "[Coord. {}] Info líder recibida. Manteniendo conexión.",
                        coord_id
                    );
                    true
                }
                _ => true,
            }
        }
        Ok(_) => false,
        Err(_) => false,
    }
}

impl Handler<ActMsgRegisterStation> for RegionalCoordinator {
    type Result = ();
    /// Maneja el registro de una estación.
    fn handle(&mut self, msg: ActMsgRegisterStation, _ctx: &mut Context<Self>) {
        println!(
            "[Coord. {}] Estación {} registrada.",
            self.id, msg.station_id
        );
        self.active_stations.insert(msg.station_id, msg.tx);
        self.pending_station_notifications
            .retain(|r| r.station_id != msg.station_id as usize);
    }
}

impl Handler<ActMsgPeriodicStationCheck> for RegionalCoordinator {
    type Result = ();
    /// Maneja el chequeo periódico de estaciones activas.
    fn handle(
        &mut self,
        _msg: ActMsgPeriodicStationCheck,
        ctx: &mut Context<Self>,
    ) -> Self::Result {
        if self.is_leader {
            let all_stations: Vec<(usize, SocketAddr)> = self
                .map
                .iter()
                .filter(|(_, info)| info.role == "station")
                .filter_map(|(id, info)| {
                    format!("{}:{}", info.ip, info.port)
                        .parse()
                        .ok()
                        .map(|a| (*id, a))
                })
                .collect();

            for (sid, addr) in all_stations {
                if !self.active_stations.contains_key(&(sid as u32)) {
                    if !self
                        .pending_station_notifications
                        .iter()
                        .any(|r| r.station_id == sid)
                    {
                        println!("[Coord. {}] Heartbeat: Estación {} desconectada. Agregando a cola de conexión.", self.id, sid);
                        self.pending_station_notifications
                            .push(StationNotificationRetry::new(sid, addr));
                    }
                }
            }
        }

        // Iniciar reintentos de notificación a estaciones faltantes
        ctx.run_later(Duration::from_secs(10), |_, ctx| {
            ctx.address().do_send(ActMsgPeriodicStationCheck);
        });
    }
}

impl Handler<ActMsgRegisterPeer> for RegionalCoordinator {
    type Result = ();
    /// Maneja el registro de un peer coordinador.
    fn handle(&mut self, msg: ActMsgRegisterPeer, ctx: &mut Context<Self>) {
        let is_first_peer = self.active_peers.is_empty();
        self.active_peers.entry(msg.peer_id).or_insert(msg.tx);

        if is_first_peer && self.leader_id.is_none() {
            ctx.run_later(Duration::from_millis(100), |act, ctx| {
                if act.leader_id.is_none() {
                    act.start_election(ctx);
                }
            });
        }
    }
}

impl Handler<ActMsgReportOfflineSalesBulk> for RegionalCoordinator {
    type Result = ();

    /// Maneja el reporte de ventas offline en bulk desde una estación.
    fn handle(
        &mut self,
        msg: ActMsgReportOfflineSalesBulk,
        _ctx: &mut Context<Self>,
    ) -> Self::Result {
        let report = msg.0;

        let last_id = *self
            .last_processed_batch_per_station
            .get(&report.station_id)
            .unwrap_or(&0);

        if report.batch_id <= last_id {
            println!("[Coord {}] Ignorando lote duplicado #{} de Estación {} (Ya procesado hasta #{}). Reenviando ACK.",
                     self.id, report.batch_id, report.station_id, last_id);

            self.send_offline_ack(report.station_id, report.batch_id);
            return;
        }

        println!(
            "[Coord {}] Procesando Lote #{} de Estación {} ({} ventas).",
            self.id,
            report.batch_id,
            report.station_id,
            report.sales.len()
        );

        for sale in report.sales {
            *self.unreported_spent.entry(sale.card_id).or_insert(0) += sale.price_amount;

            if let Some(cache) = self.card_cache.get_mut(&sale.card_id) {
                cache.last_known_global_spent += sale.price_amount;
            }
        }

        self.last_processed_batch_per_station
            .insert(report.station_id, report.batch_id);
        self.send_offline_ack(report.station_id, report.batch_id);

        self.send_bulk_if_needed(false);
    }
}

impl Handler<ActMsgStationDisconnected> for RegionalCoordinator {
    type Result = ();
    /// Maneja la desconexión de una estación.
    fn handle(&mut self, msg: ActMsgStationDisconnected, _ctx: &mut Context<Self>) {
        self.active_stations.remove(&msg.station_id);
    }
}

impl Handler<ActMsgPeerDisconnected> for RegionalCoordinator {
    type Result = ();
    /// Maneja la desconexión de un peer coordinador.
    fn handle(&mut self, msg: ActMsgPeerDisconnected, ctx: &mut Context<Self>) {
        self.active_peers.remove(&msg.peer_id);
        if Some(msg.peer_id as usize) == self.leader_id {
            self.start_election(ctx);
        }
    }
}

impl Handler<ActMsgPeerMessage> for RegionalCoordinator {
    type Result = ();
    /// Maneja mensajes recibidos de peers coordinadores.
    fn handle(&mut self, msg: ActMsgPeerMessage, ctx: &mut Context<Self>) {
        match msg.msg {
            PeerToPeerMsg::Election(id) => {
                if id < self.id as u32 {
                    if let Some(peer_tx) = self.active_peers.get(&id) {
                        let _ = peer_tx.try_send(PeerToPeerMsg::Ok(self.id as u32));
                    }
                    if self.is_leader {
                        if let Some(peer_tx) = self.active_peers.get(&id) {
                            let _ = peer_tx.try_send(PeerToPeerMsg::Coordinator(self.id as u32));
                        }
                        return;
                    }
                }
                self.start_election(ctx)
            }
            PeerToPeerMsg::Ok(_) => {
                self.waiting_for_ok = false;
                self.is_leader = false;
            }
            PeerToPeerMsg::Coordinator(id) => {
                println!("[Coord. {}] Nuevo líder: {}", self.id, id);
                self.waiting_for_ok = false;
                self.is_leader = false;
                self.leader_id = Some(id as usize);
            }
            _ => {}
        }
    }
}

impl Handler<ActMsgElectionTimeout> for RegionalCoordinator {
    type Result = ();
    /// Maneja el timeout de la elección Bully.
    fn handle(&mut self, _msg: ActMsgElectionTimeout, ctx: &mut Context<Self>) {
        if self.waiting_for_ok {
            self.become_leader(ctx);
        }
    }
}

impl Handler<ActMsgStationPaymentRequest> for RegionalCoordinator {
    type Result = ();
    /// Maneja una solicitud de pago desde una estación.
    fn handle(
        &mut self,
        msg: ActMsgStationPaymentRequest,
        _ctx: &mut Context<Self>,
    ) -> Self::Result {
        let req = msg.request;
        println!(
            "[Coord. {}] Pago recibido de Estación {}: tarjeta {}, monto {}",
            self.id, msg.station_id, req.card_id, req.amount_price
        );
        println!("[Coord. {}] Cache actual: {:?}", self.id, self.card_cache);
        if let Some(card_cache) = self.card_cache.get_mut(&req.card_id) {
            let unreported = self.unreported_spent.get(&req.card_id).unwrap_or(&0);
            let estimated = card_cache.last_known_global_spent + unreported + req.amount_price;
            println!(
                "[Coord. {}] Evaluando pago localmente: total estimado {}",
                self.id, estimated
            );
            if estimated < card_cache.soft_limit_price {
                *self.unreported_spent.entry(req.card_id).or_insert(0) += req.amount_price;
                if let Some(conn) = self.active_stations.get(&msg.station_id) {
                    let _ =
                        conn.try_send(SubserverToStationMsg::PaymentResponse(MsgPaymentResponse {
                            transaction_id: req.transaction_id,
                            card_id: req.card_id,
                            approved: true,
                            reason: Some("Aprobado localmente".into()),
                            cache_data: None,
                        }));
                }
                self.send_bulk_if_needed(false);
                return;
            }
            if estimated > card_cache.hard_limit_price {
                if let Some(conn) = self.active_stations.get(&msg.station_id) {
                    let _ =
                        conn.try_send(SubserverToStationMsg::PaymentResponse(MsgPaymentResponse {
                            transaction_id: req.transaction_id,
                            card_id: req.card_id,
                            approved: false,
                            reason: Some("Hard limit excedido".into()),
                            cache_data: None,
                        }));
                }
                return;
            }
        }
        self.pending_risk_checks
            .insert((msg.station_id, req.transaction_id), req.clone());
        self.send_to_leader(SubserverToCentralMsg::BalanceCheckQuery(
            MsgBalanceCheckQuery {
                subserver_id: self.id as u32,
                card_id: req.card_id,
                transaction_id: req.transaction_id,
                station_id: msg.station_id,
                amount_price: req.amount_price,
            },
        ));
        println!(
            "[Coord. {}] Enviada consulta de balance al Central para tarjeta {}",
            self.id, req.card_id
        );
    }
}

impl Handler<ActMsgCentralMessage> for RegionalCoordinator {
    type Result = ();
    /// Maneja mensajes recibidos del servidor central.
    fn handle(&mut self, msg: ActMsgCentralMessage, ctx: &mut Context<Self>) {
        match msg.0 {
            CentralToSubserverMsg::BalanceCheckResponse(resp) => {
                if let Some(new_data) = &resp.updated_cache_data {
                    let metric_before = self
                        .card_cache
                        .get(&resp.card_id)
                        .map(|c| c.last_known_global_spent + c.hard_limit_price)
                        .unwrap_or(0);

                    let metric_after = new_data.last_known_global_spent + new_data.hard_limit_price;

                    let delta = metric_after.abs_diff(metric_before);

                    self.card_cache.insert(resp.card_id, new_data.clone());

                    self.station_broadcast_accumulator += delta as usize;

                    println!(
                        "[Coord {}] Pago online procesado (Card {}). Delta: {}. Acumulador: {}/{}",
                        self.id,
                        resp.card_id,
                        delta,
                        self.station_broadcast_accumulator,
                        STATION_BROADCAST_THRESHOLD
                    );

                    if self.station_broadcast_accumulator >= STATION_BROADCAST_THRESHOLD {
                        println!(
                            "[Coord {}] Umbral superado por pago online. Propagando caché.",
                            self.id
                        );
                        self.update_stations_cache();
                    }
                }

                println!(
                    "[Coord {}] Respuesta de balance recibida para tarjeta {}: aprobado={}",
                    self.id, resp.card_id, resp.approved
                );

                if let Some(tx) = self.active_stations.get(&resp.station_id) {
                    self.pending_risk_checks
                        .remove(&(resp.station_id, resp.transaction_id));
                    let _ =
                        tx.try_send(SubserverToStationMsg::PaymentResponse(MsgPaymentResponse {
                            transaction_id: resp.transaction_id,
                            card_id: resp.card_id,
                            approved: resp.approved,
                            reason: resp.reason,
                            cache_data: resp.updated_cache_data.map(|d| d.into()),
                        }));
                }
            }
            CentralToSubserverMsg::GlobalCacheUpdate(u) => {
                let metric_before = self
                    .card_cache
                    .get(&u.card_id)
                    .map(|c| c.last_known_global_spent + c.hard_limit_price)
                    .unwrap_or(0);

                let metric_after = u.data.last_known_global_spent + u.data.hard_limit_price;
                let delta = metric_after.abs_diff(metric_before);
                self.card_cache.insert(u.card_id, u.data);

                println!(
                    "[Coord {}] Cache actualizada para tarjeta {}. Delta: {}",
                    self.id, u.card_id, delta
                );

                self.station_broadcast_accumulator += delta as usize;

                if self.station_broadcast_accumulator >= STATION_BROADCAST_THRESHOLD {
                    self.update_stations_cache();
                }
            }
            CentralToSubserverMsg::GlobalCacheBulkUpdate(u) => {
                println!("[Coord {}] Recibido Bulk Update del Central.", self.id);

                let metric_before: u64 = self
                    .card_cache
                    .values()
                    .map(|c| c.last_known_global_spent + c.hard_limit_price)
                    .sum();

                let mut fresh_cache = u.all_cards;

                for (card_id, local_spent) in &self.unreported_spent {
                    if let Some(card_data) = fresh_cache.get_mut(card_id) {
                        card_data.last_known_global_spent += local_spent;
                    }
                }

                let metric_after: u64 = fresh_cache
                    .values()
                    .map(|c| c.last_known_global_spent + c.hard_limit_price)
                    .sum();

                self.card_cache = fresh_cache;

                let delta = metric_after.abs_diff(metric_before);
                self.station_broadcast_accumulator += delta as usize;

                println!(
                    "[Coord {}] Bulk procesado. Delta: {}. Acumulador: {}/{}",
                    self.id, delta, self.station_broadcast_accumulator, STATION_BROADCAST_THRESHOLD
                );

                if self.station_broadcast_accumulator >= STATION_BROADCAST_THRESHOLD {
                    println!(
                        "[Coord {}] Umbral superado. Propagando a estaciones.",
                        self.id
                    );
                    self.update_stations_cache();
                } else {
                    println!("[Coord {}] Cambio absorbido.", self.id);
                }
            }
            CentralToSubserverMsg::NotLeader {
                leader_id,
                leader_addr,
            } => {
                let new_id = leader_id as usize;
                println!("[Coord {}] NotLeader: nuevo líder {}", self.id, new_id);
                self.current_leader_id = Some(new_id);
                self.ensure_connection_to_leader(new_id, leader_addr.parse().ok(), ctx);
            }
            CentralToSubserverMsg::NewLeader(info) => {
                let new_id = info.new_leader_id as usize;
                println!("[Coord {}] NewLeader: líder {}", self.id, new_id);
                self.current_leader_id = Some(new_id);
                self.ensure_connection_to_leader(new_id, info.new_leader_addr.parse().ok(), ctx);
            }
            CentralToSubserverMsg::BulkAck(ack) => {
                if ack.success {
                    println!(
                        "[Coord {}] ACK recibido para Bulk ID {}. Limpiando pendientes.",
                        self.id, ack.bulk_id
                    );
                    self.pending_bulks.remove(&ack.bulk_id);
                } else if let Some(failed_bulk) = self.pending_bulks.remove(&ack.bulk_id) {
                    println!("[Coord {}] Fallo reportado para Bulk ID {}. Reinsertando en unreported_spent para reintento.", self.id, ack.bulk_id);
                    for (card_id, amount) in failed_bulk.bulks {
                        *self.unreported_spent.entry(card_id).or_default() += amount;
                    }
                }
            }
        }
    }
}

impl Handler<ActMsgCentralDisconnected> for RegionalCoordinator {
    type Result = ();
    /// Maneja la desconexión del servidor central.
    fn handle(&mut self, msg: ActMsgCentralDisconnected, _ctx: &mut Context<Self>) {
        println!(
            "[Coord. {}] Central {} desconectado.",
            self.id, msg.central_id
        );
        if self.current_leader_id == Some(msg.central_id) {
            println!(
                "[Coord. {}] Líder {} caído. Pausa.",
                self.id, msg.central_id
            );
            self.current_leader_id = None;
        }
    }
}

impl Handler<ActMsgBulkTimeout> for RegionalCoordinator {
    type Result = ();
    /// Maneja el timeout para reintentos de bulks pendientes.
    fn handle(&mut self, _msg: ActMsgBulkTimeout, _ctx: &mut Context<Self>) -> Self::Result {
        self.send_bulk_if_needed(true);
    }
}
impl Handler<ActMsgRegisterFailedNotifications> for RegionalCoordinator {
    type Result = ();
    /// Maneja el registro de notificaciones fallidas a estaciones.
    fn handle(
        &mut self,
        msg: ActMsgRegisterFailedNotifications,
        ctx: &mut Context<Self>,
    ) -> Self::Result {
        for (sid, addr) in msg.failed_stations {
            self.pending_station_notifications
                .push(StationNotificationRetry::new(sid, addr));
        }
        if !self.pending_station_notifications.is_empty() {
            ctx.run_later(Duration::from_secs(5), |_, ctx| {
                ctx.address().do_send(ActMsgRetryNotifyStations);
            });
        }
    }
}
impl Handler<ActMsgRetryNotifyStations> for RegionalCoordinator {
    type Result = ();
    /// Maneja los reintentos de notificación a estaciones desconectadas.
    fn handle(&mut self, _msg: ActMsgRetryNotifyStations, ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_leader || self.pending_station_notifications.is_empty() {
            ctx.run_later(Duration::from_secs(1), |_, ctx| {
                ctx.address().do_send(ActMsgRetryNotifyStations);
            });
            return;
        }

        let (ready_to_retry, waiting): (Vec<_>, Vec<_>) = self
            .pending_station_notifications
            .drain(..)
            .partition(|r| r.should_retry());

        self.pending_station_notifications = waiting;

        let my_addr_str = self.get_my_listen_addr().unwrap().to_string();
        let leader_msg = MsgNewLeader {
            new_leader_id: self.id as u32,
            new_leader_addr: my_addr_str,
        };

        let coord_id = self.id;
        let self_addr = ctx.address();

        for mut retry_item in ready_to_retry {
            let msg_clone = leader_msg.clone();
            let self_addr_clone = self_addr.clone();

            retry_item.retry_count += 1;
            retry_item.last_attempt = Instant::now();

            actix::spawn(async move {
                println!(
                    "[Coord. {}] Intentando conectar a Estación {} (Intento {})...",
                    coord_id, retry_item.station_id, retry_item.retry_count
                );

                if let Err(e) = notify_station_new_leader(
                    coord_id,
                    retry_item.station_id,
                    retry_item.station_addr,
                    msg_clone,
                )
                .await
                {
                    println!(
                        "[Coord. {}] Fallo al conectar Estación {}: {}. Volverá a cola.",
                        coord_id, retry_item.station_id, e
                    );

                    self_addr_clone.do_send(ActMsgAddRetries {
                        retries: vec![retry_item],
                    });
                } else {
                    println!(
                        "[Coord. {}] Conexión exitosa con Estación {}.",
                        coord_id, retry_item.station_id
                    );
                }
            });
        }

        ctx.run_later(Duration::from_secs(1), |_, ctx| {
            ctx.address().do_send(ActMsgRetryNotifyStations);
        });
    }
}
impl Handler<ActMsgAddRetries> for RegionalCoordinator {
    type Result = ();
    /// Maneja la adición de reintentos fallidos a la cola.
    fn handle(&mut self, msg: ActMsgAddRetries, _ctx: &mut Context<Self>) -> Self::Result {
        self.pending_station_notifications.extend(msg.retries);
    }
}
impl Handler<ActMsgSendToCentral> for RegionalCoordinator {
    type Result = ();
    /// Maneja el envío de mensajes al servidor central.
    fn handle(&mut self, msg: ActMsgSendToCentral, _ctx: &mut Context<Self>) {
        self.send_to_leader(msg.0);
    }
}
impl Handler<ActMsgCentralConnected> for RegionalCoordinator {
    type Result = ();
    /// Maneja la conexión exitosa con el servidor central.
    fn handle(&mut self, _msg: ActMsgCentralConnected, ctx: &mut Context<Self>) -> Self::Result {
        ctx.run_later(Duration::from_millis(500), |act, _ctx| {
            if !act.pending_risk_checks.is_empty() {
                let pending: Vec<_> = act
                    .pending_risk_checks
                    .iter()
                    .map(|((station_id, t_id), req)| (*station_id, *t_id, req.clone()))
                    .collect();

                for (station_id, t_id, req) in pending {
                    act.send_to_leader(SubserverToCentralMsg::BalanceCheckQuery(
                        MsgBalanceCheckQuery {
                            subserver_id: act.id as u32,
                            card_id: req.card_id,
                            transaction_id: t_id,
                            station_id,
                            amount_price: req.amount_price,
                        },
                    ));
                }
            }
            if act.is_leader {
                act.send_to_leader(SubserverToCentralMsg::Coordinator(MsgCoordinator {
                    leader_id: act.id as u32,
                }));
            }
        });
    }
}

impl Handler<ActMsgBulkRetry> for RegionalCoordinator {
    type Result = ();
    /// Maneja los reintentos de bulks pendientes tras timeout.
    fn handle(&mut self, _msg: ActMsgBulkRetry, _ctx: &mut Context<Self>) -> Self::Result {
        if self.pending_bulks.is_empty() {
            return;
        }

        let timeout_limit = Duration::from_secs(BULK_ACK_TIMEOUT_SECS);
        let mut bulks_to_retry: Vec<BulkId> = Vec::new();

        for (bulk_id, pending) in &self.pending_bulks {
            if pending.timestamp.elapsed() >= timeout_limit {
                bulks_to_retry.push(*bulk_id);
            }
        }

        for bulk_id in bulks_to_retry {
            if let Some(failed_bulk) = self.pending_bulks.remove(&bulk_id) {
                println!("[Coord {}] TIMEOUT para Bulk ID {}. Reinyectando data de gasto para reintento.", self.id, bulk_id);

                for (card_id, amount) in failed_bulk.bulks {
                    *self.unreported_spent.entry(card_id).or_default() += amount;
                }
            }
        }

        if !self.unreported_spent.is_empty() {
            self.send_bulk_if_needed(true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::messages::SubserverToStationMsg;
    use std::net::Ipv4Addr;
    use std::time::Duration;
    use tokio::sync::mpsc;
    use tokio::time::Instant;

    #[derive(Message)]
    #[rtype(result = "CoordSnapshot")]
    struct GetCoordSnapshot;

    #[derive(Debug)]
    #[allow(dead_code)]
    struct CoordSnapshot {
        is_leader: bool,
        leader_id: Option<usize>,
        waiting_for_ok: bool,
        stations: usize,
        peers: usize,
        unreported_total: u64,
        pending_risk: usize,
        pending_notifs: usize,
    }

    impl Handler<GetCoordSnapshot> for RegionalCoordinator {
        type Result = MessageResult<GetCoordSnapshot>;
        fn handle(&mut self, _msg: GetCoordSnapshot, _ctx: &mut Context<Self>) -> Self::Result {
            let total: u64 = self.unreported_spent.values().copied().sum();
            MessageResult(CoordSnapshot {
                is_leader: self.is_leader,
                leader_id: self.leader_id,
                waiting_for_ok: self.waiting_for_ok,
                stations: self.active_stations.len(),
                peers: self.active_peers.len(),
                unreported_total: total,
                pending_risk: self.pending_risk_checks.len(),
                pending_notifs: self.pending_station_notifications.len(),
            })
        }
    }

    #[derive(Message)]
    #[rtype(result = "()")]
    struct ExecSendBulk {
        force: bool,
    }

    impl Handler<ExecSendBulk> for RegionalCoordinator {
        type Result = ();
        fn handle(&mut self, msg: ExecSendBulk, _ctx: &mut Context<Self>) -> Self::Result {
            self.send_bulk_if_needed(msg.force);
        }
    }

    #[derive(Message)]
    #[rtype(result = "()")]
    struct AddUnreported {
        card_id: usize,
        amount: u64,
    }

    impl Handler<AddUnreported> for RegionalCoordinator {
        type Result = ();
        fn handle(&mut self, msg: AddUnreported, _ctx: &mut Context<Self>) -> Self::Result {
            *self.unreported_spent.entry(msg.card_id).or_default() += msg.amount;
        }
    }

    fn make_map_with_central_and_self(self_id: usize) -> HashMap<usize, ProcesoInfo> {
        let mut map = HashMap::new();
        map.insert(
            self_id,
            ProcesoInfo {
                id: self_id,
                role: "subservidor".into(),
                ip: Ipv4Addr::LOCALHOST,
                port: 0,
            },
        );
        map.insert(
            9999,
            ProcesoInfo {
                id: 9999,
                role: "central_server".into(),
                ip: Ipv4Addr::LOCALHOST,
                port: 0,
            },
        );
        map
    }

    #[actix_rt::test]
    /// Verifica que la creación de un RegionalCoordinator falle si no se incluye el central en el mapa.
    async fn new_requires_central_in_map() {
        let mut map = HashMap::new();
        map.insert(
            1,
            ProcesoInfo {
                id: 1,
                role: "subservidor".into(),
                ip: Ipv4Addr::LOCALHOST,
                port: 0,
            },
        );
        let rc = RegionalCoordinator::new(1, map);
        assert!(rc.is_err());
    }

    #[actix_rt::test]
    /// Verifica que el registro de una estación agregue correctamente la estación activa.
    async fn register_station_adds_active_station() {
        let rc = RegionalCoordinator::new(2, make_map_with_central_and_self(2))
            .unwrap()
            .start();
        let (tx, _rx) = mpsc::channel::<SubserverToStationMsg>(10);
        rc.do_send(ActMsgRegisterStation { station_id: 42, tx });
        let snap = rc.send(GetCoordSnapshot).await.unwrap();
        assert_eq!(snap.stations, 1);
    }

    #[test]
    /// Verifica la lógica de delay y decisión de reintento en StationNotificationRetry.
    fn retry_policy_next_delay_and_should_retry() {
        let mut r = StationNotificationRetry {
            station_id: 1,
            station_addr: "127.0.0.1:0".parse().unwrap(),
            retry_count: 0,
            last_attempt: Instant::now() - Duration::from_secs(6),
        };
        assert_eq!(r.next_delay(), Duration::from_secs(5));
        assert!(r.should_retry());
        r.retry_count = 2;
        assert_eq!(r.next_delay(), Duration::from_secs(20));
    }
}
