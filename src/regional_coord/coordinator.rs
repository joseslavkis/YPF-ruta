use crate::config::ProcesoInfo;
pub use crate::utils::messages::{ActMsgAddRetries, ActMsgBulkTimeout, ActMsgCentralConnected, ActMsgCentralDisconnected, ActMsgCentralForceReconnect, ActMsgCentralMessage, ActMsgElectionTimeout, ActMsgPeerDisconnected, ActMsgPeerMessage, ActMsgRegisterFailedNotifications, ActMsgRegisterPeer, ActMsgRegisterStation, ActMsgRetryNotifyStations, ActMsgSendToCentral, ActMsgSendToPeer, ActMsgSendToStation, ActMsgStationDisconnected, ActMsgStationOfflineSale, ActMsgStationPaymentRequest, CentralToSubserverMsg, MsgBalanceCheckQuery, MsgHandshakeCentralServer, MsgHandshakeStation, MsgHandshakeSubserver, MsgNewLeader, MsgPaymentRequest, MsgPaymentResponse, MsgReportBulk, PeerToPeerMsg, StationListenerClientType, StationToSubserverMsg, SubserverToCentralMsg, SubserverToStationMsg};
use crate::utils::types::{CentralServerClientType, FullCardData, SubserverClientType};
use actix::prelude::*;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::time::{interval, Instant};
use crate::utils::messages::MsgCoordinator;

const BULK_TIMEOUT_SECS: u64 = 10;
const BULK_MIN_AMOUNT: u64 = 2000;

/// Información de reintentos para notificar a una estación sobre cambio de líder.
#[derive(Debug, Clone)]
pub struct StationNotificationRetry {
    pub station_id: usize,
    pub station_addr: SocketAddr,
    pub retry_count: u32,
    pub last_attempt: Instant,
}

impl StationNotificationRetry {
    /// Crea una nueva estructura de reintentos para una estación dada.
    fn new(station_id: usize, station_addr: SocketAddr) -> Self {
        Self {
            station_id,
            station_addr,
            retry_count: 0,
            last_attempt: Instant::now(),
        }
    }

    /// Devuelve el próximo delay de reintento según la cantidad de intentos previos.
    fn next_delay(&self) -> Duration {
        match self.retry_count {
            0 => Duration::from_secs(5),
            1 => Duration::from_secs(10),
            2 => Duration::from_secs(20),
            3 => Duration::from_secs(30),
            _ => Duration::from_secs(60), // A partir del 4to intento, cada minuto
        }
    }

    /// Verifica si es momento de reintentar
    fn should_retry(&self) -> bool {
        self.last_attempt.elapsed() >= self.next_delay()
    }
}

pub struct RegionalCoordinator {
    id: usize,
    map: HashMap<usize, ProcesoInfo>,
    card_cache: HashMap<usize, FullCardData>,
    unreported_spent: HashMap<usize, u64>,
    is_leader: bool,
    pending_risk_checks: HashMap<(u32, u64), MsgPaymentRequest>,
    leader_id: Option<usize>,
    active_stations: HashMap<u32, Sender<SubserverToStationMsg>>,
    active_peers: HashMap<u32, Sender<PeerToPeerMsg>>,
    central_conn_tx: Option<Sender<SubserverToCentralMsg>>,
    waiting_for_ok: bool,
    pending_station_notifications: Vec<StationNotificationRetry>,
    central_override_addr: Option<SocketAddr>,
    vec_central_addr: Vec<SocketAddr>,
}

impl RegionalCoordinator {
    /// Crea un nuevo coordinador regional validando que exista una entrada 'central_server' en el mapa.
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
            central_conn_tx: None,
            waiting_for_ok: false,
            pending_station_notifications: Vec::new(),
            central_override_addr: None,
            vec_central_addr: Vec::new(),
        })
    }

    /// Obtiene la dirección de escucha (IP:puerto) propia desde el mapa de procesos.
    fn get_my_listen_addr(&self) -> Option<SocketAddr> {
        let id_usize = self.id;
        self.map.get(&id_usize).and_then(|info| {
            format!("{}:{}", info.ip, info.port)
                .parse::<SocketAddr>()
                .ok()
        })
    }

    /// Obtiene la dirección del Servidor Central desde el mapa de procesos.
    fn get_central_server_addr(&self) -> Option<SocketAddr> {
        if let Some(addr) = self.central_override_addr { return Some(addr); }
        self.map.values().find(|info| info.role == "central_server")
            .and_then(|info| format!("{}:{}", info.ip, info.port).parse::<SocketAddr>().ok())
    }

    /// Programa verificaciones periódicas para el envío de reportes en lote (bulk).
    fn schedule_bulk_timeout_check(&self, ctx: &mut Context<Self>) {
        ctx.run_later(Duration::from_secs(BULK_TIMEOUT_SECS), |act, ctx| {
            ctx.address().do_send(ActMsgBulkTimeout);
            act.schedule_bulk_timeout_check(ctx);
        });
    }

    /// Envía un MsgReportBulk al Central si el acumulado supera el mínimo o si `force` es verdadero.
    /// Limpia `unreported_spent` en caso de envío exitoso.
    fn send_bulk_if_needed(&mut self, force: bool) {
        println!(
            "[Coord. {}] (Cerebro): Mi unreported spent es: {:?}",
            self.id, self.unreported_spent
        );
        if self.unreported_spent.is_empty() {
            return;
        }

        let total: u64 = self.unreported_spent.values().sum();
        if !force && total < BULK_MIN_AMOUNT {
            return;
        }

        let bulk_msg = MsgReportBulk {
            subserver_id: self.id,
            bulks: self.unreported_spent.clone(),
        };

        if let Some(central_tx) = &self.central_conn_tx {
            if central_tx
                .try_send(SubserverToCentralMsg::ReportBulk(bulk_msg))
                .is_ok()
            {
                println!("[Coord. {}] Enviado MsgReportBulk al Central", self.id);
                self.unreported_spent.clear();
            } else {
                println!(
                    "[Coord. {}] Canal de CentralConn lleno → bulk retenido",
                    self.id
                );
            }
        } else {
            println!(
                "[Coord. {}] Sin conexión al Central → bulk retenido",
                self.id
            );
        }
    }

    /// Función que inicia una elección Bully
    /// Es llamada por aquel que nota la desconexión del líder
    fn start_election(&mut self, ctx: &mut Context<Self>) {
        if self.waiting_for_ok {
            println!(
                "[Coord. {}] Ya estoy en una elección → ignorando nueva solicitud.",
                self.id
            );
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
                        "[Coord. {}] Error enviando Election a peer {} (canal lleno)",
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
            // No había pares con ID mayor
            self.become_leader(ctx);
        }
    }

    /// Función llamada cuando el coordinador se convierte en líder
    fn become_leader(&mut self, ctx: &mut Context<Self>) {
        println!("[Coord. {}] ¡Me convierto en LÍDER! Anunciando...", self.id);
        self.is_leader = true;
        self.leader_id = Some(self.id);

        let msg = PeerToPeerMsg::Coordinator(self.id as u32);
        for (peer_id, peer_tx) in &self.active_peers {
            if peer_tx.try_send(msg.clone()).is_err() {
                println!(
                    "[Coord. {}] Error anunciando liderazgo a peer {} (canal lleno)",
                    self.id, peer_id
                );
            }
        }
        self.waiting_for_ok = false;
        self.notify_stations_new_leader(ctx);
        println!("[Coord. {}] Notificando al Servidor Central...", self.id);
        if let Some(central_tx) = &self.central_conn_tx {
            let central_msg = SubserverToCentralMsg::Coordinator(MsgCoordinator {
                leader_id: self.id as u32,
            });
            if central_tx.try_send(central_msg).is_err() {
                println!(
                    "[Coord. {}] Error notificando al Central (canal lleno).",
                    self.id
                );
            }
        }
    }

    /// Notifica a todas las estaciones del mapa que este coordinador es el nuevo líder
    fn notify_stations_new_leader(&mut self, ctx: &mut Context<Self>) {
        let my_addr_str = if let Some(my_info) = self.map.get(&self.id) {
            format!("{}:{}", my_info.ip, my_info.port)
        } else {
            println!(
                "[Coord. {}] Advertencia: No se pudo obtener mi dirección del mapa.",
                self.id
            );
            return;
        };

        let new_leader_msg = MsgNewLeader {
            new_leader_id: self.id as u32,
            new_leader_addr: my_addr_str.clone(),
        };

        // Buscar todas las estaciones en el mapa e intentar notificarlas activamente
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
            println!(
                "[Coord. {}] No hay estaciones en el mapa para notificar.",
                self.id
            );
            return;
        }

        println!(
            "[Coord. {}] Intentando notificar activamente a {} estaciones del mapa...",
            self.id,
            stations_in_map.len()
        );

        // Lanzar tarea asíncrona para notificar a todas las estaciones del mapa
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
                        "[Coord. {}] No se pudo notificar a Estación {}: {}. Se agregará para reintentos.",
                        coord_id, station_id, e
                    );
                    failed_stations.push((station_id, station_addr));
                }
            }

            // Si hay estaciones que fallaron, registrarlas para reintento
            if !failed_stations.is_empty() {
                self_addr.do_send(ActMsgRegisterFailedNotifications { failed_stations });
            }
        });
    }
}

/// Función auxiliar para notificar a una estación específica sobre el nuevo líder
async fn notify_station_new_leader(
    coord_id: usize,
    station_id: usize,
    station_addr: SocketAddr,
    msg: MsgNewLeader,
) -> Result<(), String> {
    // Intentar conectarse a la estación
    let mut stream = TcpStream::connect(station_addr)
        .await
        .map_err(|e| format!("Error al conectar: {}", e))?;

    println!(
        "[Coord. {}] → Conectado a Estación {} en {} para notificar nuevo líder",
        coord_id, station_id, station_addr
    );

    // Enviar handshake como subservidor
    let handshake = MsgHandshakeStation {
        client_type: StationListenerClientType::Coordinator(coord_id as u32),
    };

    let handshake_payload = bincode::serialize(&handshake)
        .map_err(|e| format!("Error al serializar handshake: {}", e))?;

    let len = handshake_payload.len() as u32;
    stream
        .write_u32(len)
        .await
        .map_err(|e| format!("Error al enviar handshake length: {}", e))?;
    stream
        .write_all(&handshake_payload)
        .await
        .map_err(|e| format!("Error al enviar handshake: {}", e))?;

    // Enviar mensaje NewLeader
    let new_leader_wrapped = SubserverToStationMsg::NewLeader(msg);
    let payload = bincode::serialize(&new_leader_wrapped)
        .map_err(|e| format!("Error al serializar mensaje: {}", e))?;

    let len = payload.len() as u32;
    stream
        .write_u32(len)
        .await
        .map_err(|e| format!("Error al enviar mensaje length: {}", e))?;
    stream
        .write_all(&payload)
        .await
        .map_err(|e| format!("Error al enviar mensaje: {}", e))?;

    println!(
        "[Coord. {}] ✓ Notificación enviada a Estación {}",
        coord_id, station_id
    );

    // Cerrar conexión (la estación se reconectará)
    drop(stream);

    Ok(())
}

impl Actor for RegionalCoordinator {
    type Context = Context<Self>;

    /// Inicializa el servidor unificado, conectores P2P y al Servidor Central, y programa chequeos periódicos.
    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Coordinador Regional {}] (Cerebro): Iniciado.", self.id);
        let listen_addr = match self.get_my_listen_addr() {
            Some(addr) => addr,
            None => {
                eprintln!(
                    "[Coord. {}] Error: No se pudo obtener la dirección de escucha desde el mapa.",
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
        let mut vec_central_addr = Vec::new();
        for info in self.map.values() {
            if info.role == "central_server" {
                if let Ok(addr) = format!("{}:{}", info.ip, info.port).parse::<SocketAddr>() {
                    vec_central_addr.push(addr);
                }
            }
        }
        let (tx, rx) = mpsc::channel(100);
        self.central_conn_tx = Some(tx);
        self.vec_central_addr = vec_central_addr.clone();
        actix::spawn(launch_central_connector(
            self.id,
            ctx.address(),
            vec_central_addr,
            None,
            rx,
        ));
        self.schedule_bulk_timeout_check(ctx);

        ctx.run_later(Duration::from_secs(5), |act, ctx| {
            if act.leader_id.is_none() {
                act.start_election(ctx);
            }
        });
    }
}

async fn launch_peer_connector(
    coord_id: usize,
    cerebro_addr: Addr<RegionalCoordinator>,
    peer_info: ProcesoInfo,
) {
    let peer_id = peer_info.id as u32;
    let peer_addr: SocketAddr = match format!("{}:{}", peer_info.ip, peer_info.port).parse() {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!(
                "[Coord. {}] IP/Puerto inválido para peer {}: {}. Tarea abortada.",
                coord_id, peer_id, e
            );
            return;
        }
    };

    loop {
        println!(
            "[Coord. {} PeerConn to {}]: Intentando conectar a peer en {}...",
            coord_id, peer_id, peer_addr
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
                        println!(
                            "[Coord. {} PeerConn to {}]: Error enviando handshake. Reintentando...",
                            coord_id, peer_id
                        );
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                } else {
                    println!(
                        "[Coord. {} PeerConn to {}]: Error serializando handshake. Tarea abortada.",
                        coord_id, peer_id
                    );
                    return;
                }

                println!(
                    "[Coord. {} PeerConn to {}]: Conectado y handshake enviado.",
                    coord_id, peer_id
                );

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
            Err(e) => {
                println!(
                    "[Coord. {} PeerConn to {}]: Error al conectar: {}. Reintentando en 5s...",
                    coord_id, peer_id, e
                );
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
        cerebro_addr.do_send(ActMsgPeerDisconnected { peer_id });
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

/// Bucle de conexión P2P: envía/recibe mensajes, maneja Ping/Pong y reenvía mensajes al actor.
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
                        println!("[PeerLoop {} -> {}] Error escribiendo en socket. Desconectando.", my_id, peer_id);
                        break;
                    }
                }
            }

            read_result = reader.read_u32() => {
                match read_result {
                    Ok(len) if len > 0 => {
                        let mut buf = vec![0u8; len as usize];
                        if reader.read_exact(&mut buf).await.is_err() {
                            println!("[PeerLoop {} -> {}] Error leyendo payload. Desconectando.", my_id, peer_id);
                            break;
                        }

                        match bincode::deserialize::<PeerToPeerMsg>(&buf) {
                            Ok(PeerToPeerMsg::Ping(sender_id)) => {
                                println!("[PeerLoop {}] Ping recibido de {}", my_id, sender_id);
                                let pong = PeerToPeerMsg::Pong(my_id);
                                if let Ok(payload) = bincode::serialize(&pong) {
                                    let len = payload.len() as u32;
                                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Ok(PeerToPeerMsg::Pong(_)) => {
                                println!("[PeerLoop {}] Pong recibido de {}", my_id, peer_id);
                                last_pong_received = Instant::now();
                            }
                            Ok(msg) => {
                                coordinator_addr.do_send(ActMsgPeerMessage { peer_id, msg });
                            }
                            Err(e) => println!("[PeerLoop {} -> {}] Error deserializando: {}", my_id, peer_id, e),
                        }
                    }
                    _ => {
                        println!("[PeerLoop {} -> {}] Conexión cerrada por peer.", my_id, peer_id);
                        break;
                    }
                }
            }

            _ = ping_timer.tick() => {
                let ping = PeerToPeerMsg::Ping(my_id);
                if let Ok(payload) = bincode::serialize(&ping) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                        println!("[PeerLoop {} -> {}] Error enviando Ping. Desconectando.", my_id, peer_id);
                        break;
                    }
                }
            }

            _ = pong_timeout_timer.tick() => {
                if last_pong_received.elapsed() > Duration::from_secs(15) {
                    println!("[PeerLoop {} -> {}] Timeout de Pong. Desconectando.", my_id, peer_id);
                    break;
                }
            }
        }
    }
    println!("[PeerLoop {} -> {}] Detenido.", my_id, peer_id);
}

/// Conector al Servidor Central: envía handshake, reenvía mensajes y procesa respuestas.
async fn launch_central_connector(
    coord_id: usize,
    cerebro_addr: Addr<RegionalCoordinator>,
    vec_central_addr: Vec<SocketAddr>,
    mut central_addr: Option<SocketAddr>,
    mut receiver: Receiver<SubserverToCentralMsg>,
) {
    let mut i = 0;
    loop {
        println!(
            "[Coord. {} CentralConn]: Intentando conectar a Servidores Centrales {:?}...",
            coord_id, vec_central_addr
        );
        if i == vec_central_addr.len() {
            i = 0;
        }
        let current_central_addr = match central_addr.take() {
            Some(addr) => addr,
            None => vec_central_addr[i],
        };
        match TcpStream::connect(current_central_addr).await {
            Ok(stream) => {
                println!("[Coord. {} CentralConn]: Conectado.", coord_id);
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
                            "[Coord. {} CentralConn]: Error al enviar Handshake.",
                            coord_id
                        );
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                } else {
                    println!(
                        "[Coord. {} CentralConn]: Error al serializar Handshake.",
                        coord_id
                    );
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }

                cerebro_addr.do_send(ActMsgCentralConnected);

                loop {
                    tokio::select! {
                        Some(msg_to_send) = receiver.recv() => {
                            if let SubserverToCentralMsg::Handshake(_) = msg_to_send {
                                continue;
                            }
                            if !handle_outgoing(coord_id, &mut writer, msg_to_send).await {
                                break;
                            }
                        }
                        res = async { handle_incoming(coord_id, &mut reader, &cerebro_addr).await } => {
                            if !res {
                                break;
                            }
                        }
                    }
                }
            }
            Err(e) => {
                println!(
                    "[Coord. {} CentralConn]: Error al conectar a {current_central_addr:?}: {}.",
                    coord_id, e
                );
            }
        }
        i+=1;
        cerebro_addr.do_send(ActMsgCentralDisconnected);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Servidor unificado: acepta conexiones de estaciones y pares, delegando su manejo.
async fn launch_unified_server(
    coord_id: usize,
    coordinator_addr: Addr<RegionalCoordinator>,
    listen_addr: SocketAddr,
) {
    let listener = match TcpListener::bind(listen_addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!(
                "[Coord. {}] Error al enlazar el servidor unificado en {}: {}",
                coord_id, listen_addr, e
            );
            return;
        }
    };

    println!(
        "[Coord. {}] Servidor unificado escuchando en {}",
        coord_id, listen_addr
    );

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                println!(
                    "[Coord. {}] Nueva conexión entrante desde {}",
                    coord_id, addr
                );
                let addr_clone = coordinator_addr.clone();
                actix::spawn(async move {
                    handle_incoming_connection(coord_id, addr_clone, stream).await;
                });
            }
            Err(e) => {
                eprintln!(
                    "[Coord. {}] Error al aceptar conexión entrante: {}",
                    coord_id, e
                );
            }
        }
    }
}

/// func que maneja una conexión entrante, leyendo el handshake y despachando al handler adecuado
async fn handle_incoming_connection(
    coord_id: usize,
    coordinator_addr: Addr<RegionalCoordinator>,
    mut stream: TcpStream,
) {
    let len = match stream.read_u32().await {
        Ok(l) => l,
        Err(e) => {
            eprintln!(
                "[Coord. {}] Error al leer longitud del mensaje entrante: {}",
                coord_id, e
            );
            return;
        }
    };

    let mut buf = vec![0u8; len as usize];
    if let Err(e) = stream.read_exact(&mut buf).await {
        eprintln!(
            "[Coord. {}] Error al leer el mensaje entrante: {}",
            coord_id, e
        );
        return;
    }

    let handshake: MsgHandshakeSubserver = match bincode::deserialize(&buf) {
        Ok(msg) => msg,
        Err(e) => {
            eprintln!(
                "[Coord. {}] Error al deserializar el mensaje de handshake: {}",
                coord_id, e
            );
            return;
        }
    };
    println!(
        "[Coord. {}] Handshake {:?} recibido de subservidor ID {}",
        coord_id, handshake.client_type, handshake.id
    );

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

/// Bucle de conexión con estación: reenvía mensajes hacia/desde el socket.
async fn run_station_connection_loop(
    station_id: u32,
    coordinator_addr: Addr<RegionalCoordinator>,
    mut mpsc_rx: Receiver<SubserverToStationMsg>,
    mut reader: tokio::net::tcp::OwnedReadHalf,
    mut writer: tokio::net::tcp::OwnedWriteHalf,
) {
    println!("[StationLoop {}] Iniciado.", station_id);
    loop {
        tokio::select! {
            //mensajes del Cerebro (Coord) -> Socket de estación
            Some(msg_to_send) = mpsc_rx.recv() => {
                if let Ok(payload) = bincode::serialize(&msg_to_send) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                        println!("[StationLoop {}] Error escribiendo en socket. Desconectando.", station_id);
                        break;
                    }
                }
            }

            //Mensajes del Socket --> Cerebro (Coord)
            read_result = reader.read_u32() => {
                 match read_result {
                    Ok(len) if len > 0 => {
                        let mut buf = vec![0u8; len as usize];
                        if reader.read_exact(&mut buf).await.is_err() {
                            println!("[StationLoop {}] Error leyendo payload. Desconectando.", station_id);
                            break;
                        }

                        match bincode::deserialize::<StationToSubserverMsg>(&buf) {
                            Ok(StationToSubserverMsg::PaymentRequest(req)) => {
                                coordinator_addr.do_send(ActMsgStationPaymentRequest {
                                    station_id,
                                    request: req,
                                });
                            }
                            Ok(StationToSubserverMsg::ReportOfflineSale(report)) => {
                                coordinator_addr.do_send(ActMsgStationOfflineSale {
                                    station_id,
                                    sale: report.sale,
                                });
                            }
                            Err(e) => println!("[StationLoop {}] Error deserializando: {}", station_id, e),
                        }
                    }
                    _ => {
                        println!("[StationLoop {}] Conexión cerrada por estación.", station_id);
                        break;
                    }
                }
            }
        }
    }
    println!("[StationLoop {}] Detenido.", station_id);
}

/// Serializa y envía un mensaje hacia el Servidor Central por el socket.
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
        println!(
            "[Coord. {} CentralConn]: Error al escribir longitud.",
            coord_id
        );
        return false;
    }
    if writer.write_all(&payload).await.is_err() {
        println!(
            "[Coord. {} CentralConn]: Error al escribir payload.",
            coord_id
        );
        return false;
    }
    true
}

/// Lee y deserializa un mensaje del Servidor Central, reencaminándolo al actor.
async fn handle_incoming(
    coord_id: usize,
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    cerebro_addr: &Addr<RegionalCoordinator>,
) -> bool {
    match reader.read_u32().await {
        Ok(len) if len > 0 => {
            let mut buf = vec![0u8; len as usize];
            if let Err(e) = reader.read_exact(&mut buf).await {
                println!(
                    "[Coord. {} CentralConn]: Error al leer payload: {}.",
                    coord_id, e
                );
                return false;
            }

            let msg_from_central = match bincode::deserialize::<CentralToSubserverMsg>(&buf) {
                Ok(msg) => msg,
                Err(e) => {
                    println!(
                        "[Coord. {} CentralConn]: Mensaje desconocido recibido: {}.",
                        coord_id, e
                    );
                    return true;
                }
            };

            cerebro_addr.do_send(ActMsgCentralMessage(msg_from_central.clone()));

            match msg_from_central {
                CentralToSubserverMsg::NotLeader { .. } | CentralToSubserverMsg::NewLeader { .. } => {
                    println!(
                        "[Coord. {} CentralConn]: Recibida orden de redirección. Cerrando esta conexión.",
                        coord_id
                    );
                    false
                }
                _ => {
                    true
                }
            }
        }
        Ok(_) => {
            println!(
                "[Coord. {} CentralConn]: Servidor Central cerró conexión (len 0).",
                coord_id
            );
            false
        }
        Err(e) => {
            println!("[Coord. {} CentralConn]: Error de red: {}.", coord_id, e);
            false
        }
    }
}

impl Handler<ActMsgRegisterStation> for RegionalCoordinator {
    type Result = ();
    /// Registra el canal de una estación para futuras comunicaciones.
    fn handle(&mut self, msg: ActMsgRegisterStation, _ctx: &mut Context<Self>) {
        println!(
            "[Coord. {}] (Cerebro): Estación registrada con ID {}",
            self.id, msg.station_id
        );
        self.active_stations.insert(msg.station_id, msg.tx);
    }
}

impl Handler<ActMsgRegisterPeer> for RegionalCoordinator {
    type Result = ();
    /// Registra un par subservidor y, si es el primero, dispara una elección para determinar liderazgo.
    fn handle(&mut self, msg: ActMsgRegisterPeer, ctx: &mut Context<Self>) {
        println!(
            "[Coord. {}] (Cerebro): Par subservidor registrado con ID {}",
            self.id, msg.peer_id
        );

        let is_first_peer = self.active_peers.is_empty();
        self.active_peers.entry(msg.peer_id).or_insert(msg.tx);

        if is_first_peer && self.leader_id.is_none() {
            println!(
                "[Coord. {}] Primer peer conectado → iniciando elección Bully para determinar líder.",
                self.id
            );
            ctx.run_later(Duration::from_millis(100), |act, ctx| {
                if act.leader_id.is_none() {
                    act.start_election(ctx);
                }
            });
        }
    }
}

impl Handler<ActMsgStationDisconnected> for RegionalCoordinator {
    type Result = ();

    /// Elimina la estación desconectada de la tabla de estaciones activas.
    fn handle(&mut self, msg: ActMsgStationDisconnected, _ctx: &mut Context<Self>) {
        println!(
            "[Coord. {}] (Cerebro): Estación desconectada con ID {}",
            self.id, msg.station_id
        );
        self.active_stations.remove(&msg.station_id);
    }
}

impl Handler<ActMsgPeerDisconnected> for RegionalCoordinator {
    type Result = ();

    /// Gestiona la desconexión de un par subservidor y reinicia tareas de conexión si corresponde.
    fn handle(&mut self, msg: ActMsgPeerDisconnected, ctx: &mut Context<Self>) {
        println!(
            "[Coord. {}] (Cerebro): Par subservidor desconectado con ID {}",
            self.id, msg.peer_id
        );
        self.active_peers.remove(&msg.peer_id);

        let my_id = self.id;
        let peer_id_usize = msg.peer_id as usize;

        if peer_id_usize < my_id {
            if let Some(peer_info) = self.map.get(&peer_id_usize) {
                if peer_info.role == "subservidor" {
                    println!(
                        "[Coord. {}] Relanzando tarea de conexión P2P para peer {}",
                        my_id, msg.peer_id
                    );

                    let peer_info_clone = peer_info.clone();
                    let cerebro_clone = ctx.address();

                    actix::spawn(async move {
                        launch_peer_connector(my_id, cerebro_clone, peer_info_clone).await;
                    });
                }
            } else {
                eprintln!("[Coord. {}] Peer {} desconectado, pero no se encontró en el mapa para reconectar.", my_id, msg.peer_id);
            }
        }

        if Some(peer_id_usize) == self.leader_id {
            println!(
                "[Coord. {}] Líder desconectado → iniciando elección Bully.",
                self.id
            );
            self.start_election(ctx);
        }
    }
}

impl Handler<ActMsgPeerMessage> for RegionalCoordinator {
    type Result = ();

    /// Maneja mensajes P2P (Elección, OK, Coordinator) y actualiza estado de liderazgo.
    fn handle(&mut self, msg: ActMsgPeerMessage, ctx: &mut Context<Self>) {
        println!(
            "[Coord. {}] Mensaje de peer {}: {:?}",
            self.id, msg.peer_id, msg.msg
        );
        match msg.msg {
            PeerToPeerMsg::Election(id) => {
                if id < self.id as u32 {
                    if let Some(peer_tx) = self.active_peers.get(&id) {
                        if peer_tx.try_send(PeerToPeerMsg::Ok(self.id as u32)).is_err() {
                            println!(
                                "[Coord. {}] Error enviando OK a peer {} (canal lleno)",
                                self.id, id
                            );
                        }
                    }

                    // Si ya soy líder, reafirmo mi liderazgo enviando Coordinator
                    if self.is_leader {
                        println!(
                            "[Coord. {}] Soy líder actual → reafirmando liderazgo a peer {}",
                            self.id, id
                        );
                        if let Some(peer_tx) = self.active_peers.get(&id) {
                            peer_tx
                                .try_send(PeerToPeerMsg::Coordinator(self.id as u32))
                                .ok();
                        }
                        return;
                    }
                }
                self.start_election(ctx)
            }

            PeerToPeerMsg::Ok(_) => {
                println!(
                    "[Coord. {}] Recibido OK de peer {}. No soy el líder.",
                    self.id, msg.peer_id
                );
                self.waiting_for_ok = false;
                self.is_leader = false;
            }

            PeerToPeerMsg::Coordinator(id) => {
                println!("[Coord. {}] Nuevo líder anunciado: {}", self.id, id);
                self.waiting_for_ok = false;
                self.is_leader = false;
                self.leader_id = Some(id as usize);
            }
            _ => {}
        }
    }
}

/// Handler para el mensaje de timeout de elección
/// Esto sucede cuando un coordinador que envía mensajes de elección no recibe
/// ningún OK en el tiempo esperado
impl Handler<ActMsgElectionTimeout> for RegionalCoordinator {
    type Result = ();

    /// Gestiona el timeout de elección: se proclama líder si sigue esperando OKs.
    fn handle(&mut self, _msg: ActMsgElectionTimeout, ctx: &mut Context<Self>) {
        if self.waiting_for_ok {
            self.become_leader(ctx);
        } else {
            println!("[Coord. {}] (Cerebro): Timeout de elección recibido, pero no estaba esperando OKs.", self.id);
        }
    }
}

impl Handler<ActMsgStationPaymentRequest> for RegionalCoordinator {
    type Result = ();
    /// Procesa una solicitud de pago: aprueba/rechaza localmente usando caché o reenvía al Central.
    fn handle(
        &mut self,
        msg: ActMsgStationPaymentRequest,
        _ctx: &mut Context<Self>,
    ) -> Self::Result {
        let req = msg.request;
        println!(
            "[Coord. {}] (Cerebro): Recibida solicitud de pago (t_id: {}) de Estación {}",
            self.id, req.transaction_id, msg.station_id
        );

        if let Some(card_cache) = self.card_cache.get_mut(&req.card_id) {
            let unreported_amount = self.unreported_spent.get(&req.card_id).unwrap_or(&0);
            let estimated_spent = card_cache.last_known_global_spent + unreported_amount + req.amount_price;
            println!("GASTO ESTIMADO: {}", estimated_spent);
            if estimated_spent < card_cache.soft_limit_price {
                println!(
                    "[Coord. {}] (Cerebro): Aprobado localmente (Zona Segura).",
                    self.id
                );
                card_cache.last_known_global_spent = estimated_spent;
                match self.unreported_spent.get_mut(&req.card_id) {
                    Some(total) => *total += req.amount_price,
                    None => {
                        self.unreported_spent.insert(req.card_id, req.amount_price);
                    }
                }

                let response = MsgPaymentResponse {
                    transaction_id: req.transaction_id,
                    card_id: req.card_id,
                    approved: true,
                    reason: Some("Aprobado localmente".to_string()),
                    cache_data: None,
                };

                if let Some(station_conn) = self.active_stations.get(&msg.station_id) {
                    if station_conn
                        .try_send(SubserverToStationMsg::PaymentResponse(response))
                        .is_err()
                    {
                        println!("[Coord. {}] Error enviando PaymentResponse a Estación {} (canal lleno)", self.id, msg.station_id);
                    }
                }

                self.send_bulk_if_needed(false);
                return;
            } else if estimated_spent > card_cache.hard_limit_price {
                println!(
                    "[Coord. {}] (Cerebro): Rechazado localmente (Hard Limit Excedido).",
                    self.id
                );

                let response = MsgPaymentResponse {
                    transaction_id: req.transaction_id,
                    card_id: req.card_id,
                    approved: false,
                    reason: Some(format!(
                        "Hard Limit Excedido ({} > {})",
                        estimated_spent, card_cache.hard_limit_price
                    )),
                    cache_data: None,
                };

                if let Some(station_conn) = self.active_stations.get(&msg.station_id) {
                    if station_conn
                        .try_send(SubserverToStationMsg::PaymentResponse(response))
                        .is_err()
                    {
                        println!("[Coord. {}] Error enviando PaymentResponse (Rechazo) a Estación {} (canal lleno)", self.id, msg.station_id);
                    }
                }
                return;
            }
        }

        println!(
            "[Coord. {}] (Cerebro): Zona de Riesgo/Caché vacía. Consultando al Central...",
            self.id
        );

        self.pending_risk_checks
            .insert((msg.station_id, req.transaction_id), req.clone());

        let query = MsgBalanceCheckQuery {
            subserver_id: self.id as u32,
            card_id: req.card_id,
            transaction_id: req.transaction_id,
            station_id: msg.station_id,
            amount_price: req.amount_price,
        };

        if let Some(central_tx) = &self.central_conn_tx {
            central_tx
                .try_send(SubserverToCentralMsg::BalanceCheckQuery(query))
                .ok();
        }
    }
}

impl Handler<ActMsgCentralMessage> for RegionalCoordinator {
    type Result = ();

    /// Maneja mensajes provenientes del Central: actualizaciones de caché y respuestas de balance.
    fn handle(&mut self, msg: ActMsgCentralMessage, _ctx: &mut Context<Self>) {
        match msg.0 {
            CentralToSubserverMsg::BalanceCheckResponse(resp) => {
                println!(
                    "[Coord. {}] (Cerebro): Recibida BalanceCheckResponse (t_id: {}).",
                    self.id, resp.transaction_id
                );

                if let Some(cache_data) = &resp.updated_cache_data {
                    self.card_cache.insert(resp.card_id, cache_data.clone());
                }

                if let Some(station_tx) = self.active_stations.get(&resp.station_id) {
                    self.pending_risk_checks
                        .remove(&(resp.station_id, resp.transaction_id));

                    let station_response = MsgPaymentResponse {
                        transaction_id: resp.transaction_id,
                        card_id: resp.card_id,
                        approved: resp.approved,
                        reason: resp.reason,
                        cache_data: resp.updated_cache_data.map(|fd| fd.into()),
                    };

                    if station_tx
                        .try_send(SubserverToStationMsg::PaymentResponse(station_response))
                        .is_err()
                    {
                        println!("[Coord. {}] Error enviando PaymentResponse a Estación {} (canal lleno)", self.id, resp.station_id);
                    }
                }
            }

            CentralToSubserverMsg::GlobalCacheUpdate(update) => {
                println!(
                    "[Coord. {}] (Cerebro): Recibida GlobalCacheUpdate para tarjeta {}.",
                    self.id, update.card_id
                );
                self.card_cache.insert(update.card_id, update.data);
            }
            CentralToSubserverMsg::NotLeader { leader_id, leader_addr } => {
                println!(
                    "[Coord. {}] (Cerebro): Redirigido: líder {} en {}.",
                    self.id, leader_id, leader_addr
                );
                if let Ok(new_addr) = leader_addr.parse::<SocketAddr>() {
                    _ctx.address().do_send(ActMsgCentralForceReconnect(new_addr));
                }
            }
            CentralToSubserverMsg::NewLeader(info) => {
                println!(
                    "[Coord. {}] (Cerebro): Nuevo líder {} en {} (broadcast).",
                    self.id, info.new_leader_id, info.new_leader_addr
                );
                if let Ok(new_addr) = info.new_leader_addr.parse::<SocketAddr>() {
                    _ctx.address().do_send(ActMsgCentralForceReconnect(new_addr));
                }
            }
            CentralToSubserverMsg::GlobalCacheBulkUpdate(bulk_update) => {
                println!(
                    "[Coord. {}] (Cerebro): Recibido GlobalCacheBulkUpdate con {} tarjetas. Aplicando snapshot.",
                    self.id,
                    bulk_update.all_cards.len()
                );
                self.card_cache = bulk_update.all_cards;
            }
        }
    }
}


impl Handler<ActMsgCentralForceReconnect> for RegionalCoordinator {
    type Result = (); fn handle(&mut self, msg: ActMsgCentralForceReconnect, ctx: &mut Context<Self>) -> Self::Result {
        if self.central_override_addr == Some(msg.0) { return; }
        println!("[Coord. {}] Forzando reconexión al Servidor Central líder en {}", self.id, msg.0);
        self.central_override_addr = Some(msg.0);
        let (tx, rx) = mpsc::channel(100);
        self.central_conn_tx = Some(tx);
        let coord_id = self.id; let actor_addr = ctx.address(); 
        let addr = msg.0;
        actix::spawn(launch_central_connector(coord_id, actor_addr, self.vec_central_addr.clone(), Option::from(addr), rx));
    }
}

impl Handler<ActMsgStationOfflineSale> for RegionalCoordinator {
    type Result = ();

    /// Procesa reportes de ventas offline (pendiente de implementación).
    fn handle(&mut self, _msg: ActMsgStationOfflineSale, _ctx: &mut Context<Self>) -> Self::Result {
        todo!()
    }
}

impl Handler<ActMsgBulkTimeout> for RegionalCoordinator {
    type Result = ();

    /// Fuerza el envío de reportes en lote ante un timeout del temporizador.
    fn handle(&mut self, _msg: ActMsgBulkTimeout, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Coord. {}] (Cerebro): Verificando envío de bulks por timeout.",
            self.id
        );
        self.send_bulk_if_needed(true);
    }
}

impl Handler<ActMsgRegisterFailedNotifications> for RegionalCoordinator {
    type Result = ();

    /// Registra estaciones que fallaron al ser notificadas para futuros reintentos.
    fn handle(
        &mut self,
        msg: ActMsgRegisterFailedNotifications,
        ctx: &mut Context<Self>,
    ) -> Self::Result {
        println!(
            "[Coord. {}] Registrando {} estaciones fallidas para reintentos",
            self.id,
            msg.failed_stations.len()
        );

        for (station_id, station_addr) in msg.failed_stations {
            self.pending_station_notifications
                .push(StationNotificationRetry::new(station_id, station_addr));
        }

        // Programar el primer reintento en 5 segundos
        if !self.pending_station_notifications.is_empty() {
            ctx.run_later(Duration::from_secs(5), |_, ctx| {
                ctx.address().do_send(ActMsgRetryNotifyStations);
            });
        }
    }
}

impl Handler<ActMsgRetryNotifyStations> for RegionalCoordinator {
    type Result = ();

    /// Reintenta notificar a estaciones sobre un nuevo líder siguiendo política de backoff.
    fn handle(&mut self, _msg: ActMsgRetryNotifyStations, ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_leader {
            // Si ya no somos líder, limpiar la lista
            println!(
                "[Coord. {}] Ya no soy líder. Limpiando {} notificaciones pendientes.",
                self.id,
                self.pending_station_notifications.len()
            );
            self.pending_station_notifications.clear();
            return;
        }

        if self.pending_station_notifications.is_empty() {
            return;
        }

        // Obtener info del nuevo líder
        let my_addr_str = if let Some(my_info) = self.map.get(&self.id) {
            format!("{}:{}", my_info.ip, my_info.port)
        } else {
            println!(
                "[Coord. {}] Error: no se pudo obtener mi dirección",
                self.id
            );
            return;
        };

        let new_leader_msg = MsgNewLeader {
            new_leader_id: self.id as u32,
            new_leader_addr: my_addr_str,
        };

        // Filtrar estaciones que están listas para reintento
        let mut to_retry = Vec::new();
        let mut still_pending = Vec::new();

        for retry_info in self.pending_station_notifications.drain(..) {
            if retry_info.should_retry() {
                to_retry.push(retry_info);
            } else {
                still_pending.push(retry_info);
            }
        }

        // Restaurar las que aún no es tiempo de reintentar
        self.pending_station_notifications = still_pending;

        if to_retry.is_empty() {
            // Programar próximo chequeo en 1 segundo
            if !self.pending_station_notifications.is_empty() {
                ctx.run_later(Duration::from_secs(1), |_, ctx| {
                    ctx.address().do_send(ActMsgRetryNotifyStations);
                });
            }
            return;
        }

        // Solo loguear cuando realmente vamos a reintentar
        println!(
            "[Coord. {}] Reintentando notificar a {} estaciones ahora...",
            self.id,
            to_retry.len()
        );

        // Reintentar notificaciones
        let coord_id = self.id;
        let self_addr = ctx.address();

        actix::spawn(async move {
            let mut updated_retries = Vec::new();

            for mut retry_info in to_retry {
                println!(
                    "[Coord. {}] Reintento #{} para Estación {} (delay: {:?})",
                    coord_id,
                    retry_info.retry_count + 1,
                    retry_info.station_id,
                    retry_info.next_delay()
                );

                match notify_station_new_leader(
                    coord_id,
                    retry_info.station_id,
                    retry_info.station_addr,
                    new_leader_msg.clone(),
                )
                .await
                {
                    Ok(_) => {
                        println!(
                            "[Coord. {}] ✓ Estación {} notificada exitosamente en reintento #{}",
                            coord_id,
                            retry_info.station_id,
                            retry_info.retry_count + 1
                        );
                    }
                    Err(e) => {
                        println!(
                            "[Coord. {}] ✗ Estación {} falló nuevamente: {}",
                            coord_id, retry_info.station_id, e
                        );
                        // Actualizar contador y tiempo para próximo intento
                        retry_info.retry_count += 1;
                        retry_info.last_attempt = Instant::now();
                        updated_retries.push(retry_info);
                    }
                }
            }

            // Enviar los reintentos actualizados de vuelta
            if !updated_retries.is_empty() {
                self_addr.do_send(ActMsgAddRetries {
                    retries: updated_retries,
                });
            }
        });

        // Programar próximo chequeo
        let next_check_delay = Duration::from_secs(1);
        ctx.run_later(next_check_delay, |_, ctx| {
            ctx.address().do_send(ActMsgRetryNotifyStations);
        });
    }
}

impl Handler<ActMsgAddRetries> for RegionalCoordinator {
    type Result = ();

    /// Reincorpora a la lista de reintentos aquellos que continuarán reintentándose.
    fn handle(&mut self, msg: ActMsgAddRetries, _ctx: &mut Context<Self>) -> Self::Result {
        // Agregamos los reintentos actualizados preservando los contadores
        self.pending_station_notifications.extend(msg.retries);
    }
}

impl Handler<ActMsgSendToCentral> for RegionalCoordinator {
    type Result = ();

    /// Envía un mensaje hacia el Servidor Central mediante el canal dedicado si está disponible.
    fn handle(&mut self, msg: ActMsgSendToCentral, _ctx: &mut Context<Self>) {
        if let Some(tx) = &self.central_conn_tx {
            if tx.try_send(msg.0).is_err() {
                println!(
                    "[Coord. {}] (Cerebro): Error al enviar a Central (canal lleno).",
                    self.id
                );
            }
        } else {
            println!(
                "[Coord. {}] (Cerebro): Intentando enviar a Central, pero no hay conexión.",
                self.id
            );
        }
    }
}

impl Handler<ActMsgCentralConnected> for RegionalCoordinator {
    type Result = ();

    /// Notifica conexión establecida con el Servidor Central.
    fn handle(&mut self, _msg: ActMsgCentralConnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Coord. {}] (Cerebro): Conectado al Servidor Central.",
            self.id
        );
        
        if !self.pending_risk_checks.is_empty() {
            println!(
                "[Coord. {}] (Cerebro): Reenviando {} consultas de riesgo pendientes al nuevo líder...",
                self.id,
                self.pending_risk_checks.len()
            );

            if let Some(central_tx) = &self.central_conn_tx {
                for ((station_id, t_id), req) in self.pending_risk_checks.iter() {
                    let query = MsgBalanceCheckQuery {
                        subserver_id: self.id as u32,
                        card_id: req.card_id,
                        transaction_id: *t_id,
                        station_id: *station_id,
                        amount_price: req.amount_price,
                    };
                    central_tx.try_send(SubserverToCentralMsg::BalanceCheckQuery(query)).ok();
                }
            }
        }

        if self.is_leader {
            println!("[Coord. {}] (Cerebro): Re-notificando al Central que soy líder...", self.id);
            if let Some(central_tx) = &self.central_conn_tx {
                let central_msg = SubserverToCentralMsg::Coordinator(MsgCoordinator {
                    leader_id: self.id as u32,
                });
                central_tx.try_send(central_msg).ok();
            }
        }
    }
}

impl Handler<ActMsgCentralDisconnected> for RegionalCoordinator {
    type Result = ();

    /// Notifica desconexión del Servidor Central y limpia el canal de salida.
    fn handle(&mut self, _msg: ActMsgCentralDisconnected, _ctx: &mut Context<Self>) {
        println!("[Coord. {}] (Cerebro): Desconectado del Servidor Central. Tarea de reconexión está activa.", self.id);
        self.central_conn_tx = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::messages::{SubserverToCentralMsg, SubserverToStationMsg};
    use std::net::Ipv4Addr;
    use tokio::sync::mpsc;
    use std::time::Duration;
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
    struct ExecSendBulk { force: bool }

    impl Handler<ExecSendBulk> for RegionalCoordinator {
        type Result = ();
        fn handle(&mut self, msg: ExecSendBulk, _ctx: &mut Context<Self>) -> Self::Result {
            self.send_bulk_if_needed(msg.force);
        }
    }

    #[derive(Message)]
    #[rtype(result = "()")]
    struct SetCentralTx(pub mpsc::Sender<SubserverToCentralMsg>);

    impl Handler<SetCentralTx> for RegionalCoordinator {
        type Result = ();
        fn handle(&mut self, msg: SetCentralTx, _ctx: &mut Context<Self>) -> Self::Result {
            self.central_conn_tx = Some(msg.0);
        }
    }

    #[derive(Message)]
    #[rtype(result = "()")]
    struct AddUnreported { card_id: usize, amount: u64 }

    impl Handler<AddUnreported> for RegionalCoordinator {
        type Result = ();
        fn handle(&mut self, msg: AddUnreported, _ctx: &mut Context<Self>) -> Self::Result {
            *self.unreported_spent.entry(msg.card_id).or_default() += msg.amount;
        }
    }

    fn make_map_with_central_and_self(self_id: usize) -> HashMap<usize, ProcesoInfo> {
        let mut map = HashMap::new();
        map.insert(self_id, ProcesoInfo { id: self_id, role: "subservidor".into(), ip: Ipv4Addr::LOCALHOST, port: 0 });
        map.insert(9999, ProcesoInfo { id: 9999, role: "central_server".into(), ip: Ipv4Addr::LOCALHOST, port: 0 });
        map
    }

    #[actix_rt::test]
    async fn new_requires_central_in_map() {
        let mut map = HashMap::new();
        map.insert(1, ProcesoInfo { id: 1, role: "subservidor".into(), ip: Ipv4Addr::LOCALHOST, port: 0 });
        let rc = RegionalCoordinator::new(1, map);
        assert!(rc.is_err());
    }

    #[actix_rt::test]
    async fn send_bulk_if_needed_forced_sends_and_clears() {
        let rc = RegionalCoordinator::new(1, make_map_with_central_and_self(1)).unwrap().start();
        let (tx, mut rx) = mpsc::channel::<SubserverToCentralMsg>(10);
        rc.do_send(SetCentralTx(tx));
        rc.do_send(AddUnreported { card_id: 7, amount: 150 });
        rc.send(ExecSendBulk { force: true }).await.unwrap();
        let sent = rx.recv().await.expect("bulk message");
        match sent {
            SubserverToCentralMsg::ReportBulk(b) => {
                assert_eq!(b.bulks.get(&7), Some(&150));
            }
            other => panic!("unexpected message: {:?}", other),
        }
        let snap = rc.send(GetCoordSnapshot).await.unwrap();
        assert_eq!(snap.unreported_total, 0);
    }

    #[actix_rt::test]
    async fn register_station_adds_active_station() {
        let rc = RegionalCoordinator::new(2, make_map_with_central_and_self(2)).unwrap().start();
        let (tx, _rx) = mpsc::channel::<SubserverToStationMsg>(10);
        rc.do_send(ActMsgRegisterStation { station_id: 42, tx });
        let snap = rc.send(GetCoordSnapshot).await.unwrap();
        assert_eq!(snap.stations, 1);
    }

    #[test]
    fn retry_policy_next_delay_and_should_retry() {
        let mut r = StationNotificationRetry { station_id: 1, station_addr: "127.0.0.1:0".parse().unwrap(), retry_count: 0, last_attempt: Instant::now() - Duration::from_secs(6) };
        assert_eq!(r.next_delay(), Duration::from_secs(5));
        assert!(r.should_retry());
        r.retry_count = 2;
        assert_eq!(r.next_delay(), Duration::from_secs(20));
    }
}
