use crate::utils::messages::{ActMsgBulkTimeout, ActMsgCentralConnected, ActMsgCentralDisconnected, ActMsgCentralMessage, ActMsgPeerDisconnected, ActMsgPeerMessage, ActMsgRegisterPeer, ActMsgRegisterStation, ActMsgSendToCentral, ActMsgSendToPeer, ActMsgStationDisconnected, ActMsgStationOfflineSale, ActMsgStationPaymentRequest, CentralToSubserverMsg, MsgHandshakeCentralServer, MsgHandshakeSubserver, MsgPaymentRequest, MsgReportBulk, PeerToPeerMsg, SubserverToCentralMsg};
use crate::utils::types::{CentralServerClientType, FullCardData, SubserverClientType};
use actix::prelude::*;
use std::collections::HashMap;
use std::net::{SocketAddr};
use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::sync::mpsc::{Receiver, Sender};
use crate::config::ProcesoInfo;
use crate::regional_coord::peer_connection::PeerConnection;
use crate::regional_coord::station_connection::StationConnection;

const BULK_TIMEOUT_SECS: u64 = 10;
const BULK_MIN_AMOUNT: u64 = 1000;

pub struct RegionalCoordinator {
    id: usize,
    map: HashMap<usize, ProcesoInfo>,
    card_cache: HashMap<usize, FullCardData>,
    unreported_spent: HashMap<usize, u64>,
    last_station_sale_timestamp: HashMap<u32, u64>,
    is_leader: bool,
    pending_risk_checks: HashMap<(u32, u64), MsgPaymentRequest>,
    leader_id: usize,
    active_stations: HashMap<u32, Addr<StationConnection>>,
    active_peers: HashMap<u32, Addr<PeerConnection>>,
    central_conn_tx: Option<Sender<SubserverToCentralMsg>>,
}

impl RegionalCoordinator {
    pub fn new(id: usize, map: HashMap<usize, ProcesoInfo>) -> Result<Self, Box<dyn std::error::Error>> {
        println!(
            "[Coord. {}] (Cerebro): Creado. Asumiendo rol de Líder (ID {}).",
            id, id
        ); //todo!:logica bully omitida

        if !map.values().any(|info| info.role == "central_server") {
            let msg = format!("[Coord. {}] Error: 'central_server' no encontrado en map.", id);
            eprintln!("{}", msg);
            return Err(Box::new(std::io::Error::new(std::io::ErrorKind::NotFound, msg)));
        }

        Ok(RegionalCoordinator {
            id,
            map,
            card_cache: HashMap::new(),
            unreported_spent: HashMap::new(),
            last_station_sale_timestamp: HashMap::new(),
            is_leader: true,
            pending_risk_checks: HashMap::new(),
            leader_id: id,
            active_stations: HashMap::new(),
            active_peers: HashMap::new(),
            central_conn_tx: None,
        })
    }

    fn get_my_listen_addr(&self) -> Option<SocketAddr> {
        let id_usize = self.id as usize;
        self.map.get(&id_usize).and_then(|info| {
            format!("{}:{}", info.ip, info.port).parse::<SocketAddr>().ok()
        })
    }

    fn get_central_server_addr(&self) -> Option<SocketAddr> {
        self.map.values().find(|info| info.role == "central_server").and_then(|info| {
            format!("{}:{}", info.ip, info.port).parse::<SocketAddr>().ok()
        })
    }

    fn schedule_bulk_timeout_check(&self, ctx: &mut Context<Self>) {
        ctx.run_later(Duration::from_secs(BULK_TIMEOUT_SECS), |act, ctx| {
            ctx.address().do_send(ActMsgBulkTimeout);
            act.schedule_bulk_timeout_check(ctx);
        });
    }

    fn send_bulk_if_needed(&mut self, force: bool) {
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
                println!("[Coord. {}] Canal de CentralConn lleno → bulk retenido", self.id);
            }
        } else {
            println!("[Coord. {}] Sin conexión al Central → bulk retenido", self.id);
        }
    }
}

impl Actor for RegionalCoordinator {
    type Context = Context<Self>;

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

        if let Some(central_addr) = self.get_central_server_addr() {
            let (tx, rx) = mpsc::channel(100);
            self.central_conn_tx = Some(tx);

            actix::spawn(launch_central_connector(
                self.id,
                ctx.address(),
                central_addr,
                rx,
            ));
        }
        self.schedule_bulk_timeout_check(ctx);
    }
}

async fn launch_central_connector(
    coord_id: usize,
    cerebro_addr: Addr<RegionalCoordinator>,
    central_addr: SocketAddr,
    mut receiver: Receiver<SubserverToCentralMsg>,
) {
    loop {
        println!(
            "[Coord. {} CentralConn]: Intentando conectar a Servidor Central en {}...",
            coord_id, central_addr
        );

        match TcpStream::connect(central_addr).await {
            Ok(stream) => {
                println!("[Coord. {} CentralConn]: Conectado.", coord_id);
                cerebro_addr.do_send(ActMsgCentralConnected);
                let (mut reader, mut writer) = stream.into_split();

                loop {
                    tokio::select! {
                        //lee del receiver, cerebro --> oreja --> red
                        Some(msg_to_send) = receiver.recv() => {
                            let payload = match bincode::serialize(&msg_to_send) {
                                Ok(p) => p,
                                Err(e) => {
                                    println!("[Coord. {} CentralConn]: Error al serializar: {}", coord_id, e);
                                    continue;
                                }
                            };

                            let len = payload.len() as u32;
                            if writer.write_u32(len).await.is_err() {
                                println!("[Coord. {} CentralConn]: Error al escribir longitud.", coord_id);
                                break;
                            }
                            if writer.write_all(&payload).await.is_err() {
                                println!("[Coord. {} CentralConn]: Error al escribir payload.", coord_id);
                                break;
                            }
                        }

                        //red --> oreja --> cerebro
                        res = reader.read_u32() => {
                            match res {
                                Ok(len) if len > 0 => {
                                    let mut buf = vec![0u8; len as usize];
                                    if let Err(e) = reader.read_exact(&mut buf).await {
                                        println!("[Coord. {} CentralConn]: Error al leer payload: {}.", coord_id, e);
                                        break;
                                    }

                                    match bincode::deserialize::<CentralToSubserverMsg>(&buf) {
                                        Ok(msg_from_central) => {
                                            cerebro_addr.do_send(ActMsgCentralMessage(msg_from_central));
                                        }
                                        Err(e) => {
                                            println!("[Coord. {} CentralConn]: Mensaje desconocido recibido: {}.", coord_id, e);
                                        }
                                    }
                                }
                                Ok(_) => {
                                    println!("[Coord. {} CentralConn]: Servidor Central cerró conexión (len 0).", coord_id);
                                    break;
                                }
                                Err(e) => {
                                    println!("[Coord. {} CentralConn]: Error de red: {}.", coord_id, e);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            Err(e) => {
                println!("[Coord. {} CentralConn]: Error al conectar: {}.", coord_id, e);
            }
        }

        cerebro_addr.do_send(ActMsgCentralDisconnected);
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}


async fn launch_unified_server (coord_id: usize, coordinator_addr: Addr<RegionalCoordinator>, listen_addr: SocketAddr) {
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

    println!("[Coord. {}] Servidor unificado escuchando en {}", coord_id, listen_addr);

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                println!("[Coord. {}] Nueva conexión entrante desde {}", coord_id, addr);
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

async fn handle_incoming_connection(coord_id: usize, coordinator_addr: Addr<RegionalCoordinator>, mut stream: TcpStream) {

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
    println!("[Coord. {}] Handshake {:?} recibido de subservidor ID {}", coord_id, handshake.client_type, handshake.id);
    
    match handshake.client_type {
        SubserverClientType::Station => {
            let station_conn = StationConnection::new(handshake.id, stream, coordinator_addr.clone()).start();
            coordinator_addr.do_send(ActMsgRegisterStation {
                station_id: handshake.id,
                addr: station_conn,
            });
        }
        SubserverClientType::PeerSubserver => {
            let peer_conn = PeerConnection::new(handshake.id, stream, coordinator_addr.clone()).start();
            coordinator_addr.do_send(ActMsgRegisterPeer {
                peer_id: handshake.id,
                addr: peer_conn,
            });
        }
    }
}

impl Handler<ActMsgRegisterStation> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, msg: ActMsgRegisterStation, _ctx: &mut Context<Self>) {
        println!("[Coord. {}] (Cerebro): Estación registrada con ID {}", self.id, msg.station_id);
        self.active_stations.insert(msg.station_id, msg.addr);
    }
}

impl Handler<ActMsgRegisterPeer> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, msg: ActMsgRegisterPeer, _ctx: &mut Context<Self>) {
        println!("[Coord. {}] (Cerebro): Par subservidor registrado con ID {}", self.id, msg.peer_id);
        self.active_peers.insert(msg.peer_id, msg.addr);
    }
}

impl Handler<ActMsgStationDisconnected> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, msg: ActMsgStationDisconnected, _ctx: &mut Context<Self>) {
        println!("[Coord. {}] (Cerebro): Estación desconectada con ID {}", self.id, msg.station_id);
        self.active_stations.remove(&msg.station_id);
    }
}

impl Handler<ActMsgPeerDisconnected> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, msg: ActMsgPeerDisconnected, _ctx: &mut Context<Self>) {
        println!("[Coord. {}] (Cerebro): Par subservidor desconectado con ID {}", self.id, msg.peer_id);
        self.active_peers.remove(&msg.peer_id);
        //todo!: si era el lider aca se deberia enviar mensaje election.
    }
}

impl Handler<ActMsgPeerMessage> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, msg: ActMsgPeerMessage, _ctx: &mut Context<Self>) {
        println!("[Coord. {}] Mensaje de peer {}: {:?}", self.id, msg.peer_id, msg.msg);
        match msg.msg {
            PeerToPeerMsg::Election(id) => {
                // todo!: lógica bully
            }
            PeerToPeerMsg::Ping(_) => {
                if let Some(peer_addr) = self.active_peers.get(&msg.peer_id) {
                    peer_addr.do_send(ActMsgSendToPeer(PeerToPeerMsg::Pong(self.id as u32)));
                }
            }
            _ => {}
        }
    }
}

impl Handler<ActMsgStationPaymentRequest> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, msg: ActMsgStationPaymentRequest, _ctx: &mut Context<Self>) -> Self::Result {
        todo!()
    }
}
impl Handler<ActMsgStationOfflineSale> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, msg: ActMsgStationOfflineSale, _ctx: &mut Context<Self>) -> Self::Result {
        todo!()
    }
}

impl Handler<ActMsgBulkTimeout> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, _msg: ActMsgBulkTimeout, _ctx: &mut Context<Self>) -> Self::Result {
        todo!()
    }
}


impl Handler<ActMsgSendToCentral> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, msg: ActMsgSendToCentral, _ctx: &mut Context<Self>) {
        if let Some(tx) = &self.central_conn_tx {
            if tx.try_send(msg.0).is_err() {
                println!("[Coord. {}] (Cerebro): Error al enviar a Central (canal lleno).", self.id);
            }
        } else {
            println!("[Coord. {}] (Cerebro): Intentando enviar a Central, pero no hay conexión.", self.id);
            // TODO: Podrías encolar el mensaje para reintentar?
        }
    }
}

impl Handler<ActMsgCentralConnected> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, _msg: ActMsgCentralConnected, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coord. {}] (Cerebro): Conectado al Servidor Central.", self.id);

        if let Some(tx) = &self.central_conn_tx {
            let handshake = SubserverToCentralMsg::Handshake(MsgHandshakeCentralServer {
                client_type: CentralServerClientType::RegionalCoordinator,
                id: self.id as u32,
            });
            if tx.try_send(handshake).is_err() {
                println!("[Coord. {}] (Cerebro): Error al enviar Handshake a Central (canal lleno).", self.id);
            }
        }
    }
}

impl Handler<ActMsgCentralMessage> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, msg: ActMsgCentralMessage, _ctx: &mut Context<Self>) {
        match msg.0 {
            CentralToSubserverMsg::BalanceCheckResponse(resp) => {
                println!("[Coord. {}] (Cerebro): Recibida BalanceCheckResponse.", self.id);
                // todo: procesar respuesta de zona de riesgo
            }
            CentralToSubserverMsg::GlobalCacheUpdate(update) => {
                println!("[Coord. {}] (Cerebro): Recibida GlobalCacheUpdate para tarjeta {}.", self.id, update.card_id);
                self.card_cache.insert(update.card_id, update.data);
            }
        }
    }
}

impl Handler<ActMsgCentralDisconnected> for RegionalCoordinator {
    type Result = ();

    fn handle(&mut self, _msg: ActMsgCentralDisconnected, _ctx: &mut Context<Self>) {
        println!("[Coord. {}] (Cerebro): Desconectado del Servidor Central. Tarea de reconexión está activa.", self.id);
        self.central_conn_tx = None;
    }
}