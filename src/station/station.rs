use crate::config::ProcesoInfo;
use crate::station::pump::Pump;
use crate::utils::messages::{ActMsgPaymentResponse, ActMsgProcessVehicleRequest, MsgAskForSale, MsgConnectionLost, MsgConnectionRestored, MsgFinalDecision, MsgHandshakeStation, MsgHandshakeSubserver, MsgPaymentRequest, MsgUpdateSubserverAddr, StationListenerClientType, StationToSubserverMsg, SubserverToStationMsg, VehicleChargeRequest, VehicleChargeResponse};
use crate::utils::types::{OfflineSale, StationCardCache, SubserverClientType};
use actix::prelude::*;
use bincode;
use rand::Rng;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::vec;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::oneshot;
use tokio::sync::RwLock as TokioRwLock;
use tokio::time::{sleep, Duration};

const NUM_PUMPS: usize = 4;

pub struct Station {
    id: u32,
    subserver_addr: Arc<TokioRwLock<SocketAddr>>,
    listen_addr: SocketAddr,
    map: HashMap<usize, ProcesoInfo>,
    is_online: bool,
    offline_buffer: Vec<OfflineSale>,
    current_offline_session_spent: HashMap<usize, u64>,
    card_cache: HashMap<usize, StationCardCache>,
    transaction_counter: u64,
    pending_requests: HashMap<u64, Addr<Pump>>,
    ear_tx: Option<Sender<Vec<u8>>>,
    pump_addrs: Vec<Addr<Pump>>,
}

impl Station {
    pub fn new(
        id: u32,
        subserver_addr: SocketAddr,
        listen_addr: SocketAddr,
        map: HashMap<usize, ProcesoInfo>,
    ) -> Self {
        Station {
            id,
            subserver_addr: Arc::new(TokioRwLock::new(subserver_addr)),
            listen_addr,
            map,
            is_online: false,
            offline_buffer: vec![],
            current_offline_session_spent: HashMap::new(),
            card_cache: HashMap::new(),
            transaction_counter: 0,
            pending_requests: HashMap::new(),
            ear_tx: None,
            pump_addrs: Vec::with_capacity(NUM_PUMPS),
        }
    }
}

impl Actor for Station {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Estación {}] (Cerebro): Iniciado.", self.id);

        for i in 0..NUM_PUMPS {
            let pump_addr = Pump::new(i, ctx.address().clone()).start();
            self.pump_addrs.push(pump_addr);
        }
        println!(
            "[Estación {}] (Cerebro): {} Surtidores creados.",
            self.id, NUM_PUMPS
        );

        let (tx, rx) = mpsc::channel(100);
        self.ear_tx = Some(tx);
        let self_addr = ctx.address();
        let subserver_addr_clone = self.subserver_addr.clone();
        let station_id = self.id;
        actix::spawn(async move {
            launch_station_ear(station_id, self_addr, subserver_addr_clone, rx).await;
        });

        let station_id_clone = self.id;
        let listen_addr = self.listen_addr;
        let pump_addrs_clone = self.pump_addrs.clone();
        let self_addr_clone = ctx.address();
        let subserver_addr_shared_clone = self.subserver_addr.clone();
        actix::spawn(async move {
            launch_station_listener(
                station_id_clone,
                listen_addr,
                pump_addrs_clone,
                self_addr_clone,
                subserver_addr_shared_clone,
            )
                .await;
        });
    }
}
async fn launch_station_listener(
    station_id: u32,
    listen_addr: SocketAddr,
    pump_addrs: Vec<Addr<Pump>>,
    station_addr: Addr<Station>,
    subserver_addr: Arc<TokioRwLock<SocketAddr>>,
) {
    let listener = match TcpListener::bind(listen_addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!(
                "[Estación {} Listener]: Error al bindear en {}: {}",
                station_id, listen_addr, e
            );
            return;
        }
    };

    println!(
        "[Estación {} Listener]: Escuchando en {}",
        station_id, listen_addr
    );

    loop {
        match listener.accept().await {
            Ok((stream, peer_addr)) => {
                println!(
                    "[Estación {} Listener]: Nueva conexión desde {}",
                    station_id, peer_addr
                );
                let pumps = pump_addrs.clone();
                let station_addr_clone = station_addr.clone();
                let subserver_addr_clone = subserver_addr.clone();
                actix::spawn(async move {
                    handle_incoming_connection(
                        station_id,
                        stream,
                        pumps,
                        station_addr_clone,
                        subserver_addr_clone,
                    )
                    .await;
                });
            }
            Err(e) => {
                eprintln!(
                    "[Estación {} Listener]: Error al aceptar conexión: {}",
                    station_id, e
                );
            }
        }
    }
}

async fn handle_incoming_connection(
    station_id: u32,
    mut stream: TcpStream,
    pump_addrs: Vec<Addr<Pump>>,
    station_addr: Addr<Station>,
    subserver_addr: Arc<TokioRwLock<SocketAddr>>,
) {
    let len = match stream.read_u32().await {
        Ok(l) if l > 0 => l,
        _ => {
            eprintln!(
                "[Estación {} Listener]: Error al leer longitud de handshake",
                station_id
            );
            return;
        }
    };

    let mut buf = vec![0u8; len as usize];
    if stream.read_exact(&mut buf).await.is_err() {
        eprintln!(
            "[Estación {} Listener]: Error al leer payload de handshake",
            station_id
        );
        return;
    }

    match bincode::deserialize::<MsgHandshakeStation>(&buf) {
        Ok(handshake) => match handshake.client_type {
            StationListenerClientType::Vehicle => {
                println!(
                    "[Estación {} Listener]: Conexión identificada como [Vehículo]",
                    station_id
                );
                handle_vehicle_request(station_id, stream, pump_addrs).await;
            }
            StationListenerClientType::Coordinator(coord_id) => {
                println!(
                    "[Estación {} Listener]: Conexión identificada como [Coordinador {}]",
                    station_id, coord_id
                );
                handle_coordinator_notification(station_id, stream, station_addr, subserver_addr)
                    .await;
            }
        },
        Err(e) => {
            eprintln!(
                "[Estación {} Listener]: Error al deserializar MsgHandshakeStation: {}",
                station_id, e
            );
        }
    }
}

async fn handle_coordinator_notification(
    station_id: u32,
    mut stream: TcpStream,
    station_addr: Addr<Station>,
    subserver_addr: Arc<TokioRwLock<SocketAddr>>,
) {
    let len = match stream.read_u32().await {
        Ok(l) if l > 0 => l,
        _ => {
            eprintln!("[Estación {} Listener]: Coordinador cerró conexión antes de enviar MsgNewLeader", station_id);
            return;
        }
    };

    let mut buf = vec![0u8; len as usize];
    if stream.read_exact(&mut buf).await.is_err() {
        eprintln!(
            "[Estación {} Listener]: Error al leer payload de MsgNewLeader",
            station_id
        );
        return;
    }

    match bincode::deserialize::<SubserverToStationMsg>(&buf) {
        Ok(SubserverToStationMsg::NewLeader(new_leader)) => {
            println!(
                "[Estación {} Listener]: ¡Nuevo líder detectado! ID={}, Addr={}",
                station_id, new_leader.new_leader_id, new_leader.new_leader_addr
            );

            match new_leader.new_leader_addr.parse::<SocketAddr>() {
                Ok(new_addr) => {
                    println!(
                        "[Estación {} Listener]: Actualizando líder a {}",
                        station_id, new_addr
                    );

                    *subserver_addr.write().await = new_addr;

                    station_addr.do_send(MsgUpdateSubserverAddr { new_addr });
                }
                Err(e) => {
                    eprintln!(
                        "[Estación {} Listener]: Error al parsear dirección: {}",
                        station_id, e
                    );
                }
            }
        }
        _ => {
            eprintln!(
                "[Estación {} Listener]: Mensaje inesperado del coordinador (se esperaba NewLeader)",
                station_id
            );
        }
    }
}

async fn handle_vehicle_request(
    station_id: u32,
    mut stream: TcpStream,
    pump_addrs: Vec<Addr<Pump>>,
) {
    let len = match stream.read_u32().await {
        Ok(l) if l > 0 => l,
        _ => {
            eprintln!(
                "[Estación {} Listener]: Vehículo cerró conexión antes de enviar Request",
                station_id
            );
            return;
        }
    };

    let mut buf = vec![0u8; len as usize];
    if stream.read_exact(&mut buf).await.is_err() {
        eprintln!(
            "[Estación {} Listener]: Error al leer payload de VehicleChargeRequest",
            station_id
        );
        return;
    }

    match bincode::deserialize::<VehicleChargeRequest>(&buf) {
        Ok(request) => {
            if pump_addrs.is_empty() {
                eprintln!("[VehicleConn]: No hay surtidores configurados");
                return;
            }
            let mut rng = rand::rng();
            let pump_idx = rng.random_range(0..pump_addrs.len());
            let pump = pump_addrs[pump_idx].clone();

            let (tx, rx) = oneshot::channel::<VehicleChargeResponse>();

            pump.do_send(ActMsgProcessVehicleRequest {
                request,
                sender: tx,
            });

            match rx.await {
                Ok(response) => {
                    if let Ok(payload) = bincode::serialize(&response) {
                        let len = payload.len() as u32;
                        if stream.write_u32(len).await.is_err()
                            || stream.write_all(&payload).await.is_err()
                        {
                            eprintln!("[VehicleConn]: Error al enviar respuesta al vehículo");
                        }
                    }
                }
                Err(e) => {
                    eprintln!("[VehicleConn]: El actor Pump falló al responder: {}", e);
                }
            }
        }
        Err(e) => {
            eprintln!(
                "[Estación {} Listener]: Error al deserializar VehicleChargeRequest: {}",
                station_id, e
            );
        }
    }
}
async fn launch_station_ear(
    station_id: u32,
    cerebro_addr: Addr<Station>,
    subserver_addr: Arc<TokioRwLock<SocketAddr>>,
    mut receiver: Receiver<Vec<u8>>,
) {
    loop {
        let current_addr = *subserver_addr.read().await;
        println!(
            "[Estación {} Oreja]: Intentando conectar a Subservidor en {}...",
            station_id, current_addr
        );

        match TcpStream::connect(current_addr).await {
            Ok(stream) => {
                println!("[Estación {} Oreja]: Conectado.", station_id);
                let (mut reader, mut writer) = stream.into_split();

                let handshake = MsgHandshakeSubserver {
                    client_type: SubserverClientType::Station,
                    id: station_id,
                };
                if let Ok(payload) = bincode::serialize(&handshake) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err()
                        || writer.write_all(&payload).await.is_err()
                    {
                        println!(
                            "[Estación {} Oreja]: Error al enviar Handshake.",
                            station_id
                        );
                        break;
                    }
                } else {
                    println!(
                        "[Estación {} Oreja]: Error al serializar Handshake.",
                        station_id
                    );
                    break;
                }
                cerebro_addr.do_send(MsgConnectionRestored);

                loop {
                    tokio::select! {
                        Some(payload) = receiver.recv() => {
                            let len = payload.len() as u32;
                            if writer.write_u32(len).await.is_err() { break; }
                            if writer.write_all(&payload).await.is_err() { break; }
                        }

                        res = reader.read_u32() => {
                            match res {
                                Ok(len) => {
                                    if len == 0 { continue; }
                                    let mut buf = vec![0u8; len as usize];
                                    if let Err(e) = reader.read_exact(&mut buf).await {
                                        println!("[Estación {} Oreja]: Error al leer payload: {}.", station_id, e);
                                        break;
                                    }

                                    match bincode::deserialize::<SubserverToStationMsg>(&buf) {
                                        Ok(SubserverToStationMsg::PaymentResponse(response)) => {
                                            cerebro_addr.do_send(ActMsgPaymentResponse(response));
                                        }
                                        Ok(SubserverToStationMsg::SyncAck(ack)) => {
                                            println!("[Estación {} Oreja]: Recibido MsgSyncAck (Handler no implementado)", station_id);
                                            todo!()
                                        }
                                        Ok(SubserverToStationMsg::NewLeader(new_leader)) => {
                                            println!(
                                                "[Estación {} Oreja]: ¡Nuevo líder detectado! ID={}, Addr={}",
                                                station_id, new_leader.new_leader_id, new_leader.new_leader_addr
                                            );

                                            match new_leader.new_leader_addr.parse::<SocketAddr>() {
                                                Ok(new_addr) => {
                                                    println!(
                                                        "[Estación {} Oreja]: Reconectando al nuevo líder en {}...",
                                                        station_id, new_addr
                                                    );

                                                    *subserver_addr.write().await = new_addr;

                                                    cerebro_addr.do_send(MsgUpdateSubserverAddr { new_addr });

                                                    break;
                                                }
                                                Err(e) => {
                                                    println!(
                                                        "[Estación {} Oreja]: Error al parsear dirección del nuevo líder: {}",
                                                        station_id, e
                                                    );
                                                }
                                            }
                                        }
                                        Err(e) => {
                                            println!("[Estación {} Oreja]: Mensaje desconocido recibido (Error: {}).", station_id, e);
                                        }
                                    }
                                }
                                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                                    println!("[Estación {} Oreja]: Subservidor cerró la conexión.", station_id);
                                    break;
                                }
                                Err(e) => {
                                    println!("[Estación {} Oreja]: Error de red: {}.", station_id, e);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            Err(e) => {
                println!(
                    "[Estación {} Oreja]: Error al conectar: {}. Reintentando en 5s...",
                    station_id, e
                );
            }
        }
        cerebro_addr.do_send(MsgConnectionLost);
        sleep(Duration::from_secs(5)).await;
    }
}

impl Handler<MsgAskForSale> for Station {
    type Result = ();

    fn handle(&mut self, msg: MsgAskForSale, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Estación {}] (Cerebro): Recibida MsgAskForSale de Surtidor.",
            self.id
        );
        //todo!: Por ahora hacemos que si esta offline apruebe todo
        if !self.is_online {
            println!("[Estación {}]: OFFLINE. Aprobando venta.", self.id);
            msg.pump_addr.do_send(MsgFinalDecision {
                approved: true,
                reason: Some("Estación sin conexión".to_string()),
            });
            return;
        }

        let t_id = self.transaction_counter;
        self.transaction_counter += 1;

        self.pending_requests.insert(t_id, msg.pump_addr.clone());

        let request = MsgPaymentRequest {
            station_id: self.id,
            card_id: msg.card_id,
            amount_price: msg.amount_price,
            transaction_id: t_id,
        };

        let msg_to_send = StationToSubserverMsg::PaymentRequest(request);

        match bincode::serialize(&msg_to_send) {
            Ok(payload) => {
                if let Some(tx) = &self.ear_tx {
                    if let Err(e) = tx.try_send(payload) {
                        println!(
                            "[Estación {}] (Cerebro): Error al enviar a Oreja: {}",
                            self.id, e
                        );
                        self.pending_requests.remove(&t_id);
                        msg.pump_addr.do_send(MsgFinalDecision {
                            approved: false,
                            reason: Some("Error de conexión interna".to_string()),
                        });
                    }
                }
            }
            Err(e) => {
                println!(
                    "[Estación {}] (Cerebro): Error al serializar: {}",
                    self.id, e
                );
                self.pending_requests.remove(&t_id);
                msg.pump_addr.do_send(MsgFinalDecision {
                    approved: false,
                    reason: Some("Error de serialización".to_string()),
                });
            }
        }
    }
}

impl Handler<ActMsgPaymentResponse> for Station {
    type Result = ();

    fn handle(&mut self, msg: ActMsgPaymentResponse, _ctx: &mut Context<Self>) -> Self::Result {
        let response = msg.0;

        println!(
            "[Estación {}] (Cerebro): Recibida respuesta (t_id: {})",
            self.id, response.transaction_id
        );

        if let Some(pump_addr) = self.pending_requests.remove(&response.transaction_id) {
            pump_addr.do_send(MsgFinalDecision {
                approved: response.approved,
                reason: response.reason,
            });
        } else {
            println!(
                "[Estación {}]: t_id {} no encontrado en pending_requests",
                self.id, response.transaction_id
            );
        }
    }
}

impl Handler<MsgConnectionLost> for Station {
    type Result = ();

    fn handle(&mut self, _msg: MsgConnectionLost, _ctx: &mut Context<Self>) -> Self::Result {
        if self.is_online {
            println!(
                "[Estación {}] (Cerebro): Conexión perdida. Modo OFFLINE.",
                self.id
            );
            self.is_online = false;
        }
    }
}

impl Handler<MsgConnectionRestored> for Station {
    type Result = ();

    fn handle(&mut self, _msg: MsgConnectionRestored, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_online {
            println!(
                "[Estación {}] (Cerebro): Conexión recuperada. Modo ONLINE.",
                self.id
            );
            self.is_online = true;
        }
    }
}

impl Handler<MsgUpdateSubserverAddr> for Station {
    type Result = ();

    fn handle(&mut self, msg: MsgUpdateSubserverAddr, _ctx: &mut Context<Self>) -> Self::Result {
        let subserver_addr = self.subserver_addr.clone();
        let new_addr = msg.new_addr;

        actix::spawn(async move {
            let old = *subserver_addr.read().await;
            *subserver_addr.write().await = new_addr;
            println!(
                "[Estación] (Cerebro): Dirección de Subservidor actualizada: {} -> {}",
                old, new_addr
            );
        });
    }
}