use std::cmp::min;
use crate::config::ProcesoInfo;
use crate::station::offline_storage::{
    MsgAppendSale, OfflineStorage,
};
use crate::station::pump::Pump;
use crate::utils::messages::{ActMsgBatchAckTimeout, ActMsgGlobalCacheBulkUpdate, ActMsgOfflineAck, ActMsgPaymentResponse, ActMsgPaymentTimeout, ActMsgProcessVehicleRequest, MsgAskForSale, MsgConnectionLost, MsgConnectionRestored, MsgFinalDecision, MsgHandshakeStation, MsgHandshakeSubserver, MsgLoadAll, MsgLoadBatchId, MsgPaymentRequest, MsgReportOfflineSalesBulk, MsgSaveBatchId, MsgUpdateStorage, MsgUpdateSubserverAddr, StationListenerClientType, StationToSubserverMsg, SubserverToStationMsg, VehicleChargeRequest, VehicleChargeResponse};
use crate::utils::types::{OfflineBatchId, OfflineSale, StationCardCache, SubserverClientType, MAX_BATCH_RETRIES, TIMEOUT_WAITING_OFFLINE_ACK, TIMEOUT_WAITING_PAYMENT_RESPONSE};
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

/// Actor que representa una estación y coordina surtidores, pagos y estado de conectividad.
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
    pending_ack_buffer: Option<(OfflineBatchId, Vec<OfflineSale>, u32)>,
    batch_id_counter: OfflineBatchId,
    offline_storage: Addr<OfflineStorage>,
}

impl Station {
    /// Crea una nueva estación inicialmente en modo OFFLINE y sin surtidores instanciados.
    pub fn new(
        id: u32,
        subserver_addr: SocketAddr,
        listen_addr: SocketAddr,
        map: HashMap<usize, ProcesoInfo>,
    ) -> Self {
        let offline_storage = OfflineStorage::new(id).start();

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
            pending_ack_buffer: None,
            batch_id_counter: 1,
            offline_storage,
        }
    }
    fn try_send_pending_batch(&mut self, ctx: &mut Context<Self>) {
        if let Some(_) = &mut self.pending_ack_buffer {
            return;
        }

        if !self.offline_buffer.is_empty() {
            let batch_id = self.batch_id_counter;
            self.batch_id_counter += 1;
            
            self.offline_storage.do_send(MsgSaveBatchId(self.batch_id_counter));
            let sales_to_send = std::mem::take(&mut self.offline_buffer);

            println!("[Estación {}]: Enviando BULK #{} ({} ventas). Intento 1.", self.id, batch_id, sales_to_send.len());

            let msg = MsgReportOfflineSalesBulk {
                station_id: self.id,
                batch_id,
                sales: sales_to_send.clone(),
            };

            self.pending_ack_buffer = Some((batch_id, sales_to_send, 0));

            self.send_bulk_to_network(msg);

            ctx.run_later(Duration::from_secs(TIMEOUT_WAITING_OFFLINE_ACK as u64), move |_, ctx| {
                ctx.address().do_send(ActMsgBatchAckTimeout { batch_id });
            });
        }
    }

    fn send_bulk_to_network(&self, msg: MsgReportOfflineSalesBulk) {
        if let Some(tx) = &self.ear_tx {
            match bincode::serialize(&StationToSubserverMsg::ReportOfflineSalesBulk(msg)) {
                Ok(payload) => {
                    let _ = tx.try_send(payload);
                }
                Err(e) => println!("Error serializando: {}", e),
            }
        }
    }
}

impl Actor for Station {
    type Context = Context<Self>;

    /// Inicializa surtidores y lanza tareas asíncronas de escucha de vehículos y conexión al subservidor.
    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Estación {}] (Cerebro): Iniciado.", self.id);

        for i in 0..NUM_PUMPS {
            let pump_addr = Pump::new(i, ctx.address().clone()).start();
            self.pump_addrs.push(pump_addr);
        }

        let storage = self.offline_storage.clone();
        println!("[Estación {}] Recuperando ventas persistidas...", self.id);

        storage.send(MsgLoadAll)
            .into_actor(self)
            .map(|res, act, _ctx| {
                if let Ok(sales) = res {
                    if !sales.is_empty() {
                        println!("[Estación {}] Recuperadas {} ventas del disco.", act.id, sales.len());
                        act.offline_buffer.extend(sales);
                    }
                }
            })
            .wait(ctx);
        
        let storage2 = self.offline_storage.clone();
        storage2.send(MsgLoadBatchId)
            .into_actor(self)
            .map(|res, act, _ctx| {
                if let Ok(id) = res {
                    act.batch_id_counter = id;
                    // println!("[Estación {}] Contador de lotes inicializado en {}.", act.id, id);
                }
            })
            .wait(ctx);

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

/// Inicia un bucle aceptando conexiones TCP de vehículos o coordinadores y delegando su manejo.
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

/// Procesa un handshake entrante determinando si la conexión es de vehículo o coordinador.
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

/// Maneja notificaciones del coordinador (nuevo líder) y actualiza la dirección del subservidor.
async fn handle_coordinator_notification(
    station_id: u32,
    mut stream: TcpStream,
    station_addr: Addr<Station>,
    subserver_addr: Arc<TokioRwLock<SocketAddr>>,
) {
    let len = match stream.read_u32().await {
        Ok(l) if l > 0 => l,
        _ => {
            eprintln!(
                "[Estación {} Listener]: Coordinador cerró conexión antes de enviar MsgNewLeader",
                station_id
            );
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
                    let old_addr = *subserver_addr.read().await;
                    println!(
                        "[Estación {} Listener]: Actualizando líder de {} a {}",
                        station_id, old_addr, new_addr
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

/// Deserializa una solicitud de carga de vehículo y la reenvía a un surtidor disponible.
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

/// Mantiene conexión con el subservidor enviando handshakes y reenviando mensajes de pago.
async fn launch_station_ear(
    station_id: u32,
    cerebro_addr: Addr<Station>,
    subserver_addr: Arc<TokioRwLock<SocketAddr>>,
    mut receiver: Receiver<Vec<u8>>,
) {
    let initial_delay = Duration::from_secs(1);
    let max_delay = Duration::from_secs(60);
    let mut current_delay = initial_delay;

    loop {
        let current_addr = *subserver_addr.read().await;
        println!(
            "[Estación {} Oreja]: Intentando conectar a Subservidor en {}...",
            station_id, current_addr
        );

        match TcpStream::connect(current_addr).await {
            Ok(stream) => {
                println!("[Estación {} Oreja]: Conectado.", station_id);

                current_delay = initial_delay;

                let (mut reader, mut writer) = stream.into_split();

                let handshake = MsgHandshakeSubserver {
                    client_type: SubserverClientType::Station,
                    id: station_id,
                };

                let handshake_success = if let Ok(payload) = bincode::serialize(&handshake) {
                    let len = payload.len() as u32;
                    if writer.write_u32(len).await.is_err() || writer.write_all(&payload).await.is_err() {
                        println!("[Estación {} Oreja]: Error al enviar Handshake.", station_id);
                        false
                    } else {
                        true
                    }
                } else {
                    println!("[Estación {} Oreja]: Error al serializar Handshake.", station_id);
                    false
                };

                if handshake_success {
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
                                        Ok(SubserverToStationMsg::OfflineAck(_ack)) => {
                                            println!("[Estación {} Oreja]: Recibido OfflineAck", station_id);
                                            cerebro_addr.do_send(ActMsgOfflineAck(_ack));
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

                                                        current_delay = initial_delay;
                                                        break;
                                                    }
                                                    Err(e) => {
                                                        println!("[Estación {} Oreja]: Error al parsear dirección: {}", station_id, e);
                                                    }
                                                }
                                            }
                                            Ok(SubserverToStationMsg::GlobalCacheBulkUpdate(msg_bulk)) => {
                                                cerebro_addr.do_send(ActMsgGlobalCacheBulkUpdate{ msg_bulk })
                                            }
                                            Err(e) => {
                                                println!("[Estación {} Oreja]: Mensaje desconocido (Error: {}).", station_id, e);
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
            }
            Err(e) => {
                println!(
                    "[Estación {} Oreja]: Error al conectar: {}.",
                    station_id, e
                );
            }
        }

        cerebro_addr.do_send(MsgConnectionLost);

        println!("[Estación {} Oreja]: Reintentando en {:?}...", station_id, current_delay);
        sleep(current_delay).await;

        current_delay = min(current_delay * 2, max_delay);
    }
}

impl Handler<MsgAskForSale> for Station {
    type Result = ();

    fn handle(&mut self, msg: MsgAskForSale, ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Estación {}] (Cerebro): Recibida MsgAskForSale de Surtidor.",
            self.id
        );

        if !self.is_online {
            println!(
                "[Estación {}]: OFFLINE. Consultando caché local para tarjeta {}.",
                self.id, msg.card_id
            );

            let approved = if let Some(cache) = self.card_cache.get(&msg.card_id) {
                let estimated_spent = cache.last_known_global_spent + msg.amount_price;

                if estimated_spent > cache.soft_limit_price {
                    println!(
                        "[Estación {}]: RECHAZADA Offline. Supera Soft Limit ({} > {}).",
                        self.id, estimated_spent, cache.soft_limit_price
                    );
                    false
                } else {
                    println!(
                        "[Estación {}]: APROBADA Offline (En caché y dentro de límites).",
                        self.id
                    );
                    true
                }
            } else {
                println!(
                    "[Estación {}]: APROBADA Offline (No en caché - Blind Approval).",
                    self.id
                );
                true
            };

            if approved {
                let timestamp = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();

                let sale = OfflineSale {
                    card_id: msg.card_id,
                    price_amount: msg.amount_price,
                    timestamp,
                    approval_reason: "OfflineCache".to_string(),
                };

                self.offline_buffer.push(sale.clone());

                self.offline_storage.do_send(MsgAppendSale { sale });

                if let Some(cache) = self.card_cache.get_mut(&msg.card_id) {
                    cache.last_known_global_spent += msg.amount_price;
                    println!(
                        "[Estación {}]: Caché local actualizada offline. Nuevo gasto conocido: {}",
                        self.id, cache.last_known_global_spent
                    );
                }
            }

            msg.pump_addr.do_send(MsgFinalDecision {
                approved,
                reason: Some(if approved {
                    "Aprobado por protocolo Offline".to_string()
                } else {
                    "Rechazado Offline (Límites excedidos)".to_string()
                }),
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

        ctx.run_later(Duration::from_secs(TIMEOUT_WAITING_PAYMENT_RESPONSE), move |_, ctx| {
            ctx.address().do_send(ActMsgPaymentTimeout { transaction_id: t_id });
        });
    }
}

impl Handler<ActMsgPaymentTimeout> for Station {
    type Result = ();

    fn handle(&mut self, msg: ActMsgPaymentTimeout, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(pump_addr) = self.pending_requests.remove(&msg.transaction_id) {
            println!("[Estación {}] TIMEOUT en venta Online (Tx {}). Liberando surtidor.", self.id, msg.transaction_id);

            pump_addr.do_send(MsgFinalDecision {
                approved: false,
                reason: Some("Timeout: Subservidor no responde".to_string()),
            });
        }
    }
}

impl Handler<ActMsgPaymentResponse> for Station {
    type Result = ();

    /// Recibe la respuesta de pago y notifica al surtidor correspondiente con la decisión final.
    fn handle(&mut self, msg: ActMsgPaymentResponse, _ctx: &mut Context<Self>) -> Self::Result {
        let response = msg.0;

        println!(
            "[Estación {}] (Cerebro): Recibida respuesta (t_id: {})",
            self.id, response.transaction_id
        );

        if let Some(updated_cache) = response.cache_data {
            self.card_cache.insert(response.card_id, updated_cache);
            println!(
                "[Estación {}]: Caché refrescada para tarjeta {} tras venta online.",
                self.id, response.card_id
            );
        }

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
                "[Estación {}]: Conexión perdida. Pasando a Offline.",
                self.id
            );
            self.is_online = false;

            if let Some((_, sales, _)) = self.pending_ack_buffer.take() {
                println!(
                    "[Estación {}]: Restaurando {} ventas no confirmadas.",
                    self.id,
                    sales.len()
                );
                self.offline_buffer.splice(0..0, sales);
            }
        }
    }
}
impl Handler<MsgConnectionRestored> for Station {
    type Result = ();
    fn handle(&mut self, _msg: MsgConnectionRestored, ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_online {
            self.is_online = true;
            println!("[Estación {}]: Conexión restaurada.", self.id);
            self.try_send_pending_batch(ctx);
        }
    }
}

impl Handler<ActMsgBatchAckTimeout> for Station {
    type Result = ();

    fn handle(&mut self, msg: ActMsgBatchAckTimeout, ctx: &mut Context<Self>) -> Self::Result {
        let should_retry = if let Some((pending_id, sales, retries)) = &mut self.pending_ack_buffer {
            if *pending_id == msg.batch_id {
                if *retries < MAX_BATCH_RETRIES {
                    *retries += 1;
                    println!(
                        "[Estación {}] Timeout Lote #{}. Reintentando (Intento {}/{})...",
                        self.id, pending_id, *retries + 1, MAX_BATCH_RETRIES + 1
                    );

                    let retry_msg = MsgReportOfflineSalesBulk {
                        station_id: self.id,
                        batch_id: *pending_id,
                        sales: sales.clone(),
                    };

                    let b_id = *pending_id;
                    ctx.run_later(Duration::from_secs(TIMEOUT_WAITING_OFFLINE_ACK as u64), move |_, ctx| {
                        ctx.address().do_send(ActMsgBatchAckTimeout { batch_id: b_id });
                    });

                    Some(retry_msg)
                } else {
                    println!(
                        "[Estación {}] Timeout Lote #{}. Max reintentos alcanzados. Asumiendo conexión Zombie.",
                        self.id, pending_id
                    );
                    ctx.address().do_send(MsgConnectionLost);
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        if let Some(retry_msg) = should_retry {
            self.send_bulk_to_network(retry_msg);
        }
    }
}

impl Handler<ActMsgOfflineAck> for Station {
    type Result = ();
    fn handle(&mut self, msg: ActMsgOfflineAck, ctx: &mut Context<Self>) -> Self::Result {
        let ack = msg.0;
        if let Some((pending_id, _, _)) = &self.pending_ack_buffer {
            if *pending_id == ack.batch_id {
                println!("[Estación {}]: ACK recibido Lote #{}. Limpiando disco...", self.id, ack.batch_id);
                self.pending_ack_buffer = None;
                self.offline_storage.do_send(MsgUpdateStorage {
                    sales: self.offline_buffer.clone()//mandamos esto por si ya teniamos offline sales
                });

                self.try_send_pending_batch(ctx);
            }
        }
    }
}
impl Handler<ActMsgGlobalCacheBulkUpdate> for Station {
    type Result = ();
    fn handle(
        &mut self,
        msg: ActMsgGlobalCacheBulkUpdate,
        _ctx: &mut Context<Self>,
    ) -> Self::Result {
        let bulk = msg.msg_bulk;

        for (card_id, new_data) in bulk.all_cards {
            let station_data = StationCardCache {
                last_known_global_spent: new_data.last_known_global_spent,
                soft_limit_price: new_data.soft_limit_price,
                hard_limit_price: new_data.hard_limit_price,
            };
            self.card_cache.insert(card_id, station_data);
        }

        if let Some((_, pending_sales,  _)) = &self.pending_ack_buffer {
            for sale in pending_sales {
                if let Some(cache) = self.card_cache.get_mut(&sale.card_id) {
                    cache.last_known_global_spent += sale.price_amount;
                }
            }
        }

        for sale in &self.offline_buffer {
            if let Some(cache) = self.card_cache.get_mut(&sale.card_id) {
                cache.last_known_global_spent += sale.price_amount;
            }
        }

        println!(
            "[Station {}] Caché sincronizada (Server Base + Buffers Locales). Entradas: {}",
            self.id, self.card_cache.len()
        );
    }
}

impl Handler<MsgUpdateSubserverAddr> for Station {
    type Result = ();

    /// Handler de compatibilidad tras actualizar dirección de líder en otro contexto.
    fn handle(&mut self, _msg: MsgUpdateSubserverAddr, _ctx: &mut Context<Self>) -> Self::Result {
        // La actualización ya se hizo en el listener antes de enviar este mensaje
        // Este handler existe solo para mantener la compatibilidad
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::messages::{MsgAskForSale, MsgPaymentResponse};
    use std::net::{Ipv4Addr, SocketAddr};

    #[derive(Message)]
    #[rtype(result = "StationSnapshot")]
    struct GetSnapshot;

    #[derive(Debug)]
    struct StationSnapshot {
        is_online: bool,
        pumps: usize,
        pending: usize,
    }

    impl Handler<GetSnapshot> for Station {
        type Result = MessageResult<GetSnapshot>;
        fn handle(&mut self, _msg: GetSnapshot, _ctx: &mut Context<Self>) -> Self::Result {
            MessageResult(StationSnapshot {
                is_online: self.is_online,
                pumps: self.pump_addrs.len(),
                pending: self.pending_requests.len(),
            })
        }
    }

    fn make_station() -> Addr<Station> {
        let sub_addr: SocketAddr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let listen_addr: SocketAddr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        Station::new(42, sub_addr, listen_addr, HashMap::new()).start()
    }

    #[actix_rt::test]
    async fn station_new_initial_state() {
        let sub_addr: SocketAddr = SocketAddr::from((Ipv4Addr::LOCALHOST, 55555));
        let listen_addr: SocketAddr = SocketAddr::from((Ipv4Addr::LOCALHOST, 55556));
        let st = Station::new(7, sub_addr, listen_addr, HashMap::new());
        assert!(!st.is_online);
        assert_eq!(st.pump_addrs.len(), 0);
        assert_eq!(st.pending_requests.len(), 0);
    }

    #[actix_rt::test]
    async fn station_started_creates_pumps() {
        let addr = make_station();
        // Pequeño delay para permitir `started`
        tokio::time::sleep(Duration::from_millis(50)).await;
        let snap = addr.send(GetSnapshot).await.expect("snapshot");
        assert_eq!(snap.pumps, NUM_PUMPS);
    }

    #[actix_rt::test]
    async fn msg_connection_restored_and_lost_transitions() {
        let addr = make_station();
        tokio::time::sleep(Duration::from_millis(20)).await;
        // Restaurar conexión
        addr.do_send(MsgConnectionRestored);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let snap1 = addr.send(GetSnapshot).await.unwrap();
        assert!(snap1.is_online);
        // Perder conexión
        addr.do_send(MsgConnectionLost);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let snap2 = addr.send(GetSnapshot).await.unwrap();
        assert!(!snap2.is_online);
    }

    #[actix_rt::test]
    async fn msg_ask_for_sale_offline_auto_approves() {
        let addr = make_station();
        tokio::time::sleep(Duration::from_millis(30)).await;
        // Seleccionar primer pump
        let snap = addr.send(GetSnapshot).await.unwrap();
        assert_eq!(snap.pumps, NUM_PUMPS);
        // Creamos un Pump independiente receptor de la decisión
        let pump_addr = Pump::new(999, addr.clone()).start();
        pump_addr.do_send(ActMsgProcessVehicleRequest {
            request: VehicleChargeRequest {
                card_id: 1,
                liters: 1.0,
                fuel: crate::utils::types::Fuel {
                    fuel_type: "Test".into(),
                    price_per_liter: 10.0,
                },
            },
            sender: tokio::sync::oneshot::channel().0,
        });
        // Directamente pedir venta
        addr.do_send(MsgAskForSale {
            card_id: 1,
            amount_price: 10,
            pump_addr: pump_addr.clone(),
        });
        // No hay canal para confirmar; verificamos que siga offline y no haya pending
        tokio::time::sleep(Duration::from_millis(20)).await;
        let snap2 = addr.send(GetSnapshot).await.unwrap();
        assert_eq!(snap2.pending, 0);
    }

    #[actix_rt::test]
    async fn payment_response_clears_pending() {
        let addr = make_station();
        tokio::time::sleep(Duration::from_millis(30)).await;
        // Simular que estación está ONLINE para que registre pending
        addr.do_send(MsgConnectionRestored);
        tokio::time::sleep(Duration::from_millis(10)).await;
        // Crear pump ficticio
        let pump_addr = Pump::new(5, addr.clone()).start();
        // Enviar MsgAskForSale que en ONLINE genera pending (aunque no se enviará realmente al subservidor por canal vacío)
        addr.do_send(MsgAskForSale {
            card_id: 2,
            amount_price: 20,
            pump_addr: pump_addr.clone(),
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let snap1 = addr.send(GetSnapshot).await.unwrap();
        assert_eq!(snap1.pending, 1);
        // Insertar manualmente una entrada pending para simular transaction id 0
        // (Simplificación: la lógica de incremento t_id puede depender de carrera)
        // No tenemos acceso directo, así que enviamos PaymentResponse si hubiera 0.
        addr.do_send(ActMsgPaymentResponse(MsgPaymentResponse {
            card_id: 2,
            transaction_id: 0,
            approved: true,
            reason: None,
            cache_data: None,
        }));
        tokio::time::sleep(Duration::from_millis(20)).await;
        let snap2 = addr.send(GetSnapshot).await.unwrap();
        assert_eq!(snap2.pending, 0);
    }
}
