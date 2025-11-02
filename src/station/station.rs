use crate::config::ProcesoInfo;
use crate::station::pump::Pump;
use crate::utils::messages::{
    ActMsgPaymentResponse, MsgAskForSale, MsgConnectionLost, MsgConnectionRestored,
    MsgFinalDecision, MsgPaymentRequest, MsgPaymentResponse, MsgSyncAck, OfflineSale,
};
use crate::utils::types::StationCardCache;
use actix::prelude::*;
use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::time::{Duration, sleep};

/// Struct que representa una estación de Servicio.
pub struct Station {
    id: u32,
    subserver_addr: SocketAddr,
    map: HashMap<usize, ProcesoInfo>,
    is_online: bool,
    offline_buffer: Vec<OfflineSale>,
    current_offline_session_spent: HashMap<usize, u64>,
    card_cache: HashMap<usize, StationCardCache>,
    transaction_counter: u64,
    pending_requests: HashMap<u64, Addr<Pump>>,
    ear_tx: Option<Sender<String>>,
}

impl Station {
    pub fn new(id: u32, subserver_addr: SocketAddr, map: HashMap<usize, ProcesoInfo>) -> Self {
        Station {
            id,
            subserver_addr,
            map,
            is_online: false, //offline hasta que se conecte
            offline_buffer: Vec::new(),
            current_offline_session_spent: HashMap::new(),
            card_cache: HashMap::new(),
            transaction_counter: 0,
            pending_requests: HashMap::new(),
            ear_tx: None,
        }
    }
}

impl Actor for Station {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Estación {}] (Cerebro): Iniciado.", self.id);

        let (tx, rx) = mpsc::channel(100);
        self.ear_tx = Some(tx);

        let self_addr = ctx.address();
        let subserver_addr = self.subserver_addr;
        let station_id = self.id;

        //la oreja es un task de tokio
        actix::spawn(async move {
            launch_station_ear(station_id, self_addr, subserver_addr, rx).await;
        });
    }
}

/// Tarea asincrónica que representa la "Oreja" de la estación.
/// Maneja la conexión TCP con el subservidor y despacha mensajes al cerebro.
async fn launch_station_ear(
    station_id: u32,
    cerebro_addr: Addr<Station>,
    subserver_addr: SocketAddr,
    mut receiver: Receiver<String>,
) {
    loop {
        println!(
            "[Estación {} Oreja]: Intentando conectar a Subservidor en {}...",
            station_id, subserver_addr
        );
        match TcpStream::connect(subserver_addr).await {
            Ok(stream) => {
                println!("[Estación {} Oreja]: Conectado.", station_id);
                cerebro_addr.do_send(MsgConnectionRestored);

                let (reader, mut writer) = stream.into_split();
                let mut reader = BufReader::new(reader);
                let mut line = String::new();

                loop {
                    tokio::select! {
                        // Mensajes del cerebro
                        Some(peticion_json) = receiver.recv() => {
                            if writer.write_all(peticion_json.as_bytes()).await.is_err() ||
                               writer.write_all(b"\n").await.is_err() {
                                println!("[Estación {} Oreja]: Error de red al escribir. Desconectando.", station_id);
                                break;
                            }
                        }

                        // Mensajes del subserver
                        Ok(n) = reader.read_line(&mut line) => {
                            if n == 0 {
                                println!("[Estación {} Oreja]: Subservidor cerró la conexión.", station_id);
                                break;
                            }

                            // Más adelante acá hay que poner un enum
                            let respuesta: Result<MsgPaymentResponse, _> = serde_json::from_str(&line);

                            if let Ok(msg_response) = respuesta {
                                // Struct deserializado al cerebro
                                cerebro_addr.do_send(ActMsgPaymentResponse(msg_response));
                            }

                            line.clear();
                        }
                    }
                }
            }
            Err(e) => {
                println!(
                    "[Estación {} Oreja]: Falla al conectar: {}. Reintentando en 5s...",
                    station_id, e
                );
            }
        }
        // Si caemos acá, notificamos al cerebro y reintentamos en 5s
        cerebro_addr.do_send(MsgConnectionLost);
        sleep(Duration::from_secs(5)).await;
    }
}

/// Handler del mensaje del surtidor a la estación pidiendo autorización de venta
/// Envia la petición al subservidor si está online, o procesa offline si no lo está.
impl Handler<MsgAskForSale> for Station {
    type Result = ();

    fn handle(&mut self, msg: MsgAskForSale, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Estación {}] (Cerebro): Recibida MsgAskForSale de Surtidor.",
            self.id
        );

        let spent = (msg.liters * msg.fuel.price_per_liter) as u64;

        if !self.is_online {
            // Lógica offline
            println!(
                "[Estación {}]: Estamos OFFLINE. Procesando localmente...",
                self.id
            );

            let approved = true;
            let reason = Some("Estación sin conexión".to_string());
            let ts = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_else(|_| Duration::from_secs(0))
                .as_secs();

            let offline_sale = OfflineSale {
                card_id: msg.card_id,
                price_amount: (msg.liters * msg.fuel.price_per_liter) as u64,
                timestamp: ts,
                approval_reason: "BlindApproval".to_string(),
            };
            self.offline_buffer.push(offline_sale);

            msg.pump_addr.do_send(MsgFinalDecision { approved, reason });
            return;
        }

        let t_id = self.transaction_counter;
        self.transaction_counter += 1;

        self.pending_requests.insert(t_id, msg.pump_addr.clone());

        let message = MsgPaymentRequest {
            station_id: self.id,
            card_id: msg.card_id,
            amount_price: spent,
            transaction_id: t_id,
        };

        let json_message = serde_json::to_string(&message).unwrap();

        if let Some(tx) = &self.ear_tx {
            if let Err(e) = tx.try_send(json_message) {
                println!(
                    "[Estación {}] (Cerebro): Error al enviar a Oreja: {}",
                    self.id, e
                );
                self.pending_requests.remove(&t_id);
                msg.pump_addr.do_send(MsgFinalDecision {
                    approved: false,
                    reason: Some("Error de conexión con Subservidor".to_string()),
                });
            }
        }
    }
}

/// Handler del mensaje de respuesta del subservidor a la estación
/// Procesa la respuesta y la envía al surtidor correspondiente.
impl Handler<ActMsgPaymentResponse> for Station {
    type Result = ();

    fn handle(&mut self, msg: ActMsgPaymentResponse, _ctx: &mut Context<Self>) -> Self::Result {
        let response = msg.0;

        println!(
            "[Estación {}] (Cerebro): Recibida ActMsgPaymentResponse (t_id: {})",
            self.id, response.transaction_id
        );

        if let Some(pump_addr) = self.pending_requests.remove(&response.transaction_id) {
            //borramos la transacción de pendientes
            //actualizamos caché
            if let Some(cache) = response.cache_data {
                println!(
                    "[Estación {}]: Actualizando caché para tarjeta {}",
                    self.id, response.card_id
                );
                self.card_cache.insert(response.card_id, cache);
            }

            pump_addr.do_send(MsgFinalDecision {
                approved: response.approved,
                reason: response.reason,
            });
        } else {
            println!(
                "[Estación {}]: ERROR: t_id {} no encontrado en pending_requests",
                self.id, response.transaction_id
            );
        }
    }
}

/// Handler del mensaje de ack de sincronización offline del subservidor a la estación
/// Actualiza la caché de tarjetas y elimina la venta del buffer offline.
impl Handler<MsgSyncAck> for Station {
    type Result = ();

    fn handle(&mut self, msg: MsgSyncAck, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Estación {}] (Cerebro): Recibido MsgSyncAck para tarjeta {}",
            self.id, msg.card_id
        );

        // Actualizamos caché si no es None
        if let Some(cache) = msg.cache_data {
            self.card_cache.insert(msg.card_id, cache);
        }

        // Acá hay que borrar la venta del buffer offline
    }
}

/// Handles para el mensaje de Oreja a Cerebro que notifica la pérdida de la conexión
/// Pone la estación en modo offline.
impl Handler<MsgConnectionLost> for Station {
    type Result = ();

    fn handle(&mut self, _msg: MsgConnectionLost, _ctx: &mut Context<Self>) -> Self::Result {
        if self.is_online {
            println!(
                "[Estación {}] (Cerebro): Conexión perdida. Pasando a modo OFFLINE.",
                self.id
            );
            self.is_online = false;
        }
    }
}

/// Handler para el mensaje de Oreja a Cerebro que notifica la recuperación de la conexión
/// Pone la estación en modo online y comienza la sincronización del buffer offline.
impl Handler<MsgConnectionRestored> for Station {
    type Result = ();

    fn handle(&mut self, _msg: MsgConnectionRestored, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_online {
            println!(
                "[Estación {}] (Cerebro): Conexión recuperada. Pasando a modo ONLINE.",
                self.id
            );
            self.is_online = true;

            //TODO: ACA DEBERIAMOS ENVIAR EL BUFFER OFFLINE
            println!(
                "[Estación {}] (Cerebro): Iniciando sincronización de buffer offline...",
                self.id
            );
        }
    }
}
