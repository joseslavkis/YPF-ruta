use actix::prelude::*;
use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::time::{sleep, Duration};
use crate::config::ProcesoInfo;
use crate::station::pump::Pump;
use crate::utils::messages::{
    ActMsgPaymentResponse, MsgAskForSale, MsgConnectionLost, MsgConnectionRestored,
    MsgFinalDecision, MsgPaymentRequest, MsgPaymentResponse, OfflineSale};
use crate::utils::types::StationCardCache;

pub struct Station {
    id: u32,
    subserver_addr: SocketAddr,
    map: HashMap<usize, ProcesoInfo>,//(id, info del proceso con ese id)
    is_online: bool,
    offline_buffer: Vec<OfflineSale>, //para cuando se quede offline
    current_offline_session_spent: HashMap<usize, u64>,//(id tarjeta, monto gastado)
    card_cache: HashMap<usize, StationCardCache>,//caché de tarjetas
    transaction_counter: u64,//para asignar transactions ids
    pending_requests: HashMap<u64, Addr<Pump>>, //(transaction id, addr al actor pump)
    ear_tx: Option<Sender<String>>, //canal para hablar con la oreja
}

impl Station {
    pub fn new(id: u32, subserver_addr: SocketAddr, map: HashMap<usize, ProcesoInfo>) -> Self {
        Station {
            id,
            subserver_addr,
            map,
            is_online: false,//offline hasta que se conecte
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

//oreja de la estación
async fn launch_station_ear(
    station_id: u32,
    cerebro_addr: Addr<Station>,//la oreja manda mensajes por acá
    subserver_addr: SocketAddr,
    mut receiver: Receiver<String>,
) {
    loop {
        println!("[Estación {} Oreja]: Intentando conectar a Subservidor en {}...", station_id, subserver_addr);
        match TcpStream::connect(subserver_addr).await {
            Ok(stream) => {
                println!("[Estación {} Oreja]: Conectado.", station_id);
                cerebro_addr.do_send(MsgConnectionRestored);//notificar al cerebro que se conectó

                let (reader, mut writer) = stream.into_split();
                let mut reader = BufReader::new(reader);
                let mut line = String::new();

                loop {
                    tokio::select! {//select lo que hace es escuchar en varias branches simultáneamente
                        //mensajes del cerebro
                        Some(peticion_json) = receiver.recv() => {
                            if writer.write_all(peticion_json.as_bytes()).await.is_err() ||
                               writer.write_all(b"\n").await.is_err() {
                                println!("[Estación {} Oreja]: Error de red al escribir. Desconectando.", station_id);
                                break;
                            }
                        }

                        //mensajes del subserver
                        Ok(n) = reader.read_line(&mut line) => {
                            if n == 0 {
                                println!("[Estación {} Oreja]: Subservidor cerró la conexión.", station_id);
                                break;
                            }

                            //más adelante acá hay que poner un enum
                            let respuesta: Result<MsgPaymentResponse, _> = serde_json::from_str(&line);

                            if let Ok(msg_response) = respuesta {
                                //struct deserializado al cerebro
                                cerebro_addr.do_send(ActMsgPaymentResponse(msg_response));
                            } //else if otro tipo de mensaje {}

                            line.clear();
                        }
                    }
                }
            }
            Err(e) => {
                println!("[Estación {} Oreja]: Falla al conectar: {}. Reintentando en 5s...", station_id, e);
            }
        }
        //si caemos acá, notificamos al cerebro y reintentamos en 5s
        cerebro_addr.do_send(MsgConnectionLost);
        sleep(Duration::from_secs(5)).await;
    }
}


impl Handler<MsgAskForSale> for Station {
    type Result = ();

    fn handle(&mut self, msg: MsgAskForSale, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Estación {}] (Cerebro): Recibida MsgAskForSale de Surtidor.", self.id);

        let spent = (msg.liters * msg.fuel.price_per_liter) as u64;

        if !self.is_online {
            //logica offline
            println!("[Estación {}]: Estamos OFFLINE. Procesando localmente...", self.id);
            //TODO: deberiamos hacer la logica de soft, hard limit, todo lo de airbag, por ahora aceptamos todo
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
                println!("[Estación {}] (Cerebro): Error al enviar a Oreja: {}", self.id, e);
                self.pending_requests.remove(&t_id);
                msg.pump_addr.do_send(MsgFinalDecision {
                    approved: false,
                    reason: Some("Error de conexión con Subservidor".to_string())
                });
            }
        }
    }
}

//handler para Oreja -> Cerebro
impl Handler<ActMsgPaymentResponse> for Station {
    type Result = ();

    fn handle(&mut self, msg: ActMsgPaymentResponse, _ctx: &mut Context<Self>) -> Self::Result {
        let response = msg.0;

        println!("[Estación {}] (Cerebro): Recibida ActMsgPaymentResponse (t_id: {})", self.id, response.transaction_id);

        if let Some(pump_addr) = self.pending_requests.remove(&response.transaction_id) {//borramos la transacción de pendientes
            //actualizamos caché
            if let Some(cache) = response.cache_data {
                println!("[Estación {}]: Actualizando caché para tarjeta {}", self.id, response.card_id);
                self.card_cache.insert(response.card_id, cache);
            }

            pump_addr.do_send(MsgFinalDecision {
                approved: response.approved,
                reason: response.reason,
            });

        } else {
            println!("[Estación {}]: ERROR: t_id {} no encontrado en pending_requests", self.id, response.transaction_id);
        }
    }
}

//Handler para Oreja -> Cerebro (Conexión Perdida)
impl Handler<MsgConnectionLost> for Station {
    type Result = ();

    fn handle(&mut self, _msg: MsgConnectionLost, _ctx: &mut Context<Self>) -> Self::Result {
        if self.is_online {
            println!("[Estación {}] (Cerebro): Conexión perdida. Pasando a modo OFFLINE.", self.id);
            self.is_online = false;
        }
    }
}

//Handler para Oreja -> Cerebro (Conexión Recuperada)
impl Handler<MsgConnectionRestored> for Station {
    type Result = ();

    fn handle(&mut self, _msg: MsgConnectionRestored, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.is_online {
            println!("[Estación {}] (Cerebro): Conexión recuperada. Pasando a modo ONLINE.", self.id);
            self.is_online = true;

            //TODO: ACA DEBERIAMOS ENVIAR EL BUFFER OFFLINE
            println!("[Estación {}] (Cerebro): Iniciando sincronización de buffer offline...", self.id);

        }
    }
}