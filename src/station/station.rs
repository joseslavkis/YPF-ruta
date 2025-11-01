use actix::prelude::*;
use std::sync::Arc;
use std::collections::HashMap;
use tokio::sync::Mutex;
use tokio::io::{AsyncWriteExt, AsyncReadExt, AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, Receiver};
use crate::station::pump::Pump;
use crate::utils::messages::{MsgAskForSale, MsgFinalDecision, SaleResponse, SubServerMessage, ValidateSaleRequest};

pub struct Station {
    id: usize,
    pumps: HashMap<usize, Addr<Pump>>,
    region_stream: Arc<Mutex<tokio::net::TcpStream>>,
    ear_tx: Option<mpsc::Sender<String>>,
    /*
    payments_to_send: Vec<Payment>,//para cuando esta offline
    map: HashMap<usize, (String, Ipaddr::Ipv4Addr)>,//id, (role, ip)
    id_coordinador: usize,
     */
}

impl Station {
    pub fn new(id: usize, region_stream: Arc<Mutex<tokio::net::TcpStream>>) -> Self {
        Station { id, pumps: HashMap::new(), region_stream, ear_tx: None }
    }

    pub fn add_pump(&mut self, id: usize,  pump: Addr<Pump>) {
        self.pumps.insert(id, pump);
    }
}

impl Actor for Station {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        let address_station_brain = ctx.address();
        let (tx, rx) = mpsc::channel(10);
        self.ear_tx = Some(tx);
        let station_id = self.id;

        actix::spawn(async move {
            if let Ok(stream) = tokio::net::TcpStream::connect("127.0.0.1:6000").await {
                launch_station_ear(stream, address_station_brain, rx).await;

            } else {
                println!("Error al conectar con el servidor regional, ID: {}", station_id)
            }
        });
    }

}

async fn launch_station_ear(
    mut stream: TcpStream, 
    cerebro_addr: Addr<Station>,
    mut receiver: Receiver<String>
) {
    let (mut reader, mut writer) = stream.split();
    let mut buffer = vec![0; 1024];

    loop {
        tokio::select! {
            Some(peticion) = receiver.recv() => {
                let bytes = serde_json::to_vec(&peticion).unwrap();
                if writer.write_all(&bytes).await.is_err() {
                    println!("Error de red al escribir");
                    break;
                }
            }

            Ok(n) = reader.read(&mut buffer) => {
                if n == 0 {
                    println!("Servidor cerró la conexión");
                    break; 
                }
                
                // Deserializar y enviar al Cerebro
                let respuesta: SubServerMessage = serde_json::from_slice(&buffer[..n]).unwrap();
                match &respuesta {
                    SubServerMessage::MsgSyncAck => {
                        println!("Estación: Sincronización exitosa con el coordinador regional.");
                    }
                    SubServerMessage::MsgPaymentResponse { transaction_id, card_id, pump_id, approved, reason, cache_data} => {
                        

                    //pump_addr.do_send(MsgFinalDecision {
                      //      approved: approved.clone(),
                        //    reason: reason.clone(),
                        //});
                    }
                    // Acá habria que mandarle mensajes al cerebro usando cerebro_addr
                    // el mensaje es importante porque si el payment response es TRUE, hay que editar el cache de la tarjeta y la compania para la estacion.
                }                
            }
        }
    }
    println!("Tarea 'Oreja' finalizada.");
}

impl Handler<MsgAskForSale> for Station {
    type Result = ();

    fn handle(&mut self, msg: MsgAskForSale, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Estación {}]: Recibida solicitud de venta del Surtidor.", self.id);
        let spent = msg.liters * msg.fuel.price_per_liter;

        let message = ValidateSaleRequest {
            station_id: self.id,
            card_id: msg.card_id,
            pump_id: 1,
            company_id: msg.company_id,
            amount: spent,
        };

        let json_message = serde_json::to_string(&message).unwrap();
        self.ear_tx.as_ref().unwrap().try_send(json_message).unwrap();
    }
}


/*

fn main() {
    let listener = TcpListener::bind("ip").unwrap();
    tokio::spawn (|| async move {
        for listener in listener.incoming {
            recibir mensajes de otras entidades --> pasarlo a actix message
        }
    })};
*/