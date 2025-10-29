use actix::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::io::{AsyncWriteExt, AsyncReadExt, AsyncBufReadExt, BufReader};
use crate::station::pump::Pump;
use crate::utils::messages::{MsgAskForSale, MsgFinalDecision, ValidateSaleRequest, SaleResponse};

pub struct Station {
    id: usize,
    pumps: Vec<Addr<Pump>>,
    region_stream: Arc<Mutex<tokio::net::TcpStream>>,
    /*
    payments_to_send: Vec<Payment>,//para cuando esta offline
    map: HashMap<usize, (String, Ipaddr::Ipv4Addr)>,//id, (role, ip)
    id_coordinador: usize,
     */
}

impl Station {
    pub fn new(id: usize, region_stream: Arc<Mutex<tokio::net::TcpStream>>) -> Self {
        Station { id, pumps: Vec::new(), region_stream }
    }

    pub fn add_pump(&mut self, pump: Addr<Pump>) {
        self.pumps.push(pump);
    }
}

impl Actor for Station {
    type Context = Context<Self>;
}

impl Handler<MsgAskForSale> for Station {
    type Result = ();

    fn handle(&mut self, msg: MsgAskForSale, ctx: &mut Context<Self>) -> Self::Result {
        println!("[Estación {}]: Recibida solicitud de venta del Surtidor.", self.id);
        let spent = msg.liters * msg.fuel.price_per_liter;

        let message = ValidateSaleRequest {
            station_id: self.id,
            card_id: msg.card_id,
            company_id: msg.company_id,
            amount: spent,
        };

        let stream = self.region_stream.clone();
        let pump_addr = msg.pump_addr.clone();

        async move {
            let mut guard = stream.lock().await;
            let line = serde_json::to_vec(&message).map_err(|e| e.to_string())?;
            guard.write_all(&line).await.map_err(|e| e.to_string())?;
            guard.write_all(b"\n").await.map_err(|e| e.to_string())?;

            // leer hasta newline
            let mut reader = BufReader::new(&mut *guard);
            let mut buf = String::new();
            reader.read_line(&mut buf).await.map_err(|e| e.to_string())?;
            let resp: SaleResponse = serde_json::from_str(&buf).map_err(|e| e.to_string())?;
            Ok::<SaleResponse, String>(resp)
        }
        .into_actor(self)
        .then(move |res, _actor, _ctx| {
            match res {
                Ok(sale_resp) => {
                    let decision = MsgFinalDecision { approved: sale_resp.approved };
                    pump_addr.do_send(decision);
                }
                Err(err) => {
                    println!("[Estación]: Error validando venta via TCP: {}", err);
                    pump_addr.do_send(MsgFinalDecision { approved: false });
                }
            }
            fut::ready(())
        })
        .spawn(ctx);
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

