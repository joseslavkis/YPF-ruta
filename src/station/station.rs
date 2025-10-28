use actix::prelude::*;
use std::collections::HashMap;
use std::net::Ipv4Addr;
use tokio::net::TcpStream;
use tokio::io::{AsyncWriteExt, AsyncReadExt};
use crate::station::pump::Pump;
use crate::utils::messages::{MsgAskForSale, MsgFinalDecision};

pub struct Station {
    id: usize,
    pumps: Vec<Addr<Pump>>,
    /*
    region_connection: TcpStream,
    payments_to_send: Vec<Payment>,//para cuando esta offline
    map: HashMap<usize, (String, Ipaddr::Ipv4Addr)>,//id, (role, ip)
    id_coordinador: usize,
     */
}

impl Station {
    pub fn new(id: usize) -> Self {
        Station { id, pumps: Vec::new() }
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

    fn handle(&mut self, msg: MsgAskForSale, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Estación {}]: Recibida solicitud de venta del Surtidor.", self.id);
        let spent = msg.liters * msg.fuel.price_per_liter;

        //por ahora no hacemos la lógica de conectividad tcp
        /*
        //self.regionConnection .send(VerifySale { card: msg.card, company: msg.company, spent })
        stream.write("msg".as_bytes());
        if msg.card.limit() >= msg.card.spent() + spent && msg.company.limit() >= msg.company.spent() + spent {
            println!("Venta aprobada para la tarjeta {}", msg.card.id());
            Ok(())
        } else {
            println!("Venta rechazada para la tarjeta {}", msg.card.id());
            Err(())
        }*/
        
        println!("[Estación {}]: Aprobando...", self.id);
        let decision = MsgFinalDecision { approved: true };
        
        msg.pump_addr.do_send(decision);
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

