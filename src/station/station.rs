use actix::prelude::*;
use std::net::TcpStream;
use crate::station::pump::Pump;
use std::net::Ipaddr;
pub struct Station {
    id: usize,
    pumps: Vec<Addr<Pump>>,
    region_connection: TcpStream,
    payments_to_send: Vec<Payment>,//para cuando esta offline
    map: HashMap<usize, (String, Ipaddr::Ipv4Addr)>,//id, (role, ip)
    id_coordinador: usize,
}

impl Station {
    pub fn new(id: usize, address: &String) -> Self {
        stream = TcpStream::connect(address);
        let mut pumps = Vec::new();
        
        for _ in 0..4 {
            pumps.push(Pump::new())
        }
        Station { id, pumps, region_connection: RegionConnection::new(stream), payments_to_send: Vec::new() }
    }

    pub fn add_pump(&mut self, pump: Addr<Pump>) {
        self.pumps.push(pump);
    }
}

impl Actor for Station {
    type Context = Context<Self>;
}

impl Handler<AskForSale> for Station {
    type Result = ();

    fn handle(&mut self, msg: AskForSale, _ctx: &mut Context<Self>) -> Self::Result {
        spent = msg.liters * msg.price_per_liter;

        //self.regionConnection .send(VerifySale { card: msg.card, company: msg.company, spent })
        stream.write("msg".as_bytes());
        if msg.card.limit() >= msg.card.spent() + spent && msg.company.limit() >= msg.company.spent() + spent {
            println!("Venta aprobada para la tarjeta {}", msg.card.id());
            Ok(())
        } else {
            println!("Venta rechazada para la tarjeta {}", msg.card.id());
            Err(())
        }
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

