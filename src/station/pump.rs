use crate::station::station::Station;
use crate::utils::messages::{MsgAskForSale, MsgFinalDecision};
use crate::utils::types::Fuel;
use actix::prelude::*;
use std::time::Duration;
use tokio::time::sleep;

pub struct Pump {
    id: usize,
    station_address: Addr<Station>,
}

impl Pump {
    pub fn new(id: usize, station_address: Addr<Station>) -> Self {
        Pump {
            id,
            station_address,
        }
    }
}

impl Actor for Pump {
    type Context = Context<Self>;

    //para que desde main se arranque la venta --> a falta de vehículo
    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Surtidor {}]: Prendido.", self.id);

        //simula venta después de 2 segundos
        let self_addr = ctx.address().clone();
        let station_addr = self.station_address.clone();
        let pump_id = self.id;

        actix::spawn(async move {
            sleep(Duration::from_secs(2)).await;
            println!("[Surtidor {}]: Se pide autorización para venta", pump_id);

            let fuel = Fuel {
                fuel_type: "Super".to_string(),
                price_per_liter: 1000.0,
            };

            let ask_msg = MsgAskForSale {
                card_id: 12345,
                liters: 20.0,
                fuel,
                pump_addr: self_addr,
            };
            station_addr.do_send(ask_msg);
        });
    }
}

impl Handler<MsgFinalDecision> for Pump {
    type Result = ();

    fn handle(&mut self, msg: MsgFinalDecision, _ctx: &mut Context<Self>) -> Self::Result {
        if msg.approved {
            println!("[Surtidor {}]: Venta APROBADA. Cargando nafta", self.id);
        } else {
            println!(
                "[Surtidor {}]: Venta RECHAZADA. Razón: {}",
                self.id,
                msg.reason.unwrap_or("S/D".to_string())
            );
        }
    }
}
