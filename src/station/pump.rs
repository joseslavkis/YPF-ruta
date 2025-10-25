
use actix::prelude::*;

pub struct Fuel {
    pub fuel_type: String,
    pub price_per_liter: f64,
}

pub struct Pump {
    id: usize,
    station_address: Addr<Station>,   
}


impl Actor for Pump {
    type Context = Context<Self>;
}

impl Handler<EndSale> for Pump {
    type Result = ();

    fn handle(&mut self, _msg: EndSale, _ctx: &mut Context<Self>) -> Self::Result {
        println!("Finalizando venta de combustible.");
    }
}
