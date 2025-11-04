use actix::prelude::*;
use rand::Rng;
use std::time::Duration;
use crate::station::pump::Pump;
use crate::utils::messages::{MsgClientArrived, MsgCompletedCharged};
use crate::utils::types::Fuel;

pub struct Vehicle {
    id: u32,
    card_id: usize,
    pump_addrs: Vec<Addr<Pump>>,
    fuel_vec: Vec<Fuel>,
}

impl Vehicle {
    pub fn new(id: u32, card_id: usize, pump_addrs: Vec<Addr<Pump>>) -> Self {
        let fuel1 = Fuel {
            fuel_type: "Nafta".to_string(),
            price_per_liter: 850.0,
        };
        let fuel2 = Fuel {
            fuel_type: "Diesel".to_string(),
            price_per_liter: 750.0,
        };
        let fuel3 = Fuel {
            fuel_type: "Premium".to_string(),
            price_per_liter: 1050.0,
        };
        let fuel4 = Fuel {
            fuel_type: "GNC".to_string(),
            price_per_liter: 450.0,
        };
        let fuel_vec = vec![fuel1, fuel2, fuel3, fuel4];
        Vehicle {
            id,
            card_id,
            pump_addrs,
            fuel_vec,
        }
    }

    fn drive(&self, ctx: &mut Context<Self>) {
        let mut rng = rand::rng();
        let drive_seconds = rng.random_range(5..=40);

        println!(
            "[Vehículo {}] Conduciendo... (esperará {} segundos)",
            self.id, drive_seconds
        );

        ctx.run_later(Duration::from_secs(drive_seconds), |act, ctx| {
            act.attempt_refuel(ctx);
        });
    }

    fn attempt_refuel(&self, ctx: &mut Context<Self>) {
        if self.pump_addrs.is_empty() {
            println!("[Vehículo {}] ERROR: No hay surtidores disponibles.", self.id);
            return;
        }

        let mut rng = rand::rng();
        let pump_idx = rng.random_range(0..self.pump_addrs.len());
        let chosen_pump = self.pump_addrs[pump_idx].clone();

        let liters = rng.random_range(20.0..=60.0);
        let fuel_idx = rng.random_range(0..self.fuel_vec.len());
        let fuel = self.fuel_vec[fuel_idx].clone();

        println!(
            "[Vehículo {}] Llegó a surtidor {}. Solicitando {} litros de {}.",
            self.id, pump_idx, liters, fuel.fuel_type
        );

        chosen_pump.do_send(MsgClientArrived {
            card_id: self.card_id,
            liters,
            fuel,
            vehiculo_addr: ctx.address(),
        });
    }
}

impl Actor for Vehicle {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!(
            "[Vehículo {}] Iniciado con tarjeta {}.",
            self.id, self.card_id
        );

        self.drive(ctx);
    }
}

impl Handler<MsgCompletedCharged> for Vehicle {
    type Result = ();

    fn handle(&mut self, _msg: MsgCompletedCharged, ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Vehículo {}] Carga completada. Volviendo a conducir...",
            self.id
        );
        
        self.drive(ctx);
    }
}