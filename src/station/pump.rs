use crate::station::station::Station;
use crate::utils::messages::{MsgAskForSale, MsgClientArrived, MsgCompletedCharged, MsgFinalDecision};
use actix::prelude::*;
use std::collections::VecDeque;
use crate::station::vehicle::Vehicle;

#[derive(Debug, Clone, PartialEq)]
pub enum SurtidorState {
    Idle,
    Busy { current_vehicle: Addr<Vehicle> },
}

pub struct Pump {
    id: usize,
    station_actor: Addr<Station>,
    state: SurtidorState,
    waiting_queue: VecDeque<MsgClientArrived>,
}

impl Pump {
    pub fn new(id: usize, station_address: Addr<Station>) -> Self {
        Pump {
            id,
            station_actor: station_address,
            state: SurtidorState::Idle,
            waiting_queue: VecDeque::new(),
        }
    }

    fn process_next_in_queue(&mut self, ctx: &mut Context<Self>) {
        if let Some(next_msg) = self.waiting_queue.pop_front() {
            println!(
                "[Surtidor {}]: Atendiendo al siguiente vehículo en cola (Card: {})...",
                self.id, next_msg.card_id
            );

            self.state = SurtidorState::Busy {
                current_vehicle: next_msg.vehiculo_addr.clone(),
            };

            self.station_actor.do_send(MsgAskForSale {
                card_id: next_msg.card_id,
                liters: next_msg.liters,
                fuel: next_msg.fuel,
                pump_addr: ctx.address(),
            });
        } else {
            println!("[Surtidor {}]: Cola vacía, pasando a Idle.", self.id);
            self.state = SurtidorState::Idle;
        }
    }
}

impl Actor for Pump {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Surtidor {}]: Iniciado en estado Idle.", self.id);
    }
}

impl Handler<MsgClientArrived> for Pump {
    type Result = ();

    fn handle(&mut self, msg: MsgClientArrived, ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Surtidor {}]: Vehículo con tarjeta {} solicita {} litros de {}",
            self.id, msg.card_id, msg.liters, msg.fuel.fuel_type
        );

        match &self.state {
            SurtidorState::Idle => {
                println!("[Surtidor {}]: Libre. Atendiendo...", self.id);

                self.state = SurtidorState::Busy {
                    current_vehicle: msg.vehiculo_addr.clone(),
                };

                self.station_actor.do_send(MsgAskForSale {
                    card_id: msg.card_id,
                    liters: msg.liters,
                    fuel: msg.fuel,
                    pump_addr: ctx.address(),
                });
            }
            SurtidorState::Busy { .. } => {
                println!(
                    "[Surtidor {}]: Ocupado. Encolando vehículo con tarjeta {}...",
                    self.id, msg.card_id
                );
                self.waiting_queue.push_back(msg);
            }
        }
    }
}

impl Handler<MsgFinalDecision> for Pump {
    type Result = ();

    fn handle(&mut self, msg: MsgFinalDecision, ctx: &mut Context<Self>) -> Self::Result {
        if let SurtidorState::Busy { current_vehicle } = &self.state {
            if msg.approved {
                println!(
                    "[Surtidor {}]: Venta APROBADA. Procediendo con la carga...",
                    self.id
                );
            } else {
                println!(
                    "[Surtidor {}]: Venta RECHAZADA. Motivo: {:?}",
                    self.id, msg.reason
                );
            }

            current_vehicle.do_send(MsgCompletedCharged);

            self.process_next_in_queue(ctx);
        } else {
            println!(
                "[Surtidor {}]: Recibida MsgFinalDecision en estado Idle (ignorando).",
                self.id
            );
        }
    }
}