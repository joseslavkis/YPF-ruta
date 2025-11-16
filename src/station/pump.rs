use crate::station::station::Station;
use crate::utils::messages::{
    ActMsgProcessVehicleRequest, MsgAskForSale, MsgFinalDecision, VehicleChargeResponse,
};
use actix::prelude::*;
use std::collections::VecDeque;
use tokio::sync::oneshot;

#[derive(Debug)]
pub enum SurtidorState {
    Idle,
    Busy {
        sender: oneshot::Sender<VehicleChargeResponse>,
    },
}

pub struct Pump {
    id: usize,
    station_actor: Addr<Station>,
    state: SurtidorState,
    waiting_queue: VecDeque<ActMsgProcessVehicleRequest>,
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
                self.id, next_msg.request.card_id
            );

            self.state = SurtidorState::Busy {
                sender: next_msg.sender,
            };

            self.station_actor.do_send(MsgAskForSale {
                card_id: next_msg.request.card_id,
                amount_price: (next_msg.request.liters * next_msg.request.fuel.price_per_liter)
                    as u64,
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

impl Handler<ActMsgProcessVehicleRequest> for Pump {
    type Result = ();

    fn handle(
        &mut self,
        msg: ActMsgProcessVehicleRequest,
        ctx: &mut Context<Self>,
    ) -> Self::Result {
        println!(
            "[Surtidor {}]: Vehículo (TCP) con tarjeta {} solicita {} litros de {}",
            self.id, msg.request.card_id, msg.request.liters, msg.request.fuel.fuel_type
        );

        match &self.state {
            SurtidorState::Idle => {
                println!("[Surtidor {}]: Libre. Atendiendo...", self.id);

                self.state = SurtidorState::Busy { sender: msg.sender };

                self.station_actor.do_send(MsgAskForSale {
                    card_id: msg.request.card_id,
                    amount_price: (msg.request.liters * msg.request.fuel.price_per_liter) as u64,
                    pump_addr: ctx.address(),
                });
            }
            SurtidorState::Busy { .. } => {
                println!(
                    "[Surtidor {}]: Ocupado. Encolando vehículo (TCP) con tarjeta {}...",
                    self.id, msg.request.card_id
                );
                self.waiting_queue.push_back(msg);
            }
        }
    }
}

impl Handler<MsgFinalDecision> for Pump {
    type Result = ();

    fn handle(&mut self, msg: MsgFinalDecision, ctx: &mut Context<Self>) -> Self::Result {
        let (sender, response) = match std::mem::replace(&mut self.state, SurtidorState::Idle) {
            SurtidorState::Busy { sender } => {
                let response = VehicleChargeResponse {
                    approved: msg.approved,
                    reason: msg.reason,
                };

                if response.approved {
                    println!(
                        "[Surtidor {}]: Venta APROBADA. Respondiendo a tarea de red...",
                        self.id
                    );
                } else {
                    println!(
                        "[Surtidor {}]: Venta RECHAZADA. Respondiendo a tarea de red...",
                        self.id
                    );
                }

                (Some(sender), Some(response))
            }
            SurtidorState::Idle => {
                println!(
                    "[Surtidor {}]: Recibida MsgFinalDecision en estado Idle (ignorando).",
                    self.id
                );
                (None, None)
            }
        };

        if let (Some(sender), Some(response)) = (sender, response) {
            if sender.send(response).is_err() {
                println!(
                    "[Surtidor {}]: Error: Tarea de red (Vehículo) dejó de esperar la respuesta.",
                    self.id
                );
            }
        }

        self.process_next_in_queue(ctx);
    }
}
