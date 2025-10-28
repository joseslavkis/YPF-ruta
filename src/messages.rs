use actix::{Addr, Message};
use crate::station::pump::{Pump};
use crate::utils::types::Fuel;

#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgAskForSale {
    pub card_id: usize,
    pub liters: f64,
    pub fuel: Fuel,
    pub pump_addr: Addr<Pump>,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgFinalDecision {
    pub approved: bool,
}
