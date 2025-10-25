
use actix::prelude::*;
use std::collections::HashMap;
use crate::vehicle_worker::{Vehicle, Worker};

/// Struct que respresenta una empresa cliente de YPF
pub struct Company {
    id: usize,
    name: String,
    cards: Vec<FuelCard> = Vec::new(),
    vehicles_workers: Vec<(Vehicle, Worker)> = Vec::new(),
    card_per_vehicle: HashMap<FuelCard, Vehicle> = HashMap::new(),
}

impl Actor for Company {
    type Context = Context<Self>;
}