use crate::utils::messages::MsgPaymentRequest;
use crate::utils::types::FullCardData;
use actix::prelude::*;
use std::collections::HashMap;
use std::net::SocketAddr;

pub struct RegionalCoordinator {
    id: u32,
    central_server_addr: SocketAddr,
    map: HashMap<u32, (String, SocketAddr)>,
    card_cache: HashMap<usize, FullCardData>,
    unreported_spent: HashMap<usize, u64>,
    last_station_sale_timestamp: HashMap<u32, u64>,
    is_leader: bool,
    pending_risk_checks: HashMap<(u32, u64), MsgPaymentRequest>,
    leader_id: u32,
}

impl RegionalCoordinator {
    pub fn new(id: u32, map: HashMap<u32, (String, SocketAddr)>) -> Self {
        println!(
            "[Coord. {}] (Cerebro): Creado. Asumiendo rol de Líder (ID {}).",
            id, id
        );

        RegionalCoordinator {
            id,
            central_server_addr: SocketAddr::new("127.0.0.1".parse().unwrap(), 5000), //todo: cambiar esto
            map,
            card_cache: HashMap::new(),
            unreported_spent: HashMap::new(),
            last_station_sale_timestamp: HashMap::new(),
            is_leader: true,
            pending_risk_checks: HashMap::new(),
            leader_id: id,
        }
    }
}

impl Actor for RegionalCoordinator {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Coordinador Regional {}] (Cerebro): Iniciado.", self.id);
    }
}
