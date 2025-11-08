use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use crate::utils::messages::{MsgPaymentRequest, MsgPaymentResponse, MsgReportOfflineSale, MsgSyncAck};

pub type CardId = usize;
pub type CompanyId = usize;
pub type StationId = usize;
pub type AdminId = usize;

#[derive(Debug, Clone)]
pub struct Fuel {
    pub fuel_type: String,
    pub price_per_liter: f64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OfflineSale {
    pub card_id: usize,
    pub price_amount: u64,
    pub timestamp: u64,          //tiempo exacto de cuando se realizó la venta
    pub approval_reason: String, //ej: "BlindApproval", "LocalCacheOk"
}

#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct FullCardData {
    pub company_id: usize,
    pub individual_limit_price: u64,
    pub company_global_limit_price: u64,
    pub soft_limit_price: u64,
    pub hard_limit_price: u64,
    pub last_known_global_spent: u64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum SubserverClientType {
    Station,
    PeerSubserver,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum CentralServerClientType {
    RegionalCoordinator,
    AdminClient,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CentralCardData {
    pub company_id: usize,
    pub individual_limit_price: u64,
    pub current_spent: u64,
    pub soft_limit: u64,
    pub hard_limit: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CentralCompanyData {
    pub global_limit_price: u64,
    pub current_global_spent: u64,
    pub cards_in_company: HashSet<usize>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Hash, Eq, PartialEq)]
pub enum LockedResource {
    Company(usize),
    Card(usize),
}

#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct StationCardCache {
    pub soft_limit_price: u64,
    pub hard_limit_price: u64,
    pub last_known_global_spent: u64,
}
