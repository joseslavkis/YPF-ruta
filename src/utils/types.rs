use serde::{Deserialize, Serialize};
use std::collections::HashSet;

pub type CardId = usize;
pub type CompanyId = usize;
pub type StationId = usize;
pub type AdminId = usize;

#[derive(Serialize, Deserialize, Debug, Clone)]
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

#[derive(Clone, Debug)]
pub struct LockRequest {
    pub admin_id: u32,
}

impl From<CentralCardData> for FullCardData {
    fn from(central: CentralCardData) -> Self {
        FullCardData {
            company_id: central.company_id,
            individual_limit_price: central.individual_limit_price,
            company_global_limit_price: 0,
            soft_limit_price: central.soft_limit,
            hard_limit_price: central.hard_limit,
            last_known_global_spent: central.current_spent,
        }
    }
}

impl From<FullCardData> for StationCardCache {
    fn from(f: FullCardData) -> Self {
        StationCardCache {
            soft_limit_price: f.soft_limit_price,
            hard_limit_price: f.hard_limit_price,
            last_known_global_spent: f.last_known_global_spent,
        }
    }
}
