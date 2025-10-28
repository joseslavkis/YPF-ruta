use serde::{Deserialize, Serialize};

pub type CardId = usize;
pub type CompanyId = usize;
pub type StationId = usize;
pub type AdminId = usize;

#[derive(Debug, Clone)]
pub struct Fuel {
    pub fuel_type: String,
    pub price_per_liter: f64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct CardData {
    pub company_id: CompanyId,
    pub individual_limit: f64,
    pub individual_spent: f64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct CompanyData {
    pub global_limit: f64,
    pub global_spent: f64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Payment {
    pub station_id: StationId,
    pub card_id: CardId,
    pub amount: f64,
}