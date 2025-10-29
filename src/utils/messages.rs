use std::collections::HashMap;
use actix::{Addr, Message};
use serde::{Deserialize, Serialize};
use crate::station::pump::{Pump};
use crate::utils::types::{CardData, CardId, CompanyData, CompanyId, Fuel, Payment};

#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgAskForSale {
    pub card_id: usize,
    pub liters: f64,
    pub company_id: usize,
    pub fuel: Fuel,
    pub pump_addr: Addr<Pump>,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgFinalDecision {
    pub approved: bool,
}


//lo que la estación envia por tcp a su coordinador regional
//estación --> coordinador regional (subserver)
#[derive(Serialize, Debug, Clone)]
pub struct ValidateSaleRequest {
    pub station_id: usize,
    pub card_id: usize,
    pub company_id: usize,
    pub amount: f64,
}

//coordinador hacia --> estación por tcp
#[derive(Deserialize, Debug, Clone)]
pub struct SaleResponse {
    pub approved: bool,
    pub updated_card_data: Option<CardData>,
    pub updated_company_data: Option<CompanyData>,
}

//servidor central --> coordinador regional --> estación por tcp
//coordinador regional --> estación
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum UpdateData {
    Card(CardId, CardData),
    Company(CompanyId, CompanyData),
    Bulk {//a bulk of data for sending multiple data at once
        cards: HashMap<CardId, CardData>,
        companies: HashMap<CompanyId, CompanyData>,
    }
}


#[derive(Message, Debug, Clone)]
#[rtype(result = "()")]
pub struct PushLimitUpdate(pub UpdateData);

//estación --> coordinador regional (subserver) por tcp cuando está offline
#[derive(Serialize, Debug, Clone)]
pub struct SyncOfflineSales {
    pub station_id: usize,
    pub payments: Vec<Payment>,
}

//coordinador regional --> estación por tcp para successful sync de offline sales
#[derive(Deserialize, Debug, Clone)]
pub struct SyncResponse {
    pub success: bool,
}


