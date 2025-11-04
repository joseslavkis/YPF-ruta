use crate::station::pump::Pump;
pub(crate) use crate::utils::types::{
    CentralCardData, CentralCompanyData, Fuel, FullCardData, LockedResource, OfflineSale,
    StationCardCache,
};
use actix::{Addr, Message};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use crate::station::vehicle::Vehicle;
//vehicle --> surtidor

#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgClientArrived {
    pub(crate) card_id: usize,
    pub(crate) liters: f64,
    pub(crate) fuel: Fuel,
    pub vehiculo_addr: Addr<Vehicle>,
}
//surtidor --> vehicle
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgCompletedCharged;


//surtidor --> estación
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgAskForSale {
    pub card_id: usize,
    pub liters: f64,
    pub fuel: Fuel,
    pub pump_addr: Addr<Pump>,
}

//estación --> surtidor
#[derive(Message, Deserialize)]
#[rtype(result = "()")]
pub struct MsgFinalDecision {
    pub approved: bool,
    pub reason: Option<String>,
}
//oreja(estación) --> Cerebro(estación)
//envuelve la respuesta TCP en un mensaje actix
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgPaymentResponse(pub MsgPaymentResponse);

//Oreja (Estación) -> Cerebro (Estación)
//El Subservidor confirma la sincronización de un lote offline.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgSyncAck(pub MsgSyncAck);

//oreja (Estación) -> cerebro (Estación)
//Se pierde la conexión tcp con el Subservidor.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgConnectionLost;

//Oreja (Estación) -> Cerebro (Estación)
//Se recupera la conexión tcp con el Subservidor.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgConnectionRestored;

//Oreja (Subservidor) -> Cerebro (Subservidor)
//Envuelve la petición tcp de una Estación.
#[derive(Message, Debug)]
#[rtype(result = "MsgPaymentResponse")] // Devuelve el struct de red
pub struct ActMsgPaymentRequest(pub MsgPaymentRequest);

//Oreja (Subservidor) -> Cerebro (Subservidor)
//Envuelve el reporte TCP de ventas offline de una Estación.
#[derive(Message, Debug)]
#[rtype(result = "MsgSyncAck")] // Devuelve el struct de red
pub struct ActMsgReportOfflineSale(pub MsgReportOfflineSale);

/*
ACA FALTAN ELECTION MSGS, HEARTBEATS, ETC.

*/

//Estacion -> Subservidor (TCP)
//Petición de validación para una venta online.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MsgPaymentRequest {
    pub station_id: u32,
    pub card_id: usize,
    pub amount_price: u64,
    pub transaction_id: u64,
}

//Subservidor -> Estación (TCP)
//Respuesta a un MsgPaymentRequest.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MsgPaymentResponse {
    pub transaction_id: u64,
    pub card_id: usize,
    pub approved: bool,
    pub reason: Option<String>,
    pub cache_data: Option<StationCardCache>, //update de esa tarjeta
}

//Estacion -> Subservidor (TCP)
//Envía un lote de ventas acumuladas mientras estaba offline.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MsgReportOfflineSale {
    pub station_id: u32,
    pub sale: OfflineSale,
}

//para admin (internos)
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgSendRequestLock {
    pub resource: LockedResource,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgSendUpdateLimit {
    pub resource: LockedResource,
    pub new_limit: u64,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgSendReleaseLock {
    pub resource: LockedResource,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgSendRequestData;
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgReceivedLockGranted {
    pub resource: LockedResource,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgReceivedLockDenied {
    pub resource: LockedResource,
    pub reason: String,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgReceivedUpdateResponse {
    pub resource: LockedResource,
    pub success: bool,
    pub reason: Option<String>,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgReceivedDataResponse {
    pub company_data: CentralCompanyData,
    pub cards_data: HashMap<usize, CentralCardData>,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgServerDisconnected;

//subservidor -> Estacion (TCP)
//ack de un MsgReportOfflineSale.
#[derive(Message)]
#[rtype(result = "()")]
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MsgSyncAck {
    pub card_id: usize,
    pub cache_data: Option<StationCardCache>, //devuelve cache actualizada
}

//Subservidor -> Servidor Central (TCP)
//Reporte periódico de gastos (Bulk por Umbral o Timeout).
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgReportBulk {
    pub bulks: HashMap<usize, u64>, //(card_id, monto_a_reportar)
}

//Consulta síncrona para una venta en "Zona de Riesgo".
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgBalanceCheckQuery {
    pub card_id: usize,
    pub transaction_id: u64,
    pub station_id: u32,
    pub amount_price: u64,
}

//Servidor Central -> Subservidor (TCP)
//Respuesta a un MsgBalanceCheckQuery.
#[derive(Serialize, Deserialize, Debug)]
pub struct MsgBalanceCheckResponse {
    pub card_id: usize,
    pub transaction_id: u64,
    pub station_id: u32,
    pub approved: bool,
    pub reason: Option<String>,
    pub updated_cache_data: Option<FullCardData>,
}

//Administrador -> Servidor Central (TCP)
//Pide los datos de su compañía.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminRequestData {
    pub admin_id: u32,
    pub company_id: usize,
}

//Servidor Central -> Subservidor (TCP)
//Propagación proactiva de un cambio de límite.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgGlobalCacheUpdate {
    pub card_id: usize,
    pub data: FullCardData,
}
//Servidor Central -> Administrador (TCP)
//Respuesta a MsgAdminRequestData.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminDataResponse {
    pub company_data: CentralCompanyData,
    pub cards_data: HashMap<usize, CentralCardData>,
}

//Administrador -> Servidor Central (TCP)
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminRequestLock {
    pub admin_id: u32,
    pub resource: LockedResource,
}

//Servidor Central -> Administrador (TCP)
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminLockGranted {
    pub resource: LockedResource,
}

//Servidor Central -> Administrador (TCP)
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminLockDenied {
    pub resource: LockedResource,
    pub reason: String,
}

//Administrador -> Servidor Central (TCP)
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminUpdateLimit {
    pub admin_id: u32,
    pub resource: LockedResource,
    pub new_limit: u64,
}

//Servidor Central -> Administrador (TCP)
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminUpdateResponse {
    pub resource: LockedResource,
    pub success: bool,
    pub reason: Option<String>,
}

//Administrador -> Servidor Central (TCP)
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminReleaseLock {
    pub admin_id: u32,
    pub resource: LockedResource,
}
