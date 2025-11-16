use crate::central_server::admin_connection::AdminConnection;
use crate::station::pump::Pump;
pub(crate) use crate::utils::types::{
    CentralCardData, CentralCompanyData, Fuel, FullCardData, LockedResource, OfflineSale,
    StationCardCache,
};
use crate::utils::types::{CentralServerClientType, SubserverClientType};
use actix::{Addr, Message};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::sync::mpsc::Sender;
use tokio::sync::oneshot;

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct MsgAdminCreateCompany {
    pub admin_id: u32,
    pub company_id: usize,
    pub global_limit: u64,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct MsgAdminCreateCard {
    pub admin_id: u32,
    pub card_id: usize,
    pub company_id: usize,
    pub individual_limit: u64,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct MsgAdminCreateResponse {
    pub success: bool,
    pub message: String,
}

// Enviado por el Coordinador Regional a la Estación cuando cambia el líder
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MsgNewLeader {
    pub new_leader_id: u32,
    pub new_leader_addr: String,
}

//Enviado por el Vehículo (TCP) a la Estación (Listener)
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct VehicleChargeRequest {
    pub card_id: usize,
    pub liters: f64,
    pub fuel: Fuel,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum StationListenerClientType {
    Vehicle,
    Coordinator(u32),
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MsgHandshakeStation {
    pub client_type: StationListenerClientType,
}

//Enviado por Estación al Vehículo (TCP)
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct VehicleChargeResponse {
    pub approved: bool,
    pub reason: Option<String>,
}

//Mensaje interno para pedirle a un Pump que procese una solicitud de red.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgProcessVehicleRequest {
    pub request: VehicleChargeRequest,
    pub sender: oneshot::Sender<VehicleChargeResponse>,
}

#[derive(Serialize, Deserialize)]
pub enum AdminToCentralMsg {
    RequestData(MsgAdminRequestData),
    RequestLock(MsgAdminRequestLock),
    UpdateLimit(MsgAdminUpdateLimit),
    ReleaseLock(MsgAdminReleaseLock),
    CreateCompany(MsgAdminCreateCompany),
    CreateCard(MsgAdminCreateCard),
}

#[derive(Serialize, Deserialize)]
pub enum CentralToAdminMsg {
    DataResponse(MsgAdminDataResponse),
    LockGranted(MsgAdminLockGranted),
    LockDenied(MsgAdminLockDenied),
    UpdateResponse(MsgAdminUpdateResponse),
    CreateResponse(MsgAdminCreateResponse),
}

// task de STDIN -> Cerebro del admin
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgCliCommand {
    pub command: String,
    pub sender: oneshot::Sender<()>,
}

// oreja del admin -> Cerebro del admin
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgAdminResponse(pub CentralToAdminMsg);

// oreja del admin -> Cerebro del admin
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgAdminConnected;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgToAdminDisconnected;

// Oreja (SubserverConnection) --> Cerebro (CentralServer)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgRegisterSubserver {
    pub subserver_id: u32,
    pub tx: Sender<CentralToSubserverMsg>,
}
// Oreja (SubserverConnection) --> Cerebro (CentralServer)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgSubserverDisconnected {
    pub subserver_id: u32,
}

// Cerebro (CentralServer) --> Oreja (SubserverConnection)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgSendToSubserver(pub CentralToSubserverMsg);

// Oreja (AdminConnection) --> Cerebro (CentralServer)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgRegisterAdmin {
    pub admin_id: u32,
    pub tx: Sender<CentralToAdminMsg>,
}

// Oreja (AdminConnection) --> Cerebro (CentralServer)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgAdminDisconnected {
    pub admin_id: u32,
}

// Cerebro (CentralServer) --> Oreja (AdminConnection)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgSendToAdmin(pub CentralToAdminMsg);

// Oreja (AdminConnection) --> Cerebro (CentralServer)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgAdminRequest(pub AdminToCentralMsg);

//oreja(subservidor) --> cerebro(subservidor)
//envuelve la peticion TCP de validación de pago de una estación
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgStationPaymentRequest {
    pub station_id: u32,
    pub request: MsgPaymentRequest,
}

//oreja (Subservidor) -> cerebro (Subservidor)
//envuelve el reporte TCP de ventas offline de una Estación.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgStationOfflineSale {
    pub station_id: u32,
    pub sale: OfflineSale,
}

// Cerebro (Subservidor) -> Oreja (StationConnection)
//envía una respuesta serializada de vuelta a la estación.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgSendToStation(pub SubserverToStationMsg);

//oreja (subservidor) --> cerebro (subservidor)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgStationDisconnected {
    pub station_id: u32,
}
//enum para mensajes de estación a subserver (para deserialización en oreja)
#[derive(Serialize, Deserialize, Debug)]
pub enum StationToSubserverMsg {
    PaymentRequest(MsgPaymentRequest),
    ReportOfflineSale(MsgReportOfflineSale),
}

#[derive(Serialize, Deserialize, Debug)]
pub enum SubserverToStationMsg {
    PaymentResponse(MsgPaymentResponse),
    SyncAck(MsgSyncAck),
    NewLeader(MsgNewLeader),
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum SubserverToCentralMsg {
    Handshake(MsgHandshakeCentralServer),
    ReportBulk(MsgReportBulk),
    BalanceCheckQuery(MsgBalanceCheckQuery),
    Coordinator(MsgCoordinator),
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum CentralToSubserverMsg {
    BalanceCheckResponse(MsgBalanceCheckResponse),
    GlobalCacheUpdate(MsgGlobalCacheUpdate),
    //todo: mas mensajes
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MsgHandshakeCentralServer {
    pub client_type: CentralServerClientType,
    pub id: u32,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MsgHandshakeSubserver {
    pub client_type: SubserverClientType,
    pub id: u32,
}

//oreja(subservidor) --> cerebro(subservidor)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgPeerMessage {
    pub peer_id: u32,
    pub msg: PeerToPeerMsg,
}

//cerebro(subservidor) --> oreja(subservidor)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgSendToPeer(pub PeerToPeerMsg);

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum PeerToPeerMsg {
    Election(u32),
    Ok(u32),
    Coordinator(u32),
    Ping(u32),
    Pong(u32),
    ReadLoopFailed(),
}

/// Subservidor -> Subservidor
/// Mensaje que indica que el tiempo de espera para recibir un OK ha expirado (elección Bully)
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgElectionTimeout;

#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct MsgCoordinator {
    pub leader_id: u32,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgCentralConnected;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgCentralDisconnected;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgCentralMessage(pub CentralToSubserverMsg);

//Subserver --> Central
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgSendToCentral(pub SubserverToCentralMsg);

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgPeerDisconnected {
    pub peer_id: u32,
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
    pub amount_price: u64,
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

//Oreja (Estación) -> Cerebro (Estación)
//Cambia la dirección del subservidor líder (reconexión por cambio de líder)
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgUpdateSubserverAddr {
    pub new_addr: SocketAddr,
}

//Oreja (Subservidor) -> Cerebro (Subservidor)
//Envuelve el reporte TCP de ventas offline de una Estación.
#[derive(Message, Debug)]
#[rtype(result = "MsgSyncAck")] // Devuelve el struct de red
pub struct ActMsgReportOfflineSale(pub MsgReportOfflineSale);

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
#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct MsgReportBulk {
    pub subserver_id: usize,
    pub bulks: HashMap<usize, u64>, //(card_id, monto_a_reportar)
}

//mensajes actix interno
//oreja del subserver --> cerebro del subserver
//una estación se conecta
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgRegisterStation {
    pub station_id: u32,
    pub tx: Sender<SubserverToStationMsg>,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgRegisterPeer {
    pub peer_id: u32,
    pub tx: Sender<PeerToPeerMsg>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgBulkTimeout;

/// Mensaje periódico para reintentar notificar a estaciones que no pudieron ser contactadas
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgRetryNotifyStations;

/// Registra estaciones que fallaron al ser notificadas sobre cambio de líder
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgRegisterFailedNotifications {
    pub failed_stations: Vec<(usize, std::net::SocketAddr)>,
}

/// Agrega reintentos actualizados a la lista
#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgAddRetries {
    pub retries: Vec<crate::regional_coord::coordinator::StationNotificationRetry>,
}

//Consulta síncrona para una venta en "Zona de Riesgo".
#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct MsgBalanceCheckQuery {
    pub subserver_id: u32,
    pub card_id: usize,
    pub transaction_id: u64,
    pub station_id: u32,
    pub amount_price: u64,
}

//Servidor Central -> Subservidor (TCP)
//Respuesta a un MsgBalanceCheckQuery.
#[derive(Serialize, Deserialize, Debug, Clone)]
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
#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminRequestData {
    pub admin_id: u32,
    pub company_id: usize,
}

//Servidor Central -> Subservidor (TCP)
//Propagación proactiva de un cambio de límite.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct MsgGlobalCacheUpdate {
    pub card_id: usize,
    pub data: FullCardData,
}
//Servidor Central -> Administrador (TCP)
//Respuesta a MsgAdminRequestData.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct MsgAdminDataResponse {
    pub company_data: CentralCompanyData,
    pub cards_data: HashMap<usize, CentralCardData>,
    pub warning: Option<String>,
}

//Administrador -> Servidor Central (TCP)
#[derive(Message)]
#[rtype(result = "()")]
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
#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub struct MsgAdminLockDenied {
    pub resource: LockedResource,
    pub reason: String,
}

//Administrador -> Servidor Central (TCP)
#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminUpdateLimit {
    pub admin_id: u32,
    pub resource: LockedResource,
    pub new_limit: u64,
}

//Servidor Central -> Administrador (TCP)
#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize)]
pub struct MsgAdminUpdateResponse {
    pub resource: LockedResource,
    pub success: bool,
    pub reason: Option<String>,
}

//Administrador -> Servidor Central (TCP)
#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct MsgAdminReleaseLock {
    pub admin_id: u32,
    pub resource: LockedResource,
}
