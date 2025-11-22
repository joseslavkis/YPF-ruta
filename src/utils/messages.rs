use crate::station::pump::Pump;
use crate::utils::types::{BulkId, CentralServerClientType, OfflineBatchId, SubserverClientType};
pub(crate) use crate::utils::types::{
    CentralCardData, CentralCompanyData, Fuel, FullCardData, LockedResource, OfflineSale,
    StationCardCache,
};
use actix::{Addr, Message};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::sync::mpsc::Sender;
use tokio::sync::oneshot;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MsgReportOfflineSalesBulk {
    pub station_id: u32,
    pub batch_id: OfflineBatchId,
    pub sales: Vec<OfflineSale>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgPeriodicStationCheck;

#[derive(Serialize, Deserialize, Debug, Clone)]
/// Subservidor -> Estación: Confirmación de que el lote fue procesado.
pub struct MsgOfflineAck {
    pub station_id: u32,
    pub batch_id: OfflineBatchId,
}
#[derive(Message)]
#[rtype(result = "()")]
/// Timer interno: La consulta al Central tardó demasiado.
pub struct ActMsgRiskCheckTimeout {
    pub station_id: u32,
    pub transaction_id: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgSaveBatchId(pub u64);

#[derive(Message)]
#[rtype(result = "u64")]
pub struct MsgLoadBatchId;
#[derive(Serialize, Deserialize, Debug)]
pub enum StationToSubserverMsg {
    PaymentRequest(MsgPaymentRequest),
    ReportOfflineSalesBulk(MsgReportOfflineSalesBulk),
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum SubserverToStationMsg {
    PaymentResponse(MsgPaymentResponse),
    OfflineAck(MsgOfflineAck),
    NewLeader(MsgNewLeader),
    GlobalCacheBulkUpdate(MsgGlobalCacheBulkUpdate),
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgReportOfflineSalesBulk(pub MsgReportOfflineSalesBulk);

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgOfflineAck(pub MsgOfflineAck);
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
/// Admin -> Central (TCP envuelto): Solicitud para crear una nueva compañía con límite global inicial.
#[derive(Clone)]
pub struct MsgAdminCreateCompany {
    pub admin_id: u32,
    pub company_id: usize,
    pub global_limit: u64,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
/// Admin -> Central (TCP envuelto): Solicitud para crear una nueva tarjeta dentro de una compañía.
#[derive(Clone)]
pub struct MsgAdminCreateCard {
    pub admin_id: u32,
    pub card_id: usize,
    pub company_id: usize,
    pub individual_limit: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
/// Mensaje interno: forzar reconexión del coordinador al nuevo líder central.
pub struct ActMsgCentralForceReconnect(pub SocketAddr);

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct MsgGlobalCacheBulkUpdate {
    pub all_cards: HashMap<usize, FullCardData>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgGlobalCacheBulkUpdate {
    pub msg_bulk: MsgGlobalCacheBulkUpdate,
}

#[derive(Serialize, Deserialize, Debug)]
/// Central -> Admin: Respuesta a creación de compañía o tarjeta (éxito / mensaje).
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

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgAdminCommandTimeout;

//Enviado por el Vehículo (TCP) a la Estación (Listener)
#[derive(Serialize, Deserialize, Debug, Clone)]
/// Vehículo -> Estación (TCP): Solicitud de carga de combustible.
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
/// Estación -> Vehículo (TCP): Resultado de la solicitud de carga (aprobada / motivo rechazo).
pub struct VehicleChargeResponse {
    pub approved: bool,
    pub reason: Option<String>,
}

//Mensaje interno para pedirle a un Pump que procese una solicitud de red.
#[derive(Message)]
#[rtype(result = "()")]
/// Estación (cerebro) -> Pump (actor): Procesar una solicitud entrante del vehículo.
pub struct ActMsgProcessVehicleRequest {
    pub request: VehicleChargeRequest,
    pub sender: oneshot::Sender<VehicleChargeResponse>,
}

#[derive(Clone, Serialize, Deserialize)]
/// Admin -> Central (TCP agrupado): Variantes de requests administrativos.
pub enum AdminToCentralMsg {
    RequestData(MsgAdminRequestData),
    RequestLock(MsgAdminRequestLock),
    UpdateLimit(MsgAdminUpdateLimit),
    ReleaseLock(MsgAdminReleaseLock),
    CreateCompany(MsgAdminCreateCompany),
    CreateCard(MsgAdminCreateCard),
}

#[derive(Message)]
#[rtype(result = "()")]
/// Mensaje interno: forzar reconexión a nueva dirección de líder.
pub struct ActMsgAdminForceReconnect(pub SocketAddr);

#[derive(Serialize, Deserialize)]
/// Central -> Admin (TCP agrupado): Variantes de respuestas administrativas.
pub enum CentralToAdminMsg {
    DataResponse(MsgAdminDataResponse),
    LockGranted(MsgAdminLockGranted),
    LockDenied(MsgAdminLockDenied),
    UpdateResponse(MsgAdminUpdateResponse),
    CreateResponse(MsgAdminCreateResponse),
    // Follower redirect: el nodo no es líder, incluye nuevo líder y su addr
    NotLeader { leader_id: u32, leader_addr: String },
    // Broadcast de cambio de líder: informativo para reconectar
    LeaderChanged(MsgNewLeader),
}

// task de STDIN -> Cerebro del admin
#[derive(Message)]
#[rtype(result = "()")]
/// STDIN -> Administrator: Línea de comando ingresada por usuario.
pub struct ActMsgCliCommand {
    pub command: String,
    pub sender: oneshot::Sender<()>,
}

// oreja del admin -> Cerebro del admin
#[derive(Message)]
#[rtype(result = "()")]
/// AdminConnection -> Administrator: Respuesta del servidor central ya deserializada.
pub struct ActMsgAdminResponse(pub CentralToAdminMsg);

// oreja del admin -> Cerebro del admin
#[derive(Message)]
#[rtype(result = "()")]
/// Señal: Conexión con servidor central establecida para administrador.
pub struct ActMsgAdminConnected;

#[derive(Message)]
#[rtype(result = "()")]
/// Señal: Conexión con servidor central perdida para administrador.
pub struct ActMsgToAdminDisconnected;

// Oreja (SubserverConnection) --> Cerebro (CentralServer)
#[derive(Message)]
#[rtype(result = "()")]
/// SubserverConnection -> CentralServer: Registro de subservidor (handshake interno Actix).
pub struct ActMsgRegisterSubserver {
    pub subserver_id: u32,
    pub tx: Sender<CentralToSubserverMsg>,
}
// Oreja (SubserverConnection) --> Cerebro (CentralServer)
#[derive(Message)]
#[rtype(result = "()")]
/// SubserverConnection -> CentralServer: Señal de desconexión del subservidor.
pub struct ActMsgSubserverDisconnected {
    pub subserver_id: u32,
}

#[derive(Message)]
#[rtype(result = "Result<(), String>")]
pub struct MsgAppendSale {
    pub sale: OfflineSale,
}

#[derive(Message)]
#[rtype(result = "Vec<OfflineSale>")]
pub struct MsgLoadAll;


#[derive(Message)]
#[rtype(result = "Result<(), String>")]
pub struct MsgUpdateStorage {
    pub sales: Vec<OfflineSale>,
}

// Cerebro (CentralServer) --> Oreja (SubserverConnection)
#[derive(Message)]
#[rtype(result = "()")]
/// CentralServer -> SubserverConnection: Enviar mensaje TCP serializable hacia el subservidor.
pub struct ActMsgSendToSubserver(pub CentralToSubserverMsg);

// Oreja (AdminConnection) --> Cerebro (CentralServer)
#[derive(Message)]
#[rtype(result = "()")]
/// AdminConnection -> CentralServer: Registro de administrador conectado.
pub struct ActMsgRegisterAdmin {
    pub admin_id: u32,
    pub tx: Sender<CentralToAdminMsg>,
}

// Oreja (AdminConnection) --> Cerebro (CentralServer)
#[derive(Message)]
#[rtype(result = "()")]
/// AdminConnection -> CentralServer: Señal de desconexión del administrador.
pub struct ActMsgAdminDisconnected {
    pub admin_id: u32,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgBatchAckTimeout {
    pub batch_id: OfflineBatchId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgPaymentTimeout {
    pub transaction_id: u64,
}

// Cerebro (CentralServer) --> Oreja (AdminConnection)
#[derive(Message)]
#[rtype(result = "()")]
/// CentralServer -> AdminConnection: Enviar respuesta TCP serializable al administrador.
pub struct ActMsgSendToAdmin(pub CentralToAdminMsg);

// Oreja (AdminConnection) --> Cerebro (CentralServer)
#[derive(Message)]
#[rtype(result = "()")]
/// AdminConnection -> CentralServer: Enviar request administrativo agrupado.
pub struct ActMsgAdminRequest(pub AdminToCentralMsg);

//oreja(subservidor) --> cerebro(subservidor)
//envuelve la peticion TCP de validación de pago de una estación
#[derive(Message)]
#[rtype(result = "()")]
/// StationConnection -> RegionalCoordinator: Solicitud de validación de venta online.
pub struct ActMsgStationPaymentRequest {
    pub station_id: u32,
    pub request: MsgPaymentRequest,
}

//oreja (Subservidor) -> cerebro (Subservidor)
//envuelve el reporte TCP de ventas offline de una Estación.
#[derive(Message)]
#[rtype(result = "()")]
/// StationConnection -> RegionalCoordinator: Reporte de venta offline.
pub struct ActMsgStationOfflineSale {
    pub station_id: u32,
    pub sale: OfflineSale,
}

// Cerebro (Subservidor) -> Oreja (StationConnection)
//envía una respuesta serializada de vuelta a la estación.
#[derive(Message)]
#[rtype(result = "()")]
/// RegionalCoordinator -> StationConnection: Enviar respuesta/ack serializable a estación.
pub struct ActMsgSendToStation(pub SubserverToStationMsg);

//oreja (subservidor) --> cerebro (subservidor)
#[derive(Message)]
#[rtype(result = "()")]
/// StationConnection/PeerConnection -> RegionalCoordinator: Señal de desconexión de estación.
pub struct ActMsgStationDisconnected {
    pub station_id: u32,
}
#[derive(Serialize, Deserialize, Debug, Clone)]
/// Subservidor -> Central (TCP): Mensajes enviados hacia el servidor central.
pub enum SubserverToCentralMsg {
    Handshake(MsgHandshakeCentralServer),
    ReportBulk(MsgReportBulk),
    BalanceCheckQuery(MsgBalanceCheckQuery),
    Coordinator(MsgCoordinator),
}

#[derive(Serialize, Deserialize, Debug, Clone)]
/// Central -> Subservidor (TCP): Respuestas y actualizaciones hacia subservidores.
pub enum CentralToSubserverMsg {
    BalanceCheckResponse(MsgBalanceCheckResponse),
    GlobalCacheUpdate(MsgGlobalCacheUpdate),
    GlobalCacheBulkUpdate(MsgGlobalCacheBulkUpdate),
    // Follower redirect: indica a qué líder reconectar
    NotLeader { leader_id: u32, leader_addr: String },
    // Broadcast de cambio de líder
    NewLeader(MsgNewLeader),
    BulkAck(MsgBulkAck),
}

#[derive(Serialize, Deserialize, Debug, Clone)]
/// Handshake subservidor/admin indicando tipo de cliente al servidor central.
pub struct MsgHandshakeCentralServer {
    pub client_type: CentralServerClientType,
    pub id: u32,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
/// Handshake estación/peer indicando tipo de cliente al subservidor.
pub struct MsgHandshakeSubserver {
    pub client_type: SubserverClientType,
    pub id: u32,
}

//oreja(subservidor) --> cerebro(subservidor)
#[derive(Message)]
#[rtype(result = "()")]
/// PeerConnection -> RegionalCoordinator: Mensaje de peer recibido (elección / ping / etc.).
pub struct ActMsgPeerMessage {
    pub peer_id: u32,
    pub msg: PeerToPeerMsg,
}

//cerebro(subservidor) --> oreja(subservidor)
#[derive(Message)]
#[rtype(result = "()")]
/// RegionalCoordinator -> PeerConnection: Enviar mensaje serializable a peer.
pub struct ActMsgSendToPeer(pub PeerToPeerMsg);

#[derive(Serialize, Deserialize, Debug, Clone)]
/// Peer ↔ Peer (TCP): Mensajes para elección Bully y latidos (ping/pong).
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
/// Timer interno: expiró el tiempo de espera para recibir OK en elección Bully.
pub struct ActMsgElectionTimeout;

// ====== Mensajes para réplica de servidores centrales (cluster Bully) ======

#[derive(Serialize, Deserialize, Debug, Clone)]
/// Mensajes que viajan por el socket P2P entre servidores centrales (multiplex Peer / Replicación).
pub enum CentralPeerWireMsg {
    Peer(PeerToPeerMsg),
    Repl(CentralReplicationMsg),
}

#[derive(Message)]
#[rtype(result = "()")]
/// Registro de peer central (cluster de servidores centrales) tras establecer canal interno.
pub struct ActMsgRegisterCentralPeer {
    pub peer_id: u32,
    pub tx: Sender<CentralPeerWireMsg>,
}

#[derive(Message)]
#[rtype(result = "()")]
/// Señal: peer central desconectado del cluster.
pub struct ActMsgCentralPeerDisconnected {
    pub peer_id: u32,
}

#[derive(Message)]
#[rtype(result = "()")]
/// Enviar mensaje de elección/latido a peer central.
pub struct ActMsgSendToCentralPeer(pub PeerToPeerMsg);

#[derive(Message)]
#[rtype(result = "()")]
/// Enviar mensaje de replicación a todos los peers (solo líder).
pub struct ActMsgBroadcastReplication(pub CentralReplicationMsg);

#[derive(Message)]
#[rtype(result = "Option<usize>")]
/// Query interno: obtener id del líder conocido por esta réplica.
pub struct ActMsgQueryLeader;

#[derive(Serialize, Deserialize, Debug, Clone)]
/// Mensajes de replicación de estado del Central (snapshot y mutaciones).
pub enum CentralReplicationMsg {
    FullSnapshot {
        version: u64,
        companies: HashMap<usize, CentralCompanyData>,
        cards: HashMap<usize, CentralCardData>,
        locked: HashMap<LockedResource, u32>,
    },
    ApplyCompanyCreate {
        version: u64,
        company_id: usize,
        global_limit: u64,
    },
    ApplyCardCreate {
        version: u64,
        card_id: usize,
        company_id: usize,
        individual_limit: u64,
    },
    ApplyCompanyLimitUpdate {
        version: u64,
        company_id: usize,
        new_limit: u64,
    },
    ApplyCardLimitUpdate {
        version: u64,
        card_id: usize,
        new_limit: u64,
    },
    ApplyBulkSpend {
        version: u64,
        bulks: HashMap<usize, u64>,
    },
    ReleaseLock {
        version: u64,
        resource: LockedResource,
    },
    GrantLock {
        version: u64,
        resource: LockedResource,
        owner_admin: u32,
    },
    RequestFullSnapshot {
        server_id: u64,
    },
}

#[derive(Message)]
#[rtype(result = "()")]
/// Mensaje interno: aplicar replicación entrante en réplica.
pub struct ActMsgApplyReplication(pub CentralReplicationMsg);

#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
/// Notificación de quién es el líder electo (peer/subservidor).
pub struct MsgCoordinator {
    pub leader_id: u32,
}

#[derive(Message)]
#[rtype(result = "()")]
/// Señal: conexión establecida con servidor central.
pub struct ActMsgCentralConnected;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgCentralDisconnected {
    pub central_id: usize,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgAdminCentralDisconnected {
    pub central_id: usize,
}

#[derive(Message)]
#[rtype(result = "()")]
/// SubserverConnection -> RegionalCoordinator: Mensaje del central ya deserializado.
pub struct ActMsgCentralMessage(pub CentralToSubserverMsg);

//Subserver --> Central
#[derive(Message)]
#[rtype(result = "()")]
/// RegionalCoordinator -> SubserverConnection: Enviar mensaje TCP agrupado al central.
pub struct ActMsgSendToCentral(pub SubserverToCentralMsg);

#[derive(Message)]
#[rtype(result = "()")]
/// PeerConnection -> RegionalCoordinator: Peer se desconectó.
pub struct ActMsgPeerDisconnected {
    pub peer_id: u32,
}
//surtidor --> vehicle
#[derive(Message)]
#[rtype(result = "()")]
/// Pump -> Vehicle: Venta completada; permite al vehículo cerrar interacción.
pub struct MsgCompletedCharged;

//surtidor --> estación
#[derive(Message)]
#[rtype(result = "()")]
/// Pump -> Estación: Solicita iniciar proceso de validación para una venta.
pub struct MsgAskForSale {
    pub card_id: usize,
    pub amount_price: u64,
    pub pump_addr: Addr<Pump>,
}

//estación --> surtidor
#[derive(Message, Deserialize)]
#[rtype(result = "()")]
/// Estación -> Pump: Decisión final (aprobada / motivo de rechazo).
pub struct MsgFinalDecision {
    pub approved: bool,
    pub reason: Option<String>,
}
//oreja(estación) --> Cerebro(estación)
//envuelve la respuesta TCP en un mensaje actix
#[derive(Message)]
#[rtype(result = "()")]
/// StationConnection -> Station: Respuesta de pago recibida del subservidor.
pub struct ActMsgPaymentResponse(pub MsgPaymentResponse);

//Oreja (Estación) -> Cerebro (Estación)
//El Subservidor confirma la sincronización de un lote offline.
#[derive(Message)]
#[rtype(result = "()")]
/// StationConnection -> Station: ACK de sincronización de lote offline.
pub struct ActMsgSyncAck(pub MsgSyncAck);

//oreja (Estación) -> cerebro (Estación)
//Se pierde la conexión tcp con el Subservidor.
#[derive(Message)]
#[rtype(result = "()")]
/// StationConnection -> Station: Señal de pérdida de conexión TCP con subservidor.
pub struct MsgConnectionLost;

//Oreja (Estación) -> Cerebro (Estación)
//Se recupera la conexión tcp con el Subservidor.
#[derive(Message)]
#[rtype(result = "()")]
/// StationConnection -> Station: Señal de reconexión TCP con subservidor.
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
/// StationConnection -> RegionalCoordinator: Reporte offline que genera un ACK de retorno.
pub struct ActMsgReportOfflineSale(pub MsgReportOfflineSale);

//Estacion -> Subservidor (TCP)
//Petición de validación para una venta online.
#[derive(Serialize, Deserialize, Debug, Clone)]
/// Estación -> Subservidor (TCP): Solicitud de validación de venta online.
pub struct MsgPaymentRequest {
    pub station_id: u32,
    pub card_id: usize,
    pub amount_price: u64,
    pub transaction_id: u64,
}

//Subservidor -> Estación (TCP)
//Respuesta a un MsgPaymentRequest.
#[derive(Serialize, Deserialize, Debug, Clone)]
/// Subservidor -> Estación (TCP): Respuesta a venta online con posible actualización de cache local.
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
/// Estación -> Subservidor (TCP): Reporte de una venta acumulada mientras estaba offline.
pub struct MsgReportOfflineSale {
    pub station_id: u32,
    pub sale: OfflineSale,
}

//para admin (internos)
#[derive(Message)]
#[rtype(result = "()")]
/// Administrator (interno) -> CentralServer: Enviar solicitud de lock sobre recurso.
pub struct MsgSendRequestLock {
    pub resource: LockedResource,
}
#[derive(Message)]
#[rtype(result = "()")]
/// Administrator (interno) -> CentralServer: Solicitar actualización de límite.
pub struct MsgSendUpdateLimit {
    pub resource: LockedResource,
    pub new_limit: u64,
}
#[derive(Message)]
#[rtype(result = "()")]
/// Administrator (interno) -> CentralServer: Liberar lock de recurso.
pub struct MsgSendReleaseLock {
    pub resource: LockedResource,
}
#[derive(Message)]
#[rtype(result = "()")]
/// Administrator (interno) -> CentralServer: Pedir datos de compañía.
pub struct MsgSendRequestData;
#[derive(Message)]
#[rtype(result = "()")]
/// Administrator: Notificación interna de lock concedido.
pub struct MsgReceivedLockGranted {
    pub resource: LockedResource,
}
#[derive(Message)]
#[rtype(result = "()")]
/// Administrator: Notificación interna de lock denegado con razón.
pub struct MsgReceivedLockDenied {
    pub resource: LockedResource,
    pub reason: String,
}
#[derive(Message)]
#[rtype(result = "()")]
/// Administrator: Notificación interna de resultado de actualización de límite.
pub struct MsgReceivedUpdateResponse {
    pub resource: LockedResource,
    pub success: bool,
    pub reason: Option<String>,
}
#[derive(Message)]
#[rtype(result = "()")]
/// Administrator: Notificación interna con datos de compañía y tarjetas.
pub struct MsgReceivedDataResponse {
    pub company_data: CentralCompanyData,
    pub cards_data: HashMap<usize, CentralCardData>,
}
#[derive(Message)]
#[rtype(result = "()")]
/// Administrator: Señal interna de desconexión del servidor.
pub struct MsgServerDisconnected;

//subservidor -> Estacion (TCP)
//ack de un MsgReportOfflineSale.
#[derive(Message)]
#[rtype(result = "()")]
#[derive(Serialize, Deserialize, Debug, Clone)]
/// Subservidor -> Estación (TCP): ACK a un reporte offline, con posible actualización de cache.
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
    pub bulk_id: BulkId,
    pub bulks: HashMap<usize, u64>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct MsgBulkAck {
    pub subserver_id: u32,
    pub bulk_id: BulkId,
    pub success: bool,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActMsgBulkRetry;

//mensajes actix interno
//oreja del subserver --> cerebro del subserver
//una estación se conecta
#[derive(Message)]
#[rtype(result = "()")]
/// StationConnection -> RegionalCoordinator: Registro de nueva estación conectada.
pub struct ActMsgRegisterStation {
    pub station_id: u32,
    pub tx: Sender<SubserverToStationMsg>,
}
#[derive(Message)]
#[rtype(result = "()")]
/// PeerConnection -> RegionalCoordinator: Registro de nuevo subservidor par conectado.
pub struct ActMsgRegisterPeer {
    pub peer_id: u32,
    pub tx: Sender<PeerToPeerMsg>,
}

#[derive(Message)]
#[rtype(result = "()")]
/// Timer interno: se alcanzó el timeout de envío de bulk (dispara reporte).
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
/// Subservidor -> Central (TCP): Consulta sincrónica de balance en zona de riesgo.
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
/// Central -> Subservidor (TCP): Respuesta a consulta de balance con decisión y posibles datos nuevos.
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
/// Admin -> Central (TCP): Solicitud de datos de su compañía.
#[derive(Clone)]
pub struct MsgAdminRequestData {
    pub admin_id: u32,
    pub company_id: usize,
}

//Servidor Central -> Subservidor (TCP)
//Propagación proactiva de un cambio de límite.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
/// Central -> Subservidor (TCP): Propagación proactiva de cambios de límites/cache de tarjeta.
pub struct MsgGlobalCacheUpdate {
    pub card_id: usize,
    pub data: FullCardData,
}
//Servidor Central -> Administrador (TCP)
//Respuesta a MsgAdminRequestData.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
/// Central -> Admin (TCP): Respuesta de datos de compañía y tarjetas más advertencias.
pub struct MsgAdminDataResponse {
    pub company_data: CentralCompanyData,
    pub cards_data: HashMap<usize, CentralCardData>,
    pub warning: Option<String>,
}

//Administrador -> Servidor Central (TCP)
#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize)]
/// Admin -> Central (TCP): Solicitud de lock sobre recurso (tarjeta o compañía).
#[derive(Clone)]
pub struct MsgAdminRequestLock {
    pub admin_id: u32,
    pub resource: LockedResource,
}

//Servidor Central -> Administrador (TCP)
#[derive(serde::Serialize, serde::Deserialize)]
/// Central -> Admin (TCP): Lock concedido.
pub struct MsgAdminLockGranted {
    pub resource: LockedResource,
}

//Servidor Central -> Administrador (TCP)
#[derive(serde::Serialize, serde::Deserialize, Debug)]
/// Central -> Admin (TCP): Lock denegado con razón.
pub struct MsgAdminLockDenied {
    pub resource: LockedResource,
    pub reason: String,
}

//Administrador -> Servidor Central (TCP)
#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize)]
/// Admin -> Central (TCP): Solicitud de actualización de límite en recurso bloqueado.
#[derive(Clone)]
pub struct MsgAdminUpdateLimit {
    pub admin_id: u32,
    pub resource: LockedResource,
    pub new_limit: u64,
}

//Servidor Central -> Administrador (TCP)
#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize)]
/// Central -> Admin (TCP): Resultado de actualización de límite.
pub struct MsgAdminUpdateResponse {
    pub resource: LockedResource,
    pub success: bool,
    pub reason: Option<String>,
}

//Administrador -> Servidor Central (TCP)
#[derive(Message)]
#[rtype(result = "()")]
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
/// Admin -> Central (TCP): Liberación de lock sobre recurso.
pub struct MsgAdminReleaseLock {
    pub admin_id: u32,
    pub resource: LockedResource,
}

#[cfg(test)]
mod tests {
    use super::*;
    use bincode;

    #[test]
    fn bincode_roundtrip_vehicle_charge_request() {
        let req = VehicleChargeRequest {
            card_id: 123,
            liters: 45.5,
            fuel: Fuel {
                fuel_type: "diesel".into(),
                price_per_liter: 1.23,
            },
        };
        let bytes = bincode::serialize(&req).expect("serialize");
        let out: VehicleChargeRequest = bincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(req.card_id, out.card_id);
        assert!((req.liters - out.liters).abs() < 1e-9);
        assert_eq!(req.fuel.fuel_type, out.fuel.fuel_type);
        assert!((req.fuel.price_per_liter - out.fuel.price_per_liter).abs() < 1e-9);
    }

    #[test]
    fn bincode_roundtrip_payment_req_resp() {
        let pr = MsgPaymentRequest {
            station_id: 9,
            card_id: 77,
            amount_price: 999,
            transaction_id: 555,
        };
        let bytes = bincode::serialize(&pr).unwrap();
        let pr2: MsgPaymentRequest = bincode::deserialize(&bytes).unwrap();
        assert_eq!(pr2.station_id, 9);
        assert_eq!(pr2.card_id, 77);
        assert_eq!(pr2.amount_price, 999);
        assert_eq!(pr2.transaction_id, 555);

        let resp = MsgPaymentResponse {
            transaction_id: 555,
            card_id: 77,
            approved: true,
            reason: Some("OK".into()),
            cache_data: Some(StationCardCache {
                soft_limit_price: 1000,
                hard_limit_price: 2000,
                last_known_global_spent: 100,
            }),
        };
        let bytes = bincode::serialize(&resp).unwrap();
        let resp2: MsgPaymentResponse = bincode::deserialize(&bytes).unwrap();
        assert!(resp2.approved);
        assert_eq!(resp2.reason.as_deref(), Some("OK"));
        assert!(resp2.cache_data.is_some());
    }

    #[test]
    fn enum_wrappers_roundtrip() {
        let s2s = StationToSubserverMsg::PaymentRequest(MsgPaymentRequest {
            station_id: 1,
            card_id: 2,
            amount_price: 3,
            transaction_id: 4,
        });
        let bytes = bincode::serialize(&s2s).unwrap();
        let s2s2: StationToSubserverMsg = bincode::deserialize(&bytes).unwrap();
        match s2s2 {
            StationToSubserverMsg::PaymentRequest(p) => {
                assert_eq!(p.station_id, 1);
                assert_eq!(p.card_id, 2);
            }
            _ => panic!("expected PaymentRequest"),
        }

        let c2s = CentralToSubserverMsg::BalanceCheckResponse(MsgBalanceCheckResponse {
            card_id: 5,
            transaction_id: 6,
            station_id: 7,
            approved: false,
            reason: Some("No".into()),
            updated_cache_data: None,
        });
        let bytes = bincode::serialize(&c2s).unwrap();
        let c2s2: CentralToSubserverMsg = bincode::deserialize(&bytes).unwrap();
        match c2s2 {
            CentralToSubserverMsg::BalanceCheckResponse(r) => {
                assert!(!r.approved);
                assert_eq!(r.reason.as_deref(), Some("No"));
            }
            _ => panic!("expected BalanceCheckResponse"),
        }
    }
}
