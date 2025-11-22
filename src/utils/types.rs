use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::time::Instant;

pub type OfflineBatchId = u64;
pub type CardId = usize;
pub type CompanyId = usize;
pub type StationId = usize;
pub type AdminId = usize;
pub type BulkId = u64;
#[derive(Debug, Clone)]
pub struct PendingBulk {
    pub bulk_id: BulkId,
    pub bulks: HashMap<usize, u64>,
    pub timestamp: Instant,
}
pub const COMMAND_TIMEOUT_SECS: u64 = 10;
pub const BULK_TIMEOUT_SECS: u64 = 10;
pub const BULK_ACK_TIMEOUT_SECS: u64 = 30;
pub const BULK_MIN_AMOUNT: u64 = 2000;
pub const INITIAL_RETRY_DELAY: Duration = Duration::from_secs(1);
pub const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);
pub const STATION_BROADCAST_THRESHOLD: usize = 5000;
pub const CENTRAL_BROADCAST_THRESHOLD: usize = 2000;
pub const TIMEOUT_WAITING_OFFLINE_ACK: usize = 15;
pub const MAX_BATCH_RETRIES: u32 = 3;
pub const TIMEOUT_WAITING_PAYMENT_RESPONSE: u64 = 10;
pub const TIMEOUT_WAITING_BALANCE_CHECK_RESPONSE: u64 = 5;
/// Información del combustible elegido en una solicitud de carga.
/// Se usa para calcular el monto total (litros * precio).
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Fuel {
    pub fuel_type: String,
    pub price_per_liter: f64,
}

/// Representa una venta realizada mientras la estación estaba offline.
/// Se almacena localmente para luego sincronizarse con el subservidor.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OfflineSale {
    pub card_id: usize,
    pub price_amount: u64,
    /// tiempo exacto de cuando se realizó la venta
    pub timestamp: u64,
    /// ej: "BlindApproval", "LocalCacheOk"
    pub approval_reason: String,
}

/// Vista completa de una tarjeta que se propaga hacia subservidores / estaciones.
/// Contiene límites y el último gasto global conocido para sincronizar caches.
#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct FullCardData {
    pub company_id: usize,
    pub individual_limit_price: u64,
    pub company_global_limit_price: u64,
    pub soft_limit_price: u64,
    pub hard_limit_price: u64,
    pub last_known_global_spent: u64,
}

/// Tipo de cliente que se conecta a un subservidor (coordinador regional).
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum SubserverClientType {
    Station,
    PeerSubserver,
}

/// Tipo de cliente que se conecta al servidor central.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum CentralServerClientType {
    RegionalCoordinator,
    AdminClient,
    CentralPeer,
}

/// Estado de una tarjeta mantenido por el servidor central.
/// Base para cálculos de límites y para construir vistas más completas.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CentralCardData {
    pub company_id: usize,
    pub individual_limit_price: u64,
    pub current_spent: u64,
    pub soft_limit: u64,
    pub hard_limit: u64,
}

/// Estado central de una compañía: límites, gasto acumulado y sus tarjetas.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CentralCompanyData {
    pub global_limit_price: u64,
    pub current_global_spent: u64,
    pub cards_in_company: HashSet<usize>,
}

/// Recurso que puede ser bloqueado (lock) para operaciones administrativas exclusivas.
#[derive(Serialize, Deserialize, Clone, Debug, Hash, Eq, PartialEq)]
pub enum LockedResource {
    Company(usize),
    Card(usize),
}

/// Cache local mínima de una estación para validaciones rápidas sin ir al servidor.
/// Deriva de `FullCardData` y omite detalles globales que no necesita.
#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct StationCardCache {
    pub soft_limit_price: u64,
    pub hard_limit_price: u64,
    pub last_known_global_spent: u64,
}

/// Solicitud de lock en cola dentro del servidor central para un recurso.
/// Se almacena mientras el admin espera que el lock quede libre.
#[derive(Clone, Debug)]
pub struct LockRequest {
    pub admin_id: u32,
}

impl From<CentralCardData> for FullCardData {
    /// Construye una vista completa desde los datos centrales de una tarjeta.
    /// `company_global_limit_price` se deja en 0 si aún no se obtuvo esa información
    /// en este contexto de propagación.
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
    /// Reduce la vista completa a la cache mínima necesaria por una estación
    /// para aprobar/denegar ventas rápidamente.
    fn from(f: FullCardData) -> Self {
        StationCardCache {
            soft_limit_price: f.soft_limit_price,
            hard_limit_price: f.hard_limit_price,
            last_known_global_spent: f.last_known_global_spent,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_central_card_to_full_card() {
        let central = CentralCardData {
            company_id: 42,
            individual_limit_price: 1_000,
            current_spent: 250,
            soft_limit: 800,
            hard_limit: 1_200,
        };

        let full: FullCardData = central.clone().into();

        assert_eq!(full.company_id, central.company_id);
        assert_eq!(full.individual_limit_price, central.individual_limit_price);
        assert_eq!(full.company_global_limit_price, 0);
        assert_eq!(full.soft_limit_price, central.soft_limit);
        assert_eq!(full.hard_limit_price, central.hard_limit);
        assert_eq!(full.last_known_global_spent, central.current_spent);
    }

    #[test]
    fn converts_full_card_to_station_cache() {
        let full = FullCardData {
            company_id: 7,
            individual_limit_price: 2_000,
            company_global_limit_price: 10_000,
            soft_limit_price: 1_500,
            hard_limit_price: 2_500,
            last_known_global_spent: 900,
        };

        let cache: StationCardCache = full.clone().into();

        assert_eq!(cache.soft_limit_price, full.soft_limit_price);
        assert_eq!(cache.hard_limit_price, full.hard_limit_price);
        assert_eq!(cache.last_known_global_spent, full.last_known_global_spent);
    }
}
