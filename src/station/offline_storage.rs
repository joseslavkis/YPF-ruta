use crate::utils::types::OfflineSale;
use actix::prelude::*;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;

/// Estructura que contiene todas las ventas offline pendientes de sincronización.
#[derive(Serialize, Deserialize, Default)]
struct OfflineSalesData {
    sales: Vec<OfflineSale>,
}

/// Actor que maneja la persistencia de ventas offline en un archivo JSON.
/// Garantiza durabilidad ante caídas del proceso de la estación.
pub struct OfflineStorage {
    station_id: u32,
    file_path: PathBuf,
}

impl OfflineStorage {
    /// Crea una nueva instancia de OfflineStorage para una estación específica.
    ///
    /// El archivo JSON se creará en el directorio actual con el nombre
    /// `offline_sales_station_{station_id}.json`.
    pub fn new(station_id: u32) -> Self {
        let file_path = PathBuf::from(format!("offline_sales_station_{}.json", station_id));
        Self {
            station_id,
            file_path,
        }
    }

    /// Lee las ventas del archivo JSON. Si el archivo no existe o está corrupto,
    /// devuelve un vector vacío.
    fn load_sales(&self) -> Vec<OfflineSale> {
        match fs::read_to_string(&self.file_path) {
            Ok(content) => match serde_json::from_str::<OfflineSalesData>(&content) {
                Ok(data) => {
                    println!(
                        "[Storage Estación {}]: Cargadas {} ventas desde {}",
                        self.station_id,
                        data.sales.len(),
                        self.file_path.display()
                    );
                    data.sales
                }
                Err(e) => {
                    eprintln!(
                        "[Storage Estación {}]: Error al parsear JSON ({}), inicializando vacío",
                        self.station_id, e
                    );
                    Vec::new()
                }
            },
            Err(_) => {
                // Archivo no existe, es normal en primera ejecución
                Vec::new()
            }
        }
    }

    /// Guarda las ventas en el archivo JSON, sobrescribiendo el contenido anterior.
    fn save_sales(&self, sales: &[OfflineSale]) -> Result<(), String> {
        let data = OfflineSalesData {
            sales: sales.to_vec(),
        };
        let json_content =
            serde_json::to_string_pretty(&data).map_err(|e| format!("Serialización: {}", e))?;

        fs::write(&self.file_path, json_content)
            .map_err(|e| format!("Escritura en {}: {}", self.file_path.display(), e))?;

        println!(
            "[Storage Estación {}]: Guardadas {} ventas en {}",
            self.station_id,
            sales.len(),
            self.file_path.display()
        );
        Ok(())
    }
}

impl Actor for OfflineStorage {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!(
            "[Storage Estación {}]: Actor iniciado. Archivo: {}",
            self.station_id,
            self.file_path.display()
        );
    }
}

// ========== Mensajes ==========

/// Mensaje: Agregar una venta offline al almacenamiento persistente.
#[derive(Message)]
#[rtype(result = "Result<(), String>")]
pub struct MsgAppendSale {
    pub sale: OfflineSale,
}

impl Handler<MsgAppendSale> for OfflineStorage {
    type Result = Result<(), String>;

    fn handle(&mut self, msg: MsgAppendSale, _ctx: &mut Context<Self>) -> Self::Result {
        let mut sales = self.load_sales();
        sales.push(msg.sale);
        self.save_sales(&sales)?;
        Ok(())
    }
}

/// Mensaje: Obtener todas las ventas offline y limpiar el almacenamiento.
#[derive(Message)]
#[rtype(result = "Vec<OfflineSale>")]
pub struct MsgGetAllAndClear;

impl Handler<MsgGetAllAndClear> for OfflineStorage {
    type Result = Vec<OfflineSale>;

    fn handle(&mut self, _msg: MsgGetAllAndClear, _ctx: &mut Context<Self>) -> Self::Result {
        let sales = self.load_sales();
        if !sales.is_empty() {
            println!(
                "[Storage Estación {}]: Recuperando {} ventas y limpiando archivo",
                self.station_id,
                sales.len()
            );
            // Limpiar archivo
            if let Err(e) = self.save_sales(&[]) {
                eprintln!(
                    "[Storage Estación {}]: Error al limpiar archivo: {}",
                    self.station_id, e
                );
            }
        }
        sales
    }
}

/// Mensaje: Verificar si hay ventas pendientes sin leer.
#[derive(Message)]
#[rtype(result = "bool")]
pub struct MsgIsEmpty;

impl Handler<MsgIsEmpty> for OfflineStorage {
    type Result = bool;

    fn handle(&mut self, _msg: MsgIsEmpty, _ctx: &mut Context<Self>) -> Self::Result {
        let sales = self.load_sales();
        sales.is_empty()
    }
}

/// Mensaje: Limpiar todas las ventas (usado tras confirmación de sincronización).
#[derive(Message)]
#[rtype(result = "Result<(), String>")]
pub struct MsgClearAll;

impl Handler<MsgClearAll> for OfflineStorage {
    type Result = Result<(), String>;

    fn handle(&mut self, _msg: MsgClearAll, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Storage Estación {}]: Limpiando todas las ventas del storage",
            self.station_id
        );
        self.save_sales(&[])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_rt::test as actix_test;
    use std::fs;

    fn cleanup_test_file(station_id: u32) {
        let path = PathBuf::from(format!("offline_sales_station_{}.json", station_id));
        let _ = fs::remove_file(path);
    }

    #[actix_test]
    async fn append_and_retrieve_sales() {
        let test_id = 9999;
        cleanup_test_file(test_id);

        let storage = OfflineStorage::new(test_id).start();

        let sale1 = OfflineSale {
            card_id: 100,
            price_amount: 500,
            timestamp: 123456,
            approval_reason: "Test".to_string(),
        };

        let sale2 = OfflineSale {
            card_id: 200,
            price_amount: 1000,
            timestamp: 123457,
            approval_reason: "Test2".to_string(),
        };

        // Agregar ventas
        storage
            .send(MsgAppendSale {
                sale: sale1.clone(),
            })
            .await
            .unwrap()
            .unwrap();

        storage
            .send(MsgAppendSale {
                sale: sale2.clone(),
            })
            .await
            .unwrap()
            .unwrap();

        // Verificar que no está vacío
        let is_empty = storage.send(MsgIsEmpty).await.unwrap();
        assert!(!is_empty);

        // Recuperar y limpiar
        let sales = storage.send(MsgGetAllAndClear).await.unwrap();
        assert_eq!(sales.len(), 2);
        assert_eq!(sales[0].card_id, 100);
        assert_eq!(sales[1].card_id, 200);

        // Verificar que ahora está vacío
        let is_empty_after = storage.send(MsgIsEmpty).await.unwrap();
        assert!(is_empty_after);

        cleanup_test_file(test_id);
    }

    #[actix_test]
    async fn persistence_survives_restart() {
        let test_id = 9998;
        cleanup_test_file(test_id);

        // Primera instancia: agregar venta
        {
            let storage = OfflineStorage::new(test_id).start();
            let sale = OfflineSale {
                card_id: 300,
                price_amount: 750,
                timestamp: 999999,
                approval_reason: "Persist".to_string(),
            };
            storage.send(MsgAppendSale { sale }).await.unwrap().unwrap();
        }

        // Segunda instancia: verificar que la venta persiste
        {
            let storage2 = OfflineStorage::new(test_id).start();
            let sales = storage2.send(MsgGetAllAndClear).await.unwrap();
            assert_eq!(sales.len(), 1);
            assert_eq!(sales[0].card_id, 300);
        }

        cleanup_test_file(test_id);
    }
}
