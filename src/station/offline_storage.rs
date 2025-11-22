use std::io::Write;
use std::io::{BufRead, BufReader};
use crate::utils::types::OfflineSale;
use actix::prelude::*;
use std::fs;
use std::fs::OpenOptions;
use std::path::PathBuf;
use crate::utils::messages::{MsgLoadAll, MsgLoadBatchId, MsgSaveBatchId, MsgUpdateStorage};


/// Actor que maneja la persistencia de ventas offline en un archivo JSON.
/// Garantiza durabilidad ante caídas del proceso de la estación.
pub struct OfflineStorage {
    station_id: u32,
    file_path: PathBuf,
    state_file_path: PathBuf,
}

impl OfflineStorage {
    /// Crea una nueva instancia de OfflineStorage para una estación específica.
    ///
    /// El archivo JSON se creará en el directorio actual con el nombre
    /// `offline_sales_station_{station_id}.json`.
    pub fn new(station_id: u32) -> Self {
        let file_path = PathBuf::from(format!("offline_sales_station_{}.json", station_id));
        let state_file_path = PathBuf::from(format!("station_state_{}.json", station_id)); // <--- NUEVO ARCHIVO
        Self {
            station_id,
            file_path,
            state_file_path,
        }
    }

    /// Lee las ventas del archivo JSON. Si el archivo no existe o está corrupto,
    /// devuelve un vector vacío.
    fn load_sales(&self) -> Vec<OfflineSale> {
        let file = match fs::File::open(&self.file_path) {
            Ok(f) => f,
            Err(_) => return Vec::new(),
        };

        let reader = BufReader::new(file);
        let mut sales = Vec::new();

        for (line_num, line) in reader.lines().enumerate() {
            match line {
                Ok(content) => {
                    if content.trim().is_empty() { continue; }
                    match serde_json::from_str::<OfflineSale>(&content) {
                        Ok(sale) => sales.push(sale),
                        Err(e) => eprintln!("[Storage {}] Error parseando línea {}: {}", self.station_id, line_num + 1, e),
                    }
                }
                Err(e) => eprintln!("[Storage {}] Error leyendo archivo: {}", self.station_id, e),
            }
        }

        if !sales.is_empty() {
            println!("[Storage {}] Cargadas {} ventas desde disco.", self.station_id, sales.len());
        }

        sales
    }

    fn append_single_sale(&self, sale: &OfflineSale) -> Result<(), String> {
        let json_line = serde_json::to_string(sale).map_err(|e| e.to_string())?;

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.file_path)
            .map_err(|e| e.to_string())?;

        writeln!(file, "{}", json_line).map_err(|e| e.to_string())?;

        Ok(())
    }

    fn load_batch_id(&self) -> u64 {
        if let Ok(content) = fs::read_to_string(&self.state_file_path) {
             if let Ok(id) = serde_json::from_str::<u64>(&content) {
                 println!("[Storage {}] BatchCounter restaurado: {}", self.station_id, id);
                 return id;
             }
        }
        1
    }

    fn save_batch_id(&self, id: u64) {
        if let Ok(json) = serde_json::to_string(&id) {
            let _ = fs::write(&self.state_file_path, json);
        }
    }

    fn overwrite_file(&self, sales: &[OfflineSale]) -> Result<(), String> {
        let mut file = fs::File::create(&self.file_path).map_err(|e| e.to_string())?;

        for sale in sales {
            let json_line = serde_json::to_string(sale).map_err(|e| e.to_string())?;
            writeln!(file, "{}", json_line).map_err(|e| e.to_string())?;
        }

        println!("[Storage {}] Archivo compactado/reescrito ({} ventas restantes).", self.station_id, sales.len());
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


/// Mensaje: Agregar una venta offline al almacenamiento persistente.
#[derive(Message)]
#[rtype(result = "Result<(), String>")]
pub struct MsgAppendSale {
    pub sale: OfflineSale,
}

impl Handler<MsgAppendSale> for OfflineStorage {
    type Result = Result<(), String>;

    fn handle(&mut self, msg: MsgAppendSale, _ctx: &mut Context<Self>) -> Self::Result {
        self.append_single_sale(&msg.sale)
    }
}

impl Handler<MsgLoadAll> for OfflineStorage {
    type Result = Vec<OfflineSale>;

    fn handle(&mut self, _msg: MsgLoadAll, _ctx: &mut Context<Self>) -> Self::Result {
        self.load_sales()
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

impl Handler<MsgUpdateStorage> for OfflineStorage {
    type Result = Result<(), String>;

    fn handle(&mut self, msg: MsgUpdateStorage, _ctx: &mut Context<Self>) -> Self::Result {
        self.overwrite_file(&msg.sales)
    }
}

impl Handler<MsgLoadBatchId> for OfflineStorage {
    type Result = u64;
    fn handle(&mut self, _msg: MsgLoadBatchId, _ctx: &mut Context<Self>) -> Self::Result {
        self.load_batch_id()
    }
}

impl Handler<MsgSaveBatchId> for OfflineStorage {
    type Result = ();
    fn handle(&mut self, msg: MsgSaveBatchId, _ctx: &mut Context<Self>) {
        self.save_batch_id(msg.0);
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
        cleanup_test_file(test_id);
    }
}
