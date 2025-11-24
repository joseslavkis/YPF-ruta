use serde::Deserialize;
use std::collections::HashMap;
use std::fs;
use std::net::Ipv4Addr;
use std::path::Path;

/// Representa la configuración de un proceso (entrada de `mapa.json`).
///
/// Cada proceso tiene un identificador, un rol funcional dentro del sistema,
/// y los datos de red necesarios para conectarse.
#[derive(Deserialize, Debug, Clone)]
pub struct ProcesoInfo {
    pub id: usize,
    pub role: String,
    pub ip: Ipv4Addr,
    pub port: u16,
}

/// Lee un archivo JSON con la lista de procesos y devuelve un mapa indexado por `id`.
///
/// El archivo debe contener un arreglo de objetos compatibles con `ProcesoInfo`.
/// Internamente, se parsea el contenido y se transforma a `HashMap<id, ProcesoInfo>`.
///
/// Parámetros:
/// - `path`: ruta del archivo JSON (e.g. `mapa.json`).
///
/// Retorna:
/// - `Ok(HashMap<usize, ProcesoInfo>)` si la lectura y el parseo fueron correctos.
/// - `Err(...)` si falla la lectura del archivo o el parseo del JSON.
pub fn load_config<P: AsRef<Path>>(
    path: P,
) -> Result<HashMap<usize, ProcesoInfo>, Box<dyn std::error::Error>> {
    let data = fs::read_to_string(path)?;
    let procesos: Vec<ProcesoInfo> = serde_json::from_str(&data)?;
    Ok(procesos.into_iter().map(|p| (p.id, p)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    /// Prueba que la función `load_config` carga correctamente un archivo JSON válido.
    fn load_config_success() {
        let tmp_dir = std::env::temp_dir();
        let file_path = tmp_dir.join("config_test_success.json");
        let json = r#"[
            {"id":1,"role":"station","ip":"127.0.0.1","port":8001},
            {"id":2,"role":"regional","ip":"127.0.0.1","port":8002}
        ]"#;
        {
            let mut f = std::fs::File::create(&file_path).expect("create file");
            f.write_all(json.as_bytes()).expect("write file");
        }

        let map = load_config(&file_path).expect("should load");
        assert_eq!(map.len(), 2);
        assert_eq!(map.get(&1).unwrap().role, "station");
        assert_eq!(map.get(&2).unwrap().port, 8002);

        // limpiar
        let _ = std::fs::remove_file(&file_path);
    }

    #[test]
    /// Prueba que la función `load_config` falla al intentar cargar un archivo JSON inválido.
    fn load_config_invalid_json_fails() {
        let tmp_dir = std::env::temp_dir();
        let file_path = tmp_dir.join("config_test_invalid.json");
        let json = "{ invalid json ]";
        {
            let mut f = std::fs::File::create(&file_path).expect("create file");
            f.write_all(json.as_bytes()).expect("write file");
        }

        let res = load_config(&file_path);
        assert!(res.is_err());

        let _ = std::fs::remove_file(&file_path);
    }
}
