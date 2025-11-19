use crate::config;
use crate::config::ProcesoInfo;
use std::collections::HashMap;
use std::env;

/// Carga el archivo `mapa.json` del directorio actual y devuelve el mapa de procesos.
/// 
/// Si el archivo no existe o el JSON es inválido, escribe un mensaje en `stderr` y termina el
/// proceso con `std::process::exit(1)`.
/// 
/// Retorna: `HashMap<usize, ProcesoInfo>` indexado por `id`, que describe los procesos del sistema.
pub fn extract_config_map() -> HashMap<usize, ProcesoInfo> {
    let config_map = match config::load_config("mapa.json") {
        Ok(map) => map,
        Err(e) => {
            eprintln!("[Error]: No se pudo cargar mapa.json: {}", e);
            std::process::exit(1);
        }
    };
    config_map
}

/// Obtiene el identificador (`u32`) del proceso desde los argumentos de la CLI (Interfaz de Línea de Comandos).
/// 
/// Se espera que `args[1]` sea el id. Si no está presente o no es numérico, escribe un mensaje de
/// uso que incluye `entity_type` y termina el proceso con `std::process::exit(1)`.
/// 
/// Argumentos:
/// - `entity_type`: texto descriptivo usado únicamente en el mensaje de ayuda.
/// 
/// Retorna: el identificador (`u32`) parseado desde los argumentos de la línea de comandos.
pub fn extract_id(entity_type: String) -> u32 {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Uso: cargo run --bin {entity_type} <server_id>");
        std::process::exit(1);
    }

    let server_id: u32 = match args[1].parse() {
        Ok(id) => id,
        Err(_) => {
            eprintln!("Error: El ID '{}' no es un número válido", args[1]);
            std::process::exit(1);
        }
    };
    server_id
}
