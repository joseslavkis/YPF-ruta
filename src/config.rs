use serde::Deserialize;
use std::collections::HashMap;
use std::fs;
use std::net::Ipv4Addr;
use std::path::Path;

#[derive(Deserialize, Debug, Clone)]
pub struct ProcesoInfo {
    pub id: usize,
    pub role: String,
    pub ip: Ipv4Addr,
    pub port: u16,
}

pub fn load_config<P: AsRef<Path>>(
    path: P,
) -> Result<HashMap<usize, ProcesoInfo>, Box<dyn std::error::Error>> {
    let data = fs::read_to_string(path)?;
    let procesos: Vec<ProcesoInfo> = serde_json::from_str(&data)?;
    Ok(procesos.into_iter().map(|p| (p.id, p)).collect())
}
