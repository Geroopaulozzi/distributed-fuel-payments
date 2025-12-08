use actix::prelude::*;
use serde::Deserialize;
use std::fs;

use ypf_shard::shard::{PeerInfo, Role, Shard, ShardId, RegionName};

#[derive(Deserialize, Clone)]
struct ShardConfig {
    id: ShardId,
    addr: String,
    estaciones: Vec<String>,
    cluster_id: RegionName,  // "NORTE", "SUR", etc.
}

#[derive(Deserialize)]
struct ClusterConfig {
    admin_addr: String,
    shards: Vec<ShardConfig>,
}

#[actix_rt::main]
async fn main() {
    // ID del shard por argumento
    let args: Vec<String> = std::env::args().collect();
    let my_id: ShardId = args
        .get(1)
        .expect("Uso: shard <ID>")
        .parse()
        .expect("ID debe ser un número");

    // Leer config
    let config_str =
        fs::read_to_string("cluster_config.json").expect("No se pudo leer cluster_config.json");
    let config: ClusterConfig =
        serde_json::from_str(&config_str).expect("cluster_config.json inválido");

    // Mi propia entrada
    let my_info = config
        .shards
        .iter()
        .find(|s| s.id == my_id)
        .unwrap_or_else(|| panic!("No hay entrada para id={my_id} en config"));

    // Ojo: clone porque my_info es &ShardConfig
    let my_cluster_id: RegionName = my_info.cluster_id.clone();

    // Peers de MI cluster (master + réplicas de mi región)
    let peers_grupo: Vec<PeerInfo> = config
        .shards
        .iter()
        .filter(|s| s.id != my_id && s.cluster_id == my_cluster_id)
        .map(|s| PeerInfo {
            id: s.id,
            addr: s.addr.clone(),
        })
        .collect();

    // "Masters globales": shards de OTRAS regiones (otros clusters)
    // Los usamos como destinos para GLOBAL_MASTER
    let masters_global: Vec<PeerInfo> = config
        .shards
        .iter()
        .filter(|s| s.cluster_id != my_cluster_id)
        .map(|s| PeerInfo {
            id: s.id,
            addr: s.addr.clone(),
        })
        .collect();

    println!(
        "[main] Iniciando Shard {} en {} (cluster_id={}, rol inicial = Replica)...",
        my_id, my_info.addr, my_cluster_id
    );

    let _addr = Shard::new(
        my_id,
        my_cluster_id.clone(),         // RegionName = String
        Role::Replica,
        my_info.addr.clone(),
        peers_grupo,
        my_info.estaciones.clone(),
        masters_global,
        Some(config.admin_addr.clone()),
    )
        .start();

    println!("[main] Shard levantado. Ctrl+C para salir (solo este nodo).");
    tokio::signal::ctrl_c().await.unwrap();
    println!("[main] Shard apagado.");
}
