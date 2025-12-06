use actix::prelude::*;
use serde::Deserialize;
use std::fs;

use ypf_shard::shard::{PeerInfo, Role, Shard, ShardId};

#[derive(Deserialize, Clone)]
struct ShardConfig {
    id: ShardId,
    addr: String,
    estaciones: Vec<String>,
}

#[derive(Deserialize)]
struct ClusterConfig {
    shards: Vec<ShardConfig>,
}

#[actix_rt::main]
async fn main() {
    // ID por argumento
    let args: Vec<String> = std::env::args().collect();
    let my_id: ShardId = args
        .get(1)
        .expect("Uso: shard <ID>")
        .parse()
        .expect("ID debe ser un número");

    // Config desde archivo
    let config_str =
        fs::read_to_string("cluster_config.json").expect("No se pudo leer cluster_config.json");
    let config: ClusterConfig =
        serde_json::from_str(&config_str).expect("cluster_config.json inválido");

    let my_info = config
        .shards
        .iter()
        .find(|s| s.id == my_id)
        .unwrap_or_else(|| panic!("No hay entrada para id={my_id} en config"));

    let peers: Vec<PeerInfo> = config
        .shards
        .iter()
        .filter(|s| s.id != my_id)
        .map(|s| PeerInfo {
            id: s.id,
            addr: s.addr.clone(),
        })
        .collect();

    println!(
        "[main] Iniciando Shard {} en {} (rol inicial = Replica)...",
        my_id, my_info.addr
    );

    let _addr = Shard::new(my_id, Role::Replica, my_info.addr.clone(), peers,my_info.estaciones.clone()).start();

    println!("[main] Shard levantado. Ctrl+C para salir (solo este nodo).");
    tokio::signal::ctrl_c().await.unwrap();
    println!("[main] Shard apagado.");
}
