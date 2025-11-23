use actix_rt;
use actix::prelude::*;
use std::time::Duration;
use std::fs;
use ypf_shard::shard::{Shard, Role};

#[actix_rt::main]
async fn main() -> std::io::Result<()> {
    // read optional JSON filename from argv[1], default "shard.json"
    let args: Vec<String> = std::env::args().collect();
    let path = args.get(2).map(|s| s.as_str()).unwrap_or("shard_state.json");

    let shard = match fs::read_to_string(path) {
        Ok(content) => match Shard::from_json(Role::Master, &content) {
            Ok(s) => {
                println!("[Main] Shard inicializado desde {}", path);
                s
            }
            Err(e) => {
                eprintln!("[Main] Error parseando {}: {}. Iniciando shard vacío.", path, e);
                Shard::new(Role::Master)
            }
        },
        Err(_) => {
            println!("[Main] No se encontró {}. Iniciando shard vacío.", path);
            Shard::new(Role::Master)
        }
    };

    let _addr = shard.start();

    println!("[Main] Shard iniciado. Presiona Ctrl+C para salir.");

    // esperar Ctrl+C para terminar limpiamente
    tokio::signal::ctrl_c().await.expect("failed to listen for ctrl_c");
    println!("[Main] Ctrl+C recibido. Saliendo.");

    Ok(())
}