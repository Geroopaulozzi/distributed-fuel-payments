use actix_rt;
use actix::prelude::*;
use std::time::Duration;
use ypf_shard::shard::{Shard, Role};

#[actix_rt::main]
async fn main() -> std::io::Result<()> {
    // iniciar actor shard
    let _addr = Shard::new(Role::Master).start();

    println!("[Main] Shard iniciado. Presiona Ctrl+C para salir.");

    // esperar Ctrl+C para terminar limpiamente
    tokio::signal::ctrl_c().await.expect("failed to listen for ctrl_c");
    println!("[Main] Ctrl+C recibido. Saliendo.");

    // opcional: esperar un poco para permitir limpieza
    tokio::time::sleep(Duration::from_millis(200)).await;
    Ok(())
}