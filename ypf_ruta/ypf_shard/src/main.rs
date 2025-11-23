use actix::prelude::*;
use ypf_shard::shard::{Shard, Role};

#[actix_rt::main]
async fn main() {
    println!("[main] Iniciando Shard Master...");

    // Inicializa el shard desde disco automáticamente
    let _addr = Shard::new(Role::Master).start();

    println!("[main] Shard levantado. Ctrl+C para salir.");
    tokio::signal::ctrl_c().await.unwrap();
    println!("[main] Shard apagado.");
}
