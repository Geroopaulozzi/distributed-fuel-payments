use actix::prelude::*;
use ypf_estacion::estacion::Estacion;

#[actix_rt::main]
async fn main() {
    println!("Iniciando sistema de Estación YPF Ruta...");

    let _estacion = Estacion::new(1, 1000).start();

    // mantener proceso vivo hasta Ctrl+C
    println!("Estación lista. Presiona Ctrl+C para salir.");
    tokio::signal::ctrl_c().await.expect("failed to listen for ctrl_c");
    println!("Estación finalizando.");
}