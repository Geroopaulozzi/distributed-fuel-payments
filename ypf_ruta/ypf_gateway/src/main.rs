use actix::prelude::*;
use ypf_gateway::gateway_mock::Gateway;

#[actix_rt::main]
async fn main() {
    println!("Iniciando Gateway central YPF Ruta...");
    let _gateway = Gateway.start();

    // Mantener vivo el sistema para recibir mensajes
    loop {
        actix_rt::time::sleep(std::time::Duration::from_secs(60)).await;
    }
}
