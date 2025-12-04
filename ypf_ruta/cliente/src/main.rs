use actix::prelude::*;
use std::env;
use cliente::cliente::Cliente;

#[actix_rt::main]
async fn main() {
    println!("Iniciando cliente...");

    let args: Vec<String> = env::args().collect();
    let path = args.get(1).map(|s| s.as_str()).unwrap_or("cliente.json");

    let cliente = match Cliente::start_from_json(path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Error leyendo o parseando {path}: {e}");
            return;
        }
    };

    let _addr = cliente.start();

    println!("Cliente iniciado. Puedes escribir comandos en la terminal.");
    println!("Presiona Ctrl+C para salir.");

    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for ctrl_c");
    println!("Finalizando.");
}
