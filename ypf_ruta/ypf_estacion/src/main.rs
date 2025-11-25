use actix::prelude::*;
use ypf_estacion::estacion::Estacion;

#[actix_rt::main]
async fn main() {
    println!("Iniciando sistema de Estación YPF Ruta...");

    // Leer id de estación desde argumento de línea de comandos (primer argumento).
    // Uso: `cargo run -- <id>` o ejecutar binario con el id como primer arg.
    let args: Vec<String> = std::env::args().collect();
    let id: u64 = args.get(1).and_then(|s| s.parse::<u64>().ok()).unwrap_or(1);

    let _estacion = Estacion::new(id, 1000).start();

    // mantener proceso vivo hasta Ctrl+C
    println!("Estación lista. Presiona Ctrl+C para salir.");
    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for ctrl_c");
    println!("Estación finalizando.");
}
