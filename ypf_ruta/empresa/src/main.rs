use actix::prelude::*;
use empresa::empresa::Empresa;
use std::env;
use std::fs;

#[actix_rt::main]
async fn main() {
    println!("Iniciando empresa...");

    let args: Vec<String> = env::args().collect();
    let path = args.get(1).map(|s| s.as_str()).unwrap_or("empresa.json");

    // Leer archivo JSON
    let json = match fs::read_to_string(path) {
        Ok(j) => j,
        Err(e) => {
            eprintln!("Error leyendo {path}: {e}");
            return;
        }
    };

    let empresa = match Empresa::start_from_json(&json, path) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("Error parseando JSON: {e}");
            return;
        }
    };

    let _addr = empresa.start();

    println!("Empresa iniciada. Puedes escribir comandos en la terminal.");
    println!("Presiona Ctrl+C para salir.");

    tokio::signal::ctrl_c()
        .await
        .expect("failed to listen for ctrl_c");
    println!("finalizando.");
}
