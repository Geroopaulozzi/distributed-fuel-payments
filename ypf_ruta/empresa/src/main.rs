use std::env;
use std::fs;
use std::time::Duration;

use actix::prelude::*;

use empresa::empresa::*;

#[actix_rt::main]
async fn main() {
    println!("Iniciando empresa...");

    let args: Vec<String> = env::args().collect();
    let path = args.get(1).map(|s| s.as_str()).unwrap_or("empresa.json");

    match fs::read_to_string(path) {
        Ok(json) => match Empresa::start_from_json(&json) {
            Ok(addr) => {
                // Enviamos el mensaje para imprimir estado
                addr.do_send(ConsultarSaldoEmpresa);
                // Esperamos un poco para que el actor procese el mensaje antes de terminar
                actix_rt::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => eprintln!("Error parseando JSON: {}", e),
        },
        Err(e) => eprintln!("Error leyendo {}: {}", path, e),
    }
}
