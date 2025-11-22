use std::env;
use std::fs;
use empresa::empresa::*;

#[actix_rt::main]
async fn main() {
    println!("Iniciando empresa...");

    let args: Vec<String> = env::args().collect();
    let path = args.get(2).map(|s| s.as_str()).unwrap_or("empresa.json");

    match fs::read_to_string(path) {
        Ok(json) => match Empresa::start_from_json(&json) {
            Ok(addr) => {
                // Enviamos el mensaje para imprimir estado
                addr.do_send(ConsultarSaldoEmpresa);
                // mantener app viva hasta Ctrl+C para poder recibir TCP
                println!("Empresa iniciada. Presiona Ctrl+C para salir.");
                tokio::signal::ctrl_c().await.expect("failed to listen for ctrl_c");
                println!("Empresa finalizando.");
            }
            Err(e) => eprintln!("Error parseando JSON: {}", e),
        },
        Err(e) => eprintln!("Error leyendo {}: {}", path, e),
    }
}