use actix::prelude::*;
use ypf_estacion::estacion::{Estacion, NuevoVehiculo};

#[actix_rt::main]
async fn main() {
    println!("Iniciando sistema de Estación YPF Ruta...");

    let estacion = Estacion::new(1, 1000).start();

    // Simulamos llegada de vehículos
    estacion.do_send(NuevoVehiculo {
        surtidor_id: 0,
        tarjeta_id: 1001,
        monto: 50,
    });

    estacion.do_send(NuevoVehiculo {
        surtidor_id: 1,
        tarjeta_id: 1002,
        monto: 80,
    });

    actix_rt::time::sleep(std::time::Duration::from_secs(10)).await;
    println!("Finalizado.");
}
