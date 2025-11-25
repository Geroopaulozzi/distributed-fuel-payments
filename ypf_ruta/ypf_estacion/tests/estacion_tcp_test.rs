use actix::prelude::*;
use ypf_estacion::estacion::{Estacion, EstacionId};
use ypf_tcp::TcpLine;
use std::time::Duration;

/// Test de integración: enviar un TcpLine "NUEVO_VEHICULO" y ver que no crashea.
#[actix_rt::test]
async fn tcp_line_dispara_nuevo_vehiculo_sin_crashear() {
    // Creamos la estación como actor
    let estacion = Estacion::new(1 as EstacionId, 1_000);
    let estacion_addr = estacion.start();

    // Simulamos que el listener recibió una línea TCP
    estacion_addr.do_send(TcpLine("NUEVO_VEHICULO 0 123 500".to_string()));

    // Esperamos un toque para que se procese
    actix_rt::time::sleep(Duration::from_millis(200)).await;

    assert!(estacion_addr.connected());
}

/// Test: comandos TCP desconocidos no tiran el actor
#[actix_rt::test]
async fn tcp_line_comando_desconocido_no_rompe_actor() {
    let estacion = Estacion::new(2, 1_000);
    let estacion_addr = estacion.start();

    estacion_addr.do_send(TcpLine("COMANDO_RARO 1 2 3".to_string()));

    actix_rt::time::sleep(Duration::from_millis(100)).await;

    assert!(estacion_addr.connected());
}
