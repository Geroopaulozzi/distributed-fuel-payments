use actix::prelude::*;
use ypf_shard::shard::*;
use std::time::Duration;

#[actix_rt::main]
async fn main() {
    // Hardcodeamos rol Master por ahora -> más adelante implementamos bully
    let shard_addr = Shard::new(Role::Master).start();

    // Simular actualizaciones desde una estación
    let resp = shard_addr.send(UpdateSpending {
        empresa_id: "empresa_1".into(),
        tarjeta_id: "tarjeta_a".into(),
        monto: 1000,
    }).await;

    if let Ok(r) = resp {
        println!("[Main] Update respuesta: ok={} empresa_total={} tarjeta_total={}",
            r.ok, r.empresa_total, r.tarjeta_total);
    }

    // Otra carga
    let _ = shard_addr.send(UpdateSpending {
        empresa_id: "empresa_1".into(),
        tarjeta_id: "tarjeta_b".into(),
        monto: 2000,
    }).await;

    // Consultar desde la empresa
    let q = shard_addr.send(QueryEmpresa { empresa_id: "empresa_1".into() }).await;
    if let Ok(query_resp) = q {
        println!("[Main] Query empresa total={} saldos={:?}", query_resp.empresa_total, query_resp.saldos_tarjetas);
    }

    // Dar tiempo a ver prints si se ejecuta como binario
    actix_rt::time::sleep(Duration::from_millis(200)).await;
    System::current().stop();
}