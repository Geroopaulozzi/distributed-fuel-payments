use actix::prelude::*;

pub type EstacionId = u64;
pub type SurtidorId = u64;
pub type TarjetaId = u64;

#[derive(Clone, Debug)]
pub struct Venta {
    pub tarjeta_id: TarjetaId,
    pub surtidor_id: SurtidorId,
    pub monto: u64,
}

#[derive(Message, Clone)]
#[rtype(result = "()")]
pub struct VentaOnline {
    pub venta: Venta,
}

#[derive(Message, Clone)]
#[rtype(result = "()")]
pub struct VentaOfflineBatch {
    pub estacion_id: EstacionId,
    pub ventas: Vec<Venta>,
}

pub struct Gateway;

impl Actor for Gateway {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Gateway] Iniciado y esperando ventas...");
    }
}

impl Handler<VentaOnline> for Gateway {
    type Result = ();

    fn handle(&mut self, msg: VentaOnline, _ctx: &mut Context<Self>) {
        println!(
            "[Gateway] VentaOnline recibida → tarjeta {} | monto {} | surtidor {}",
            msg.venta.tarjeta_id, msg.venta.monto, msg.venta.surtidor_id
        );
    }
}

impl Handler<VentaOfflineBatch> for Gateway {
    type Result = ();

    fn handle(&mut self, msg: VentaOfflineBatch, _ctx: &mut Context<Self>) {
        println!(
            "[Gateway] VentaOfflineBatch desde estación {} → {} ventas.",
            msg.estacion_id,
            msg.ventas.len()
        );
        for v in &msg.ventas {
            println!(
                "   ↳ Tarjeta {} | Surtidor {} | Monto {}",
                v.tarjeta_id, v.surtidor_id, v.monto
            );
        }
    }
}
