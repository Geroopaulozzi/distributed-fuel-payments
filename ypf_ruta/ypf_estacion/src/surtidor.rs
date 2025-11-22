use actix::prelude::*;
use std::time::Duration;


pub type SurtidorId = u64;
pub type TarjetaId = u64;

#[derive(Clone, Debug)]
pub struct Venta {
    pub tarjeta_id: TarjetaId,
    pub surtidor_id: SurtidorId,
    pub monto: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct NuevoVehiculo {
    pub surtidor_id: SurtidorId,
    pub tarjeta_id: TarjetaId,
    pub monto: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct AutoEnCola {
    pub surtidor_id: SurtidorId,
    pub tarjeta_id: TarjetaId,
    pub monto: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct VentaAutorizada {
    pub surtidor_id: SurtidorId,
    pub tarjeta_id: TarjetaId,
    pub monto: u64,
    pub autorizada: bool,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CargaCompleta {
    pub surtidor_id: SurtidorId,
    pub venta: Venta,
}

// ===============================
//           SURTIDOR
// ===============================

pub struct Surtidor {
    pub id: SurtidorId,
    pub cola_espera: Vec<TarjetaId>,
    pub cola_terminados: Vec<Venta>,
    pub ocupado: bool,
    pub estacion: Addr<crate::estacion::Estacion>,
}

impl Surtidor {
    pub fn new(id: SurtidorId, estacion: Addr<crate::estacion::Estacion>) -> Self {
        Self {
            id,
            cola_espera: Vec::new(),
            cola_terminados: Vec::new(),
            ocupado: false,
            estacion,
        }
    }
}

impl Actor for Surtidor {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Surtidor {}] iniciado y listo para operar.", self.id);
    }
}

// ===============================
//           HANDLERS
// ===============================

impl Handler<NuevoVehiculo> for Surtidor {
    type Result = ();

    fn handle(&mut self, msg: NuevoVehiculo, _ctx: &mut Context<Self>) {
        println!(
            "[Surtidor {}] Llega vehículo con tarjeta {} (monto {}).",
            self.id, msg.tarjeta_id, msg.monto
        );
        self.cola_espera.push(msg.tarjeta_id);
        self.estacion.do_send(AutoEnCola {
            surtidor_id: self.id,
            tarjeta_id: msg.tarjeta_id,
            monto: msg.monto,
        });
    }
}

impl Handler<VentaAutorizada> for Surtidor {
    type Result = ();

    fn handle(&mut self, msg: VentaAutorizada, ctx: &mut Context<Self>) {
        if !msg.autorizada {
            println!("[Surtidor {}] Carga denegada para tarjeta {}.", self.id, msg.tarjeta_id);
            return;
        }

        if self.ocupado {
            println!("[Surtidor {}] Ocupado, encolando siguiente carga.", self.id);
            self.cola_espera.push(msg.tarjeta_id);
            return;
        }

        self.ocupado = true;
        let venta = Venta {
            tarjeta_id: msg.tarjeta_id,
            surtidor_id: self.id,
            monto: msg.monto,
        };

        println!("[Surtidor {}] Iniciando carga para tarjeta {}...", self.id, msg.tarjeta_id);

        let estacion = self.estacion.clone();
        let venta_a_enviar = venta.clone();

        ctx.run_later(Duration::from_secs(2), move |_act, _ctx| {
            estacion.do_send(CargaCompleta {
                surtidor_id: msg.surtidor_id,
                venta: venta_a_enviar,
            });
        });

        self.cola_terminados.push(venta);
        println!(
            "[Surtidor {}] Historial de cargas cerradas: {}",
            self.id,
            self.cola_terminados.len()
        );

        self.ocupado = false;
    }
}
