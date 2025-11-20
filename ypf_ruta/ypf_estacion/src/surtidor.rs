use actix::prelude::*;
use std::collections::VecDeque;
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

    // Cola FIFO de cargas pendientes
    pub cola_espera: VecDeque<(TarjetaId, u64)>,

    // Historial de cargas exitosas
    pub cola_terminados: Vec<Venta>,

    // Indica si el surtidor está en uso
    pub ocupado: bool,

    // Dirección del actor Estación
    pub estacion: Addr<crate::estacion::Estacion>,
}

impl Surtidor {
    pub fn new(id: SurtidorId, estacion: Addr<crate::estacion::Estacion>) -> Self {
        Self {
            id,
            cola_espera: VecDeque::new(),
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
            println!(
                "[Surtidor {}] Carga DENEGADA para tarjeta {}.",
                self.id, msg.tarjeta_id
            );
            return;
        }

        // Si está ocupado, encolar para más tarde
        if self.ocupado {
            println!(
                "[Surtidor {}] Ocupado → encolando tarjeta {}.",
                self.id, msg.tarjeta_id
            );

            self.cola_espera.push_back((msg.tarjeta_id, msg.monto));
            return;
        }

        // Iniciar carga real
        self.iniciar_carga(msg.tarjeta_id, msg.monto, ctx);
    }
}

impl Surtidor {
    fn iniciar_carga(&mut self, tarjeta_id: TarjetaId, monto: u64, ctx: &mut Context<Self>) {
        self.ocupado = true;

        let venta = Venta {
            tarjeta_id,
            surtidor_id: self.id,
            monto,
        };

        println!(
            "[Surtidor {}] Iniciando carga para tarjeta {}...",
            self.id, tarjeta_id
        );

        let estacion = self.estacion.clone();
        let this = ctx.address();
        let venta_clone = venta.clone();

        // Simulación de carga: 2 segundos
        ctx.run_later(Duration::from_secs(2), move |act, _ctx| {
            // Notificar carga completa a la estación
            estacion.do_send(CargaCompleta {
                surtidor_id: act.id,
                venta: venta_clone.clone(),
            });

            // Registrar en historial
            act.cola_terminados.push(venta_clone);

            println!(
                "[Surtidor {}] Carga finalizada. Total completadas: {}",
                act.id,
                act.cola_terminados.len()
            );

            // Liberar surtidor
            act.ocupado = false;

            // Procesar siguiente en cola (si lo hay)
            if let Some((next_tarjeta, next_monto)) = act.cola_espera.pop_front() {
                println!(
                    "[Surtidor {}] Procesando siguiente tarjeta {} en la cola.",
                    act.id, next_tarjeta
                );

                this.do_send(VentaAutorizada {
                    surtidor_id: act.id,
                    tarjeta_id: next_tarjeta,
                    monto: next_monto,
                    autorizada: true, // ya fue autorizada antes
                });
            }
        });
    }
}
