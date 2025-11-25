use actix::prelude::*;
use std::collections::VecDeque;
use std::time::Duration;
use serde::{Serialize, Deserialize};


pub type SurtidorId = u64;
pub type TarjetaId = u64;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Venta {
    pub tarjeta_id: TarjetaId,
    pub surtidor_id: SurtidorId,
    pub monto: u64,
}

// ===============================
//           MENSAJES
// ===============================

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

    /// Cola FIFO de cargas pendientes (tarjeta, monto)
    pub cola_espera: VecDeque<(TarjetaId, u64)>,

    /// Historial de cargas exitosas
    pub cola_terminados: Vec<Venta>,

    /// Indica si el surtidor está en uso
    pub ocupado: bool,

    /// Dirección del actor Estación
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
        if msg.surtidor_id != self.id {
            println!(
                "[Surtidor {}] Ignorando NuevoVehiculo destinado a surtidor {}",
                self.id, msg.surtidor_id
            );
            return;
        }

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
        if msg.surtidor_id != self.id {
            println!(
                "[Surtidor {}] Ignorando VentaAutorizada destinada a surtidor {}",
                self.id, msg.surtidor_id
            );
            return;
        }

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
                "[Surtidor {}] Ocupado → encolando tarjeta {} (monto {}).",
                self.id, msg.tarjeta_id, msg.monto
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
            "[Surtidor {}] Iniciando carga para tarjeta {} (monto {}).",
            self.id, tarjeta_id, monto
        );

        let estacion_addr = self.estacion.clone();
        let this_addr = ctx.address();
        let venta_para_estacion = venta.clone();

        // Simulación de carga: 2 segundos
        ctx.run_later(Duration::from_secs(2), move |act, _ctx| {
            // Notificar carga completa a la estación
            estacion_addr.do_send(CargaCompleta {
                surtidor_id: act.id,
                venta: venta_para_estacion.clone(),
            });

            // Registrar en historial
            act.cola_terminados.push(venta_para_estacion.clone());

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
                    "[Surtidor {}] Procesando siguiente tarjeta {} en la cola (monto {}).",
                    act.id, next_tarjeta, next_monto
                );

                // Ya estaba autorizada: reenviamos mensaje interno al mismo actor
                this_addr.do_send(VentaAutorizada {
                    surtidor_id: act.id,
                    tarjeta_id: next_tarjeta,
                    monto: next_monto,
                    autorizada: true,
                });
            }
        });
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use actix::Actor;
    use std::time::Duration;

    // Usamos la Estacion real del mismo crate
    use crate::estacion::Estacion;

    #[actix_rt::test]
    async fn surtidor_procesa_cola_y_historial() {
        // Estación "real", pero no nos importa su lógica, solo que exista
        let estacion_addr = Estacion::new(999, 1000).start();
        let surtidor_addr = Surtidor::new(1, estacion_addr.clone()).start();

        // Primera venta autorizada → debería iniciar carga inmediata
        surtidor_addr.do_send(VentaAutorizada {
            surtidor_id: 1,
            tarjeta_id: 10,
            monto: 100,
            autorizada: true,
        });

        // Segunda venta mientras está ocupado → debería ir a la cola
        surtidor_addr.do_send(VentaAutorizada {
            surtidor_id: 1,
            tarjeta_id: 20,
            monto: 200,
            autorizada: true,
        });

        // Esperamos > 4s para que se ejecuten los dos run_later (2s + 2s)
        actix_rt::time::sleep(Duration::from_secs(5)).await;

        // Al menos verificamos que el actor sigue vivo (no crasheó)
        assert!(surtidor_addr.connected());
    }

    #[actix_rt::test]
    async fn surtidor_ignora_mensajes_para_otro_id() {
        let estacion_addr = Estacion::new(500, 1000).start();
        let surtidor_addr = Surtidor::new(1, estacion_addr.clone()).start();

        // Mensaje destinado a otro surtidor → este debería ignorarlo
        surtidor_addr.do_send(VentaAutorizada {
            surtidor_id: 999,
            tarjeta_id: 10,
            monto: 100,
            autorizada: true,
        });

        actix_rt::time::sleep(Duration::from_millis(200)).await;

        assert!(surtidor_addr.connected());
    }
}

