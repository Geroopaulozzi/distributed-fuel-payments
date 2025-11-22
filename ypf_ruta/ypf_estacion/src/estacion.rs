use actix::prelude::*;
use std::collections::HashMap;

use crate::surtidor::{
    Surtidor,
    NuevoVehiculo as SurtNuevoVehiculo,
    VentaAutorizada as SurtVentaAutorizada,
    AutoEnCola as SurtAutoEnCola,
    CargaCompleta as SurtCargaCompleta,
    Venta as SurtVenta,
};

use ypf_gateway::gateway_mock::{
    Gateway,
    Venta as GwVenta,
    VentaOnline,
    VentaOfflineBatch,
};

pub type EstacionId = u64;
pub type SurtidorId = u64;
pub type TarjetaId  = u64;

#[derive(Clone, Debug)]
pub enum Conexion { Online, Offline }

#[derive(Clone, Debug)]
pub enum Color { Verde, Rojo }

// ====== Mensajes que recibe la Estación======

#[derive(Message)]
#[rtype(result = "()")]
pub struct NuevoVehiculo {
    pub surtidor_id: SurtidorId,
    pub tarjeta_id: TarjetaId,
    pub monto: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizacionSemaforos {
    pub semaforos: HashMap<TarjetaId, Color>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct HeartbeatGateway {
    pub estado: Conexion,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct SincronizarVentas;

// ===============================
//           ESTACIÓN
// ===============================

pub struct Estacion {
    pub id: EstacionId,
    pub conexion: Conexion,
    pub surtidores: HashMap<SurtidorId, Addr<Surtidor>>,
    pub semaforos: HashMap<TarjetaId, Color>,

    pub buffer_offline: Vec<SurtVenta>,

    pub gateway: Addr<Gateway>,
}

impl Estacion {
    pub fn new(id: EstacionId, gateway: Addr<Gateway>) -> Self {
        Self {
            id,
            conexion: Conexion::Online,
            surtidores: HashMap::new(),
            semaforos: HashMap::new(),
            buffer_offline: Vec::new(),
            gateway,
        }
    }

    pub fn crear_surtidores(&mut self, cantidad: usize, ctx: &mut Context<Self>) {
        for sid in 0..cantidad {
            let addr = Surtidor::new(sid as u64, ctx.address()).start();
            self.surtidores.insert(sid as u64, addr);
        }
    }

    fn autorizar_o_rechazar(&self, surtidor_id: SurtidorId, tarjeta_id: TarjetaId, monto: u64) {
        match self.conexion {
            Conexion::Online => {
                println!("[Estación {}] Online: enviando VentaOnline al Gateway.", self.id);
                let venta = GwVenta { tarjeta_id, surtidor_id, monto };
                self.gateway.do_send(VentaOnline { venta });
            }
            Conexion::Offline => {
                let color = self.semaforos.get(&tarjeta_id).cloned().unwrap_or(Color::Rojo);
                let autorizada = matches!(color, Color::Verde);
                println!(
                    "[Estación {}] Offline → tarjeta {} {:?}",
                    self.id, tarjeta_id, color
                );
                if let Some(s) = self.surtidores.get(&surtidor_id) {
                    s.do_send(SurtVentaAutorizada {
                        surtidor_id,
                        tarjeta_id,
                        monto,
                        autorizada,
                    });
                }
            }
        }
    }
}

impl Actor for Estacion {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Estación {}] iniciada.", self.id);
        self.crear_surtidores(3, ctx);
    }
}

// ===============================
//           HANDLERS
// ===============================

impl Handler<NuevoVehiculo> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: NuevoVehiculo, _ctx: &mut Context<Self>) {
        if let Some(surt) = self.surtidores.get(&msg.surtidor_id) {
            surt.do_send(SurtNuevoVehiculo {
                surtidor_id: msg.surtidor_id,
                tarjeta_id: msg.tarjeta_id,
                monto: msg.monto,
            });
        } else {
            eprintln!(
                "[Estación {}] Surtidor {} no existe: no puedo encolar vehículo.",
                self.id, msg.surtidor_id
            );
        }
    }
}


impl Handler<SurtAutoEnCola> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: SurtAutoEnCola, _ctx: &mut Context<Self>) {
        println!(
            "[Estación {}] Vehículo en surtidor {} → validando tarjeta {}.",
            self.id, msg.surtidor_id, msg.tarjeta_id
        );
        self.autorizar_o_rechazar(msg.surtidor_id, msg.tarjeta_id, msg.monto);
    }
}

impl Handler<SurtCargaCompleta> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: SurtCargaCompleta, _ctx: &mut Context<Self>) {
        match self.conexion {
            Conexion::Online => {
                println!(
                    "[Estación {}] Carga completada → reenviando VentaOnline al Gateway.",
                    self.id
                );
                let gw_venta = GwVenta {
                    tarjeta_id: msg.venta.tarjeta_id,
                    surtidor_id: msg.venta.surtidor_id,
                    monto: msg.venta.monto,
                };
                self.gateway.do_send(VentaOnline { venta: gw_venta });
            }
            Conexion::Offline => {
                println!("[Estación {}] Offline → almacenando venta local.", self.id);
                self.buffer_offline.push(msg.venta);
            }
        }
    }
}


impl Handler<HeartbeatGateway> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: HeartbeatGateway, _ctx: &mut Context<Self>) {
        self.conexion = msg.estado;
        println!(
            "[Estación {}] Estado de conexión → {:?}",
            self.id, self.conexion
        );

        if let Conexion::Online = self.conexion {
            if !self.buffer_offline.is_empty() {
                let batch_gw: Vec<GwVenta> = self.buffer_offline
                    .drain(..)
                    .map(|v| GwVenta {
                        tarjeta_id: v.tarjeta_id,
                        surtidor_id: v.surtidor_id,
                        monto: v.monto,
                    })
                    .collect();

                self.gateway.do_send(VentaOfflineBatch {
                    estacion_id: self.id,
                    ventas: batch_gw,
                });
            }
        }
    }
}

impl Handler<ActualizacionSemaforos> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: ActualizacionSemaforos, _ctx: &mut Context<Self>) {
        self.semaforos = msg.semaforos;
        println!(
            "[Estación {}] Semáforos actualizados ({} tarjetas).",
            self.id,
            self.semaforos.len()
        );
    }
}

impl Handler<SincronizarVentas> for Estacion {
    type Result = ();

    fn handle(&mut self, _msg: SincronizarVentas, _ctx: &mut Context<Self>) {
        if self.buffer_offline.is_empty() {
            println!("[Estación {}] No hay ventas pendientes.", self.id);
        } else {
            let batch_gw: Vec<GwVenta> = self.buffer_offline
                .drain(..)
                .map(|v| GwVenta {
                    tarjeta_id: v.tarjeta_id,
                    surtidor_id: v.surtidor_id,
                    monto: v.monto,
                })
                .collect();

            self.gateway.do_send(VentaOfflineBatch {
                estacion_id: self.id,
                ventas: batch_gw,
            });
        }
    }
}
