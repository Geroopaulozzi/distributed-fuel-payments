use actix::prelude::*;
use std::collections::HashMap;
use ypf_tcp::{TcpLine, spawn_listener};

use crate::surtidor::{
    Surtidor,
    NuevoVehiculo as SurtNuevoVehiculo,
    VentaAutorizada as SurtVentaAutorizada,
    AutoEnCola as SurtAutoEnCola,
    CargaCompleta as SurtCargaCompleta,
    Venta,
};

pub type EstacionId = u64;
pub type SurtidorId = u64;
pub type TarjetaId = u64;

#[derive(Clone, Debug)]
pub enum Conexion {
    Online,
    Offline,
}

// ===============================
//       MENSAJES HACIA LA ESTACIÓN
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
pub struct ActualizarLimiteEmpresa {
    pub empresa_id: String,
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ActualizarLimiteTarjeta {
    pub tarjeta_id: TarjetaId,
    pub nuevo_limite: u64,
}

// Para simular reconexión al shard
#[derive(Message)]
#[rtype(result = "()")]
pub struct ShardEnLinea;

// Para sincronizar ventas acumuladas durante offline
#[derive(Message)]
#[rtype(result = "()")]
pub struct SubirVentasPendientes;

// Registrar una tarjeta y su empresa asociada
#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarTarjeta {
    pub tarjeta_id: TarjetaId,
    pub empresa_id: String,
    pub limite_individual: u64,
    pub saldo_local: u64,
}

// ===============================
//            ESTACIÓN
// ===============================

pub struct Estacion {
    pub id: EstacionId,

    pub conexion: Conexion,

    // Límite por defecto (cuando no hay límite explícito para una empresa)
    pub limite_empresa_default: u64,

    // Límite por empresa (empresa_id -> limite)
    pub limites_empresas: HashMap<String, u64>,

    // Límite por tarjeta (tarjeta_id -> limite_individual)
    pub limites_tarjetas: HashMap<TarjetaId, u64>,

    // Mapear tarjeta -> empresa a la que pertenece
    pub tarjeta_empresa: HashMap<TarjetaId, String>,

    // Saldos locales por tarjeta
    pub saldos_tarjetas: HashMap<TarjetaId, u64>,

    // Saldos locales por empresa
    pub saldos_empresa: HashMap<String, u64>,

    // Ventas que se acumulan cuando la estación está Offline
    pub buffer_offline: Vec<Venta>,

    // Surtidores locales
    pub surtidores: HashMap<SurtidorId, Addr<Surtidor>>,

    // falta: pub shard: Addr<Shard>
}

impl Estacion {
    pub fn new(id: EstacionId, limite_empresa_default: u64) -> Self {
        Self {
            id,
            conexion: Conexion::Online,
            limite_empresa_default,
            limites_empresas: HashMap::new(),
            limites_tarjetas: HashMap::new(),
            tarjeta_empresa: HashMap::new(),
            saldos_tarjetas: HashMap::new(),
            saldos_empresa: HashMap::new(),
            buffer_offline: Vec::new(),
            surtidores: HashMap::new(),
        }
    }

    pub fn crear_surtidores(&mut self, cantidad: usize, ctx: &mut Context<Self>) {
        for sid in 0..cantidad {
            let addr = Surtidor::new(sid as u64, ctx.address()).start();
            self.surtidores.insert(sid as u64, addr);
        }
    }

    /// Autorización local (modo offline) usando límites y saldos cacheados
    fn autorizar_local(&self, tarjeta_id: &TarjetaId, monto: u64) -> bool {
        let limite_tarj = self
            .limites_tarjetas
            .get(tarjeta_id)
            .copied()
            .unwrap_or(0);
        let saldo_tarj = self
            .saldos_tarjetas
            .get(tarjeta_id)
            .copied()
            .unwrap_or(0);

        if saldo_tarj + monto > limite_tarj {
            return false;
        }

        // Si conocemos la empresa de la tarjeta, aplicamos el límite de esa empresa
        if let Some(emp_id) = self.tarjeta_empresa.get(tarjeta_id) {
            let limite_emp = self
                .limites_empresas
                .get(emp_id)
                .copied()
                .unwrap_or(self.limite_empresa_default);
            let saldo_emp = self.saldos_empresa.get(emp_id).copied().unwrap_or(0);

            if saldo_emp + monto > limite_emp {
                return false;
            }
        }

        true
    }
}

impl Actor for Estacion {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Estación {}] iniciada.", self.id);
        self.crear_surtidores(3, ctx);

        // Listener TCP para esta estación en puerto 4100 + id
        let port = 4100u16.saturating_add(self.id as u16);
        let listen_addr = format!("127.0.0.1:{}", port);
        println!("[Estación {}] escuchando TCP en {}", self.id, listen_addr);
        spawn_listener(listen_addr, ctx.address().recipient());
    }
}

// ===============================
//       HANDLER DE LÍNEAS TCP
// ===============================

impl Handler<TcpLine> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: TcpLine, ctx: &mut Context<Self>) {
        println!("[Estación {}] tcp linea recibida: {}", self.id, msg.0.trim());

        let parts: Vec<&str> = msg.0.split_whitespace().collect();
        if parts.is_empty() {
            return;
        }

        match parts[0] {
            // NUEVO_VEHICULO <surtidor_id> <tarjeta_id> <monto>
            "NUEVO_VEHICULO" if parts.len() >= 4 => {
                if let (Ok(sid), Ok(tid), Ok(monto)) = (
                    parts[1].parse::<u64>(),
                    parts[2].parse::<u64>(),
                    parts[3].parse::<u64>(),
                ) {
                    // Reusar lógica del handler interno
                    <Self as Handler<NuevoVehiculo>>::handle(
                        self,
                        NuevoVehiculo {
                            surtidor_id: sid,
                            tarjeta_id: tid,
                            monto,
                        },
                        ctx,
                    );
                } else {
                    eprintln!("[Estación {}] params inválidos: {:?}", self.id, parts);
                }
            }
            "PRINT" => {
                println!(
                    "[Estación {}] estado: limites_empresas={:?}, limites_tarjetas={:?}, saldos_tarjetas={:?}",
                    self.id, self.limites_empresas, self.limites_tarjetas, self.saldos_tarjetas
                );
            }
            "SUBIR_PENDIENTES" => {
                <Self as Handler<SubirVentasPendientes>>::handle(self, SubirVentasPendientes, ctx);
            }
            _ => {
                println!("[Estación {}] comando TCP desconocido: {}", self.id, msg.0);
            }
        }
    }
}

// ===============================
//           HANDLERS INTERNOS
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
                "[Estación {}] Surtidor {} no existe.",
                self.id, msg.surtidor_id
            );
        }
    }
}

impl Handler<SurtAutoEnCola> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: SurtAutoEnCola, _ctx: &mut Context<Self>) {
        println!(
            "[Estación {}] Validando tarjeta {} para monto {}.",
            self.id, msg.tarjeta_id, msg.monto
        );

        let ok = match self.conexion {
            Conexion::Online => true,
            Conexion::Offline => self.autorizar_local(&msg.tarjeta_id, msg.monto),
        };

        if let Some(s) = self.surtidores.get(&msg.surtidor_id) {
            s.do_send(SurtVentaAutorizada {
                surtidor_id: msg.surtidor_id,
                tarjeta_id: msg.tarjeta_id,
                monto: msg.monto,
                autorizada: ok,
            });
        }
    }
}

impl Handler<SurtCargaCompleta> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: SurtCargaCompleta, _ctx: &mut Context<Self>) {
        match self.conexion {
            Conexion::Online => {
                println!(
                    "[Estación {}] Enviando venta online al shard (no implementado).",
                    self.id
                );
                // TODO: usar tcp_send hacia el shard cuando lo modeles
            }
            Conexion::Offline => {
                println!(
                    "[Estación {}] Offline → guardando venta local.",
                    self.id
                );
                self.buffer_offline.push(msg.venta.clone());

                // actualizar saldo local
                let empresa = self.tarjeta_empresa[&msg.venta.tarjeta_id].clone();
                *self.saldos_empresa.entry(empresa).or_default() += msg.venta.monto;
                *self
                    .saldos_tarjetas
                    .entry(msg.venta.tarjeta_id)
                    .or_default() += msg.venta.monto;
            }
        }
    }
}

impl Handler<ActualizarLimiteEmpresa> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: ActualizarLimiteEmpresa, _ctx: &mut Context<Self>) {
        self.limites_empresas
            .insert(msg.empresa_id.clone(), msg.nuevo_limite);
        println!(
            "[Estación {}] Nuevo límite empresa '{}' = {}",
            self.id, msg.empresa_id, msg.nuevo_limite
        );
    }
}

impl Handler<ActualizarLimiteTarjeta> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: ActualizarLimiteTarjeta, _ctx: &mut Context<Self>) {
        self.limites_tarjetas
            .insert(msg.tarjeta_id, msg.nuevo_limite);

        println!(
            "[Estación {}] Nuevo límite para tarjeta {} = {}",
            self.id, msg.tarjeta_id, msg.nuevo_limite
        );
    }
}

impl Handler<RegistrarTarjeta> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: RegistrarTarjeta, _ctx: &mut Context<Self>) {
        self.tarjeta_empresa
            .insert(msg.tarjeta_id, msg.empresa_id.clone());
        self.limites_tarjetas
            .insert(msg.tarjeta_id, msg.limite_individual);
        self.saldos_tarjetas
            .insert(msg.tarjeta_id, msg.saldo_local);

        println!(
            "[Estación {}] Registrada tarjeta {} -> empresa {} (límite {}, saldo {})",
            self.id, msg.tarjeta_id, msg.empresa_id, msg.limite_individual, msg.saldo_local
        );
    }
}

impl Handler<ShardEnLinea> for Estacion {
    type Result = ();

    fn handle(&mut self, _msg: ShardEnLinea, _ctx: &mut Context<Self>) {
        println!("[Estación {}] Shard reconectado.", self.id);
        self.conexion = Conexion::Online;
    }
}

impl Handler<SubirVentasPendientes> for Estacion {
    type Result = ();

    fn handle(&mut self, _msg: SubirVentasPendientes, _ctx: &mut Context<Self>) {
        if self.buffer_offline.is_empty() {
            println!("[Estación {}] No hay ventas offline pendientes.", self.id);
            return;
        }

        println!(
            "[Estación {}] Subiendo {} ventas offline al shard...",
            self.id,
            self.buffer_offline.len()
        );

        // TODO: cuando tengas shard TCP, mandar cada venta usando tcp_send

        self.buffer_offline.clear();
    }
}
