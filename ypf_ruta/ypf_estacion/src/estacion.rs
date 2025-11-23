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

#[derive(Message)]
#[rtype(result = "()")]
pub struct ShardEnLinea;

#[derive(Message)]
#[rtype(result = "()")]
pub struct SubirVentasPendientes;

// ======================================
//               ESTACIÓN
// ======================================

pub struct Estacion {
    pub id: EstacionId,
    pub conexion: Conexion,

    pub limite_empresa_default: u64,

    pub limites_empresas: HashMap<String, u64>,
    pub limites_tarjetas: HashMap<TarjetaId, u64>,

    pub tarjeta_empresa: HashMap<TarjetaId, String>,
    pub saldos_tarjetas: HashMap<TarjetaId, u64>,
    pub saldos_empresa: HashMap<String, u64>,

    pub buffer_offline: Vec<Venta>,

    pub surtidores: HashMap<SurtidorId, Addr<Surtidor>>,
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

    fn autorizar_local(&self, tarjeta_id: &TarjetaId, monto: u64) -> bool {
        let limite_tarj = self.limites_tarjetas.get(tarjeta_id).cloned().unwrap_or(0);
        let saldo_tarj = self.saldos_tarjetas.get(tarjeta_id).cloned().unwrap_or(0);

        if saldo_tarj + monto > limite_tarj {
            return false;
        }

        if let Some(emp_id) = self.tarjeta_empresa.get(tarjeta_id) {
            let limite_emp = self.limites_empresas.get(emp_id)
                .unwrap_or(&self.limite_empresa_default);
            let saldo_emp = self.saldos_empresa.get(emp_id).cloned().unwrap_or(0);

            if saldo_emp + monto > *limite_emp {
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

        // Listener TCP (corregido)
        let port = 4100u16.saturating_add(self.id as u16);
        let listen_addr = format!("127.0.0.1:{}", port);
        spawn_listener(listen_addr, ctx.address().recipient());
    }
}

impl Handler<TcpLine> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: TcpLine, ctx: &mut Context<Self>) {
        // LIMPIEZA DE LA LÍNEA PARA EVITAR PROBLEMAS DE WINDOWS
        let line = msg.0.trim().to_string(); // <-- elimina \r, \n y espacios
        println!("[Estación {}] tcp linea recibida RAW='{}'", self.id, msg.0);
        println!("[Estación {}] tcp linea limpia='{}'", self.id, line);

        let parts: Vec<&str> = line.split_whitespace().collect();
        println!("[Estación {}] parts={:?}", self.id, parts);

        if parts.is_empty() {
            println!("[Estación {}] comando vacío", self.id);
            return;
        }

        match parts[0] {
            "NUEVO_VEHICULO" => {
                if parts.len() < 4 {
                    println!("[Estación {}] comando NUEVO_VEHICULO incompleto", self.id);
                    return;
                }

                let sid = parts[1].parse::<u64>().unwrap_or(999);
                let tid = parts[2].parse::<u64>().unwrap_or(999);
                let monto = parts[3].parse::<u64>().unwrap_or(0);

                println!(
                    "[Estación {}] comando OK: sid={} tid={} monto={}",
                    self.id, sid, tid, monto
                );

                ctx.address().do_send(NuevoVehiculo {
                    surtidor_id: sid,
                    tarjeta_id: tid,
                    monto,
                });
            }

            "PRINT" => {
                println!("[Estación {}] PRINT recibido", self.id);
                println!("{:?}", self.limites_tarjetas);
            }

            "SUBIR_PENDIENTES" => {
                println!("[Estación {}] SUBIR_PENDIENTES recibido", self.id);
                ctx.address().do_send(SubirVentasPendientes);
            }

            _ => {
                println!("[Estación {}] comando desconocido: '{}'", self.id, line);
            }
        }
    }
}

// ======================================
//         HANDLERS LÓGICA ESTACIÓN
// ======================================

impl Handler<NuevoVehiculo> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: NuevoVehiculo, _ctx: &mut Context<Self>) {
        if let Some(surt) = self.surtidores.get(&msg.surtidor_id) {
            surt.do_send(SurtNuevoVehiculo {
                surtidor_id: msg.surtidor_id,
                tarjeta_id: msg.tarjeta_id.clone(),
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
                    "[Estación {}] Enviando venta online al shard (TODO).",
                    self.id
                );
            }
            Conexion::Offline => {
                println!(
                    "[Estación {}] Offline → guardando venta local.",
                    self.id
                );

                self.buffer_offline.push(msg.venta.clone());

                let empresa = self.tarjeta_empresa[&msg.venta.tarjeta_id].clone();
                *self.saldos_empresa.entry(empresa).or_default() += msg.venta.monto;

                let entry = self.saldos_tarjetas
                    .entry(msg.venta.tarjeta_id.clone())
                    .or_default();
                *entry += msg.venta.monto;
            }
        }
    }
}

impl Handler<ActualizarLimiteEmpresa> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: ActualizarLimiteEmpresa, _ctx: &mut Context<Self>) {
        self.limites_empresas.insert(msg.empresa_id.clone(), msg.nuevo_limite);
        println!(
            "[Estación {}] Nuevo límite empresa '{}' = {}",
            self.id, msg.empresa_id, msg.nuevo_limite
        );
    }
}

impl Handler<ActualizarLimiteTarjeta> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: ActualizarLimiteTarjeta, _ctx: &mut Context<Self>) {
        self.limites_tarjetas.insert(msg.tarjeta_id.clone(), msg.nuevo_limite);
        println!(
            "[Estación {}] Nuevo límite tarjeta {} = {}",
            self.id, msg.tarjeta_id, msg.nuevo_limite
        );
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarTarjeta {
    pub tarjeta_id: TarjetaId,
    pub empresa_id: String,
    pub limite_individual: u64,
    pub saldo_local: u64,
}

impl Handler<RegistrarTarjeta> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: RegistrarTarjeta, _ctx: &mut Context<Self>) {
        self.tarjeta_empresa.insert(msg.tarjeta_id.clone(), msg.empresa_id.clone());
        self.limites_tarjetas.insert(msg.tarjeta_id.clone(), msg.limite_individual);
        self.saldos_tarjetas.insert(msg.tarjeta_id.clone(), msg.saldo_local);

        println!(
            "[Estación {}] Registrada tarjeta {} → empresa {} (lí

mete {}, saldo {})",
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

        // TODO: shard.do_send(VentaOfflineBatch)
        self.buffer_offline.clear();
    }
}
