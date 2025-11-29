use actix::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::{fs, path::Path};
use ypf_tcp::{spawn_listener, TcpLine, TcpClient};
use std::io;

use crate::surtidor::{
    AutoEnCola as SurtAutoEnCola, CargaCompleta as SurtCargaCompleta,
    NuevoVehiculo as SurtNuevoVehiculo, Surtidor, Venta, VentaAutorizada as SurtVentaAutorizada,
};

pub type EstacionId = u64;
pub type SurtidorId = u64;
pub type TarjetaId = u64;

#[derive(Clone, Debug)]
pub enum Conexion {
    Online,
    Offline,
}

//================== Persistencia ==================

#[derive(Serialize, Deserialize, Clone)]
struct EstacionState {
    id: EstacionId,
    limite_empresa_default: u64,

    limites_empresas: HashMap<String, u64>,
    limites_tarjetas: HashMap<TarjetaId, u64>,

    tarjeta_empresa: HashMap<TarjetaId, String>,
    saldos_tarjetas: HashMap<TarjetaId, u64>,
    saldos_empresa: HashMap<String, u64>,

    buffer_offline: Vec<Venta>,

    pending_limits: HashMap<String, u64>,
    pending_limits_tarjetas: HashMap<TarjetaId, u64>,

}

impl EstacionState {
    fn file_for(id: EstacionId) -> String {
        format!("data/estacion_{id}.json")
    }
}

//==================== Mensajes ====================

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

#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarTarjeta {
    pub tarjeta_id: TarjetaId,
    pub empresa_id: String,
    pub limite_individual: u64,
    pub saldo_local: u64,
}

//=================== Estación ===================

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

    pub pending_limits: HashMap<String, u64>,
    pub pending_limits_tarjetas: HashMap<TarjetaId, u64>,

    pub surtidores: HashMap<SurtidorId, Addr<Surtidor>>,

    pub shard_hosts: Vec<String>,
    pub next_shard_idx: usize,

    pub tcp_client: Option<TcpClient>,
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
            pending_limits: HashMap::new(),
            pending_limits_tarjetas: HashMap::new(),
            buffer_offline: Vec::new(),
            surtidores: HashMap::new(),
            shard_hosts: vec![
                "127.0.0.1:4003".to_string(),
                "127.0.0.1:4001".to_string(),
                "127.0.0.1:4002".to_string(),
            ],
            next_shard_idx: 0,
            tcp_client: None,
        }
    }

    pub fn crear_surtidores(&mut self, cantidad: usize, ctx: &mut Context<Self>) {
        for sid in 0..cantidad {
            let addr = Surtidor::new(sid as u64, ctx.address()).start();
            self.surtidores.insert(sid as u64, addr);
        }
    }

    //===================== Serialización a disco =====================

    fn to_state(&self) -> EstacionState {
        EstacionState {
            id: self.id,
            limite_empresa_default: self.limite_empresa_default,

            limites_empresas: self.limites_empresas.clone(),
            limites_tarjetas: self.limites_tarjetas.clone(),

            tarjeta_empresa: self.tarjeta_empresa.clone(),
            saldos_tarjetas: self.saldos_tarjetas.clone(),
            saldos_empresa: self.saldos_empresa.clone(),

            buffer_offline: self.buffer_offline.clone(),

            pending_limits: self.pending_limits.clone(),
            pending_limits_tarjetas: self.pending_limits_tarjetas.clone(),
        }
    }

    fn apply_state(&mut self, st: EstacionState) {
        self.limite_empresa_default = st.limite_empresa_default;

        self.limites_empresas = st.limites_empresas;
        self.limites_tarjetas = st.limites_tarjetas;

        self.tarjeta_empresa = st.tarjeta_empresa;
        self.saldos_tarjetas = st.saldos_tarjetas;
        self.saldos_empresa = st.saldos_empresa;

        self.buffer_offline = st.buffer_offline;

        self.pending_limits = st.pending_limits;
        self.pending_limits_tarjetas = st.pending_limits_tarjetas;
    }

    pub fn save_to_disk(&self) {
        let file = EstacionState::file_for(self.id);

        if let Some(parent) = Path::new(&file).parent() {
            let _ = fs::create_dir_all(parent);
        }

        match serde_json::to_string_pretty(&self.to_state()) {
            Ok(json) => {
                if let Err(e) = fs::write(&file, json) {
                    eprintln!("[Estación {}] Error guardando estado: {:?}", self.id, e);
                } else {
                    println!("[Estación {}] Estado guardado en {}", self.id, file);
                }
            }
            Err(e) => {
                eprintln!("[Estación {}] Error serializando estado: {:?}", self.id, e)
            }
        }
    }

    pub fn load_from_disk(&mut self) {
        let file = EstacionState::file_for(self.id);

        match fs::read_to_string(&file) {
            Ok(data) => match serde_json::from_str::<EstacionState>(&data) {
                Ok(st) => {
                    self.apply_state(st);
                    println!("[Estación {}] Estado cargado desde {}", self.id, file);
                }
                Err(e) => {
                    eprintln!("[Estación {}] Error parseando estado: {:?}", self.id, e);
                }
            },
            Err(_) => {
                println!(
                    "[Estación {}] No existe estado previo, iniciando limpio",
                    self.id
                );
            }
        }
    }

    //================ Autorización local para modo Offline ================

    fn autorizar_local(&self, tarjeta_id: &TarjetaId, monto: u64) -> bool {
        let limite_tarj = self.limites_tarjetas.get(tarjeta_id).copied().unwrap_or(0);
        let saldo_tarj = self.saldos_tarjetas.get(tarjeta_id).copied().unwrap_or(0);
        println!(
            "[Estación {}] Verificando límite tarjeta {}: saldo={} + monto={} <= limite={}",
            self.id, tarjeta_id, saldo_tarj, monto, limite_tarj
        );
        if saldo_tarj + monto > limite_tarj {
            return false;
        }
        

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

    // fn hosts_para_envio(&mut self) -> Vec<String> {
    //     if self.shard_hosts.is_empty() {
    //         return Vec::new();
    //     }
    //
    //     let n = self.shard_hosts.len();
    //     let start = self.next_shard_idx % n;
    //     self.next_shard_idx = (self.next_shard_idx + 1) % n;
    //
    //     (0..n)
    //         .map(|i| {
    //             let idx = (start + i) % n;
    //             self.shard_hosts[idx].clone()
    //         })
    //         .collect()
    // }

    fn enviar_venta_al_shard(&mut self, venta: &Venta, ctx: &mut Context<Self>) {
        if let Some(empresa_str) = self.tarjeta_empresa.get(&venta.tarjeta_id) {
            match empresa_str.parse::<u64>() {
                Ok(emp_id) => {
                    // 1) Actualizamos saldos locales (como antes)
                    *self
                        .saldos_tarjetas
                        .entry(venta.tarjeta_id)
                        .or_default() += venta.monto;
                    *self
                        .saldos_empresa
                        .entry(empresa_str.clone())
                        .or_default() += venta.monto;

                    // 2) Construimos la línea de UPDATE
                    let line =
                        format!("UPDATE {} {} {}", emp_id, venta.tarjeta_id, venta.monto);

                    // 3) Copias para mover al futuro
                    let hosts_bootstrap = self.shard_hosts.clone();
                    let venta_para_buffer = venta.clone();
                    let cliente_actual = self.tcp_client.take();

                    // 4) Disparamos tarea async que usa conexión persistente
                    ctx.spawn(
                        enviar_update_con_cliente(cliente_actual, hosts_bootstrap, line)
                            .into_actor(self)
                            .map(move |(nuevo_cliente, ok), act, _ctx| {
                                // Guardamos de vuelta el cliente (si quedó alguno sano)
                                act.tcp_client = nuevo_cliente;

                                if ok {
                                    act.conexion = Conexion::Online;
                                } else {
                                    act.marcar_offline_y_buffer(venta_para_buffer.clone());
                                }
                            }),
                    );
                }
                Err(_) => {
                    eprintln!(
                        "[Estación {}] empresa_id inválido para tarjeta {}: {}",
                        self.id, venta.tarjeta_id, empresa_str
                    );
                    self.marcar_offline_y_buffer(venta.clone());
                    *self
                        .saldos_tarjetas
                        .entry(venta.tarjeta_id)
                        .or_default() += venta.monto;
                }
            }
        } else {
            eprintln!(
                "[Estación {}] tarjeta {} no registrada, almacenando en buffer_offline",
                self.id, venta.tarjeta_id
            );
            self.marcar_offline_y_buffer(venta.clone());
            *self
                .saldos_tarjetas
                .entry(venta.tarjeta_id)
                .or_default() += venta.monto;
        }
    }

    fn marcar_offline_y_buffer(&mut self, venta: Venta) {
        eprintln!(
            "[Estación {}] Sin conexión a shard, pasando a OFFLINE y buferizando venta.",
            self.id
        );
        self.conexion = Conexion::Offline;
        self.buffer_offline.push(venta);
    }
}


//==================== Actor impl =====================

impl Actor for Estacion {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Estación {}] iniciada.", self.id);

        // Carga estado previo si existe
        self.load_from_disk();

        // Crea surtidores
        self.crear_surtidores(3, ctx);

        // Autosave cada 5s
        ctx.run_interval(std::time::Duration::from_secs(5), |act, _| {
            act.save_to_disk();
        });

        // Listener TCP por estación
        let port = 4100u16.saturating_add(self.id as u16);
        let listen_addr = format!("127.0.0.1:{port}");
        println!("[Estación {}] escuchando TCP en {}", self.id, listen_addr);
        spawn_listener(listen_addr, ctx.address().recipient());
    }
}

// ================== Handler TCP ==================

impl Handler<TcpLine> for Estacion {
    type Result = Option<String>;

    fn handle(&mut self, msg: TcpLine, ctx: &mut Context<Self>) -> Self::Result {
        let line = msg.0.trim().to_string();
        println!("[Estación {}] TCP recibido: '{}'", self.id, line);

        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() {
            // nothing to do; spawn_listener will send default ACK
            return None;
        }

        match parts[0] {
            // Two-phase commit prepare for changing company limit
            "PREPARE_CAMBIAR_LIMITE_EMPRESA" => {
                // PREPARE_CAMBIAR_LIMITE_EMPRESA <empresa_id> <nuevo_limite>
                if parts.len() < 3 {
                    return Some("PREPARE_FAIL invalid_args".to_string());
                }
                let empresa_id = parts[1].to_string();
                let nuevo = match parts[2].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("PREPARE_FAIL invalid_limit".to_string()),
                };

                // Comprobar si la estación puede aceptar el nuevo límite
                let current_empresa_saldo =
                    self.saldos_empresa.get(&empresa_id).copied().unwrap_or(0);
                if current_empresa_saldo > nuevo {
                    // No podemos preparar si ya se superaría el límite
                    return Some(format!("PREPARE_FAIL saldo_existe {current_empresa_saldo}"));
                }

                // Guardar cambio preparado y responder OK
                self.pending_limits.insert(empresa_id.clone(), nuevo);
                println!(
                    "[Estación {}] PREPARE OK para empresa {} nuevo_limite={}",
                    self.id, empresa_id, nuevo
                );
                return Some("PREPARE_OK".to_string());
            }

            // Two-phase commit prepare for changing tarjeta limit
            "PREPARE_CAMBIAR_LIMITE_TARJETA" => {
                // PREPARE_CAMBIAR_LIMITE_TARJETA <tarjeta_id> <nuevo_limite>
                if parts.len() < 3 {
                    return Some("PREPARE_FAIL invalid_args".to_string());
                }
                let tarjeta_id = match parts[1].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("PREPARE_FAIL invalid_tarjeta".to_string()),
                };
                let nuevo = match parts[2].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("PREPARE_FAIL invalid_limit".to_string()),
                };

                // Comprobar si la estación puede aceptar el nuevo límite de tarjeta
                let current_tarjeta_saldo =
                    self.saldos_tarjetas.get(&tarjeta_id).copied().unwrap_or(0);
                if current_tarjeta_saldo > nuevo {
                    return Some(format!("PREPARE_FAIL saldo_existe {current_tarjeta_saldo}"));
                }

                // Guardar cambio preparado y responder OK
                self.pending_limits_tarjetas.insert(tarjeta_id, nuevo);
                println!(
                    "[Estación {}] PREPARE OK tarjeta {} nuevo_limite={}",
                    self.id, tarjeta_id, nuevo
                );
                return Some("PREPARE_OK".to_string());
            }

            // Commit: aplicar el cambio preparado
            "COMMIT_CAMBIAR_LIMITE_EMPRESA" => {
                if parts.len() < 3 {
                    return Some("COMMIT_FAIL invalid_args".to_string());
                }
                let empresa_id = parts[1].to_string();
                let nuevo = match parts[2].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("COMMIT_FAIL invalid_limit".to_string()),
                };

                // Aplicar cambio (si había sido preparado, o aplicar de todos modos)
                self.limites_empresas.insert(empresa_id.clone(), nuevo);
                self.pending_limits.remove(&empresa_id);
                println!(
                    "[Estación {}] COMMIT aplicado para empresa {} nuevo_limite={}",
                    self.id, parts[1], nuevo
                );
                return Some("COMMIT_OK".to_string());
            }

            // Abort: descartar cambio preparado
            "ABORT_CAMBIAR_LIMITE_EMPRESA" => {
                if parts.len() < 2 {
                    return Some("ABORT_FAIL invalid_args".to_string());
                }
                let empresa_id = parts[1].to_string();
                self.pending_limits.remove(&empresa_id);
                println!(
                    "[Estación {}] ABORT recibido para empresa {}",
                    self.id, empresa_id
                );
                return Some("ABORTED".to_string());
            }
            // Abort/Commit para tarjeta
            "COMMIT_CAMBIAR_LIMITE_TARJETA" => {
                // COMMIT_CAMBIAR_LIMITE_TARJETA <tarjeta_id> <nuevo_limite>
                if parts.len() < 3 {
                    return Some("COMMIT_FAIL invalid_args".to_string());
                }
                let tarjeta_id = match parts[1].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("COMMIT_FAIL invalid_tarjeta".to_string()),
                };
                let nuevo = match parts[2].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("COMMIT_FAIL invalid_limit".to_string()),
                };

                // Aplicar cambio (si había sido preparado, o aplicar de todos modos)
                self.limites_tarjetas.insert(tarjeta_id, nuevo);
                self.pending_limits_tarjetas.remove(&tarjeta_id);
                println!(
                    "[Estación {}] COMMIT aplicado para tarjeta {} nuevo_limite={}",
                    self.id, tarjeta_id, nuevo
                );
                return Some("COMMIT_OK".to_string());
            }

            "ABORT_CAMBIAR_LIMITE_TARJETA" => {
                // ABORT_CAMBIAR_LIMITE_TARJETA <tarjeta_id>
                if parts.len() < 2 {
                    return Some("ABORT_FAIL invalid_args".to_string());
                }
                let tarjeta_id = match parts[1].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("ABORT_FAIL invalid_tarjeta".to_string()),
                };
                self.pending_limits_tarjetas.remove(&tarjeta_id);
                println!(
                    "[Estación {}] ABORT recibido para tarjeta {}",
                    self.id, tarjeta_id
                );
                return Some("ABORTED".to_string());
            }
            // NUEVO_VEHICULO <surtidor_id> <tarjeta_id> <monto>
            "NUEVO_VEHICULO" => {
                if parts.len() < 4 {
                    return None;
                }
                let surtidor_id = match parts[1].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return None,
                };
                let tarjeta_id = match parts[2].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return None,
                };
                let monto = match parts[3].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return None,
                };
                if (&self).autorizar_local(&tarjeta_id, monto) {
                    println!(
                        "[Estación {}] NUEVO_VEHICULO autorizado: surtidor {} tarjeta {} monto {}",
                        self.id, surtidor_id, tarjeta_id, monto
                    );
                    ctx.address().do_send(NuevoVehiculo {
                    surtidor_id,
                    tarjeta_id,
                    monto,
                });
                } else {
                    println!(
                        "[Estación {}] NUEVO_VEHICULO NO autorizado: surtidor {} tarjeta {} monto {}",
                        self.id, surtidor_id, tarjeta_id, monto
                    );

                }

            }

            // CAMBIAR_LIMITE_EMPRESA <empresa_id> <nuevo_limite>
            "CAMBIAR_LIMITE_EMPRESA" => {
                if parts.len() < 3 {
                    return None;
                }
                let empresa_id = parts[1].to_string();
                if let Ok(nuevo) = parts[2].parse::<u64>() {
                    ctx.address().do_send(ActualizarLimiteEmpresa {
                        empresa_id,
                        nuevo_limite: nuevo,
                    });
                }
            }

            // CAMBIAR_LIMITE_TARJETA <tarjeta_id> <nuevo_limite>
            "CAMBIAR_LIMITE_TARJETA" => {
                if parts.len() < 3 {
                    return None;
                }
                if let Ok(tid) = parts[1].parse::<u64>() {
                    if let Ok(nuevo) = parts[2].parse::<u64>() {
                        ctx.address().do_send(ActualizarLimiteTarjeta {
                            tarjeta_id: tid,
                            nuevo_limite: nuevo,
                        });
                    }
                }
            }

            "OFFLINE" => {
                self.conexion = Conexion::Offline;
                println!("[Estación {}] Cambiada a modo OFFLINE", self.id);
                return Some("OK_OFFLINE".to_string());
            }

            "ONLINE" => {
                self.conexion = Conexion::Online;
                println!("[Estación {}] Cambiada a modo ONLINE", self.id);

                if !self.buffer_offline.is_empty() {
                    ctx.address().do_send(SubirVentasPendientes);
                }

                return Some("OK_ONLINE".to_string());
            }

            "PRINT" => {
                println!(
                    "[Estación {}] PRINT: limites_tarjetas={:?}, limites_empresas={:?}",
                    self.id, self.limites_tarjetas, self.limites_empresas
                );
            }

            _ => {
                println!("[Estación {}] comando TCP desconocido: '{}'", self.id, line);
            }
        }

        None
    }
}

// ================== Handlers LÓGICA ==================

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
                    "[Estación {}] Enviando venta online: tarjeta={} monto={}",
                    self.id, msg.venta.tarjeta_id, msg.venta.monto
                );

                // Llamamos a la función privada para enviar la venta al shard
                self.enviar_venta_al_shard(&msg.venta, _ctx);
            }
            Conexion::Offline => {
                self.buffer_offline.push(msg.venta.clone());
                if let Some(empresa) = self.tarjeta_empresa.get(&msg.venta.tarjeta_id) {
                    *self.saldos_empresa.entry(empresa.clone()).or_default() += msg.venta.monto;
                }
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
            "[Estación {}] Nuevo límite tarjeta {} = {}",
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
        self.saldos_tarjetas.insert(msg.tarjeta_id, msg.saldo_local);

        println!(
            "[Estación {}] Registrada tarjeta {} → empresa {} (límite {}, saldo {})",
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

        let ventas_a_enviar = std::mem::take(&mut self.buffer_offline);

        for venta in ventas_a_enviar {
            self.enviar_venta_al_shard(&venta, _ctx);
        }
    }
}

async fn crear_o_reusar_cliente(
    cliente: Option<TcpClient>,
    hosts: &[String],
) -> io::Result<TcpClient> {
    if let Some(c) = cliente {
        return Ok(c);
    }

    for host in hosts {
        match TcpClient::connect(host).await {
            Ok(c) => {
                println!("[Estación] Conectada a shard {}", host);
                return Ok(c);
            }
            Err(e) => {
                eprintln!("[Estación] Error conectando a {}: {e}", host);
            }
        }
    }

    Err(io::Error::new(
        io::ErrorKind::Other,
        "No se pudo conectar a ningún shard",
    ))
}
async fn enviar_update_persistente(
    mut cliente: TcpClient,
    line: String,
) -> (Option<TcpClient>, bool) {
    let resp = cliente.send_line(&line).await;

    match resp {
        Ok(r) if r.starts_with("OK ") => {
            println!("[Estación] Venta aceptada por shard: {r}");
            (Some(cliente), true)
        }
        Ok(r) if r.starts_with("NOT_LEADER ") => {
            let partes: Vec<&str> = r.split_whitespace().collect();
            if partes.len() < 2 {
                eprintln!("[Estación] NOT_LEADER mal formado: {r}");
                return (Some(cliente), false);
            }
            let leader_addr = partes[1].to_string();
            println!(
                "[Estación] Redirigiendo a nuevo líder {}",
                leader_addr
            );

            match TcpClient::connect(&leader_addr).await {
                Ok(mut nuevo_cliente) => {
                    let resp2 = nuevo_cliente.send_line(&line).await;
                    match resp2 {
                        Ok(r2) if r2.starts_with("OK ") => {
                            println!(
                                "[Estación] Venta aceptada por líder {}: {r2}",
                                leader_addr
                            );
                            (Some(nuevo_cliente), true)
                        }
                        Ok(r2) => {
                            eprintln!(
                                "[Estación] Respuesta inesperada de líder {}: {r2}",
                                leader_addr
                            );
                            (Some(nuevo_cliente), false)
                        }
                        Err(e2) => {
                            eprintln!(
                                "[Estación] Error enviando a líder {}: {e2}",
                                leader_addr
                            );
                            (None, false)
                        }
                    }
                }
                Err(e) => {
                    eprintln!(
                        "[Estación] Error conectando a nuevo líder {}: {e}",
                        leader_addr
                    );
                    (None, false)
                }
            }
        }
        Ok(r) => {
            eprintln!("[Estación] Respuesta inesperada del shard: {r}");
            (Some(cliente), false)
        }
        Err(e) => {
            eprintln!("[Estación] Error IO hablando con shard: {e}");
            (None, false)
        }
    }
}
async fn enviar_update_con_cliente(
    cliente: Option<TcpClient>,
    hosts: Vec<String>,
    line: String,
) -> (Option<TcpClient>, bool) {
    match crear_o_reusar_cliente(cliente, &hosts).await {
        Ok(cli) => enviar_update_persistente(cli, line).await,
        Err(e) => {
            eprintln!("[Estación] No se pudo obtener cliente TCP: {e}");
            (None, false)
        }
    }
}


