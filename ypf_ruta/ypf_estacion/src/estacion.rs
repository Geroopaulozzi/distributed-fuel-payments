use actix::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io;
use std::{fs, path::Path};
use ypf_tcp::{spawn_listener, TcpClient, TcpLine};

use crate::surtidor::{
    CargaCompleta as SurtCargaCompleta, NuevoVehiculo as SurtNuevoVehiculo, Surtidor, Venta,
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

    tarjeta_empresa: HashMap<TarjetaId, String>,
    buffer_offline: Vec<Venta>,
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

// Limit update messages removed from Estación: shard is authoritative.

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
}

//=================== Estación ===================

pub struct Estacion {
    pub id: EstacionId,
    pub conexion: Conexion,
    pub tarjeta_empresa: HashMap<TarjetaId, String>,
    pub buffer_offline: Vec<Venta>,

    pub surtidores: HashMap<SurtidorId, Addr<Surtidor>>,

    pub tcp_client: Option<TcpClient>,
    // única referencia al shard: el líder actual
    pub shard_addr: Option<String>,
}

impl Estacion {
    pub fn new(id: EstacionId, _limite_empresa_default: u64) -> Self {
        Self {
            id,
            conexion: Conexion::Offline,
            tarjeta_empresa: HashMap::new(),
            buffer_offline: Vec::new(),
            surtidores: HashMap::new(),
            tcp_client: None,
            shard_addr: None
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
            tarjeta_empresa: self.tarjeta_empresa.clone(),
            buffer_offline: self.buffer_offline.clone(),
        }
    }

    fn apply_state(&mut self, st: EstacionState) {
        self.tarjeta_empresa = st.tarjeta_empresa;
        self.buffer_offline = st.buffer_offline;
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

    // Local authorization removed: shard is authoritative when online.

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
        if let Some(empresa_str) = self.tarjeta_empresa.get(&venta.tarjeta_id).cloned() {
            match empresa_str.parse::<u64>() {
                Ok(emp_id) => {
                    // Si no tengo líder conocido, no intento ni conectar
                    if self.shard_addr.is_none() {
                        eprintln!(
                            "[Estación {}] Sin líder configurado para shard, bufferizando venta.",
                            self.id
                        );
                        self.marcar_offline_y_buffer(venta.clone());
                        return;
                    }

                    let line = format!(
                        "VALIDAR_VENTA {} {} {}",
                        emp_id, venta.tarjeta_id, venta.monto
                    );

                    let venta_para_buffer = venta.clone();
                    let cliente_actual = self.tcp_client.take();
                    let shard_addr = self.shard_addr.clone();

                    ctx.spawn(
                        enviar_update_con_cliente(cliente_actual, shard_addr, line)
                            .into_actor(self)
                            .map(move |(nuevo_cliente, ok), act, _ctx| {
                                // guardamos el cliente (puede ser None)
                                act.tcp_client = nuevo_cliente;

                                if ok {
                                    act.conexion = Conexion::Online;
                                    println!(
                                        "[Estación {}] Venta autorizada por shard: tarjeta={} monto={}",
                                        act.id,
                                        venta_para_buffer.tarjeta_id,
                                        venta_para_buffer.monto
                                    );
                                } else {
                                    // Si no hay cliente, asumimos problema de conexión → OFFLINE
                                    if act.tcp_client.is_none() {
                                        eprintln!(
                                            "[Estación {}] Error de conexión con shard. Pasando a OFFLINE y bufferizando.",
                                            act.id
                                        );
                                        act.shard_addr = None;
                                        act.marcar_offline_y_buffer(venta_para_buffer.clone());
                                    } else {
                                        // Hubo respuesta pero no fue OK (por ejemplo, límite excedido)
                                        println!(
                                            "[Estación {}] Venta denegada por shard: tarjeta={} monto={}",
                                            act.id,
                                            venta_para_buffer.tarjeta_id,
                                            venta_para_buffer.monto
                                        );
                                    }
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
                }
            }
        } else {
            eprintln!(
                "[Estación {}] tarjeta {} no registrada, almacenando en buffer_offline",
                self.id, venta.tarjeta_id
            );
            self.marcar_offline_y_buffer(venta.clone());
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
                // Nuevo vehículo: no local limits — always accept the request to start fueling.
                println!(
                    "[Estación {}] NUEVO_VEHICULO recibido: surtidor {} tarjeta {} monto {}",
                    self.id, surtidor_id, tarjeta_id, monto
                );
                ctx.address().do_send(NuevoVehiculo {
                    surtidor_id,
                    tarjeta_id,
                    monto,
                });
            }

            "NUEVO_LIDER" => {
                if parts.len() < 3 {
                    eprintln!(
                        "[Estación {}] NUEVO_LIDER mal formado: '{}'",
                        self.id, line
                    );
                    return Some("ERR_NUEVO_LIDER".to_string());
                }

                let shard_id = parts[1];
                let addr = parts[2].to_string();

                println!(
                    "[Estación {}] Recibí NUEVO_LIDER del shard {}: {}",
                    self.id, shard_id, addr
                );

                // Limpiamos cliente viejo (podría apuntar a otro nodo)
                self.tcp_client = None;
                self.shard_addr = Some(addr);
                self.conexion = Conexion::Online;

                // Si tengo ventas offline pendientes, intento subirlas
                if !self.buffer_offline.is_empty() {
                    ctx.address().do_send(SubirVentasPendientes);
                }

                return Some("OK_NUEVO_LIDER".to_string());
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
                    "[Estación {}] PRINT: tarjetas={:?}, buffer_offline_len={}",
                    self.id,
                    self.tarjeta_empresa.keys(),
                    self.buffer_offline.len()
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

    fn handle(&mut self, msg: NuevoVehiculo, ctx: &mut Context<Self>) {
        // Verificar que la tarjeta está registrada
        if !self.tarjeta_empresa.contains_key(&msg.tarjeta_id) {
            println!(
                "[Estación {}] Tarjeta {} no registrada - rechazando venta",
                self.id, msg.tarjeta_id
            );
            return;
        }

        // Obtener empresa_id
        let empresa_str = match self.tarjeta_empresa.get(&msg.tarjeta_id) {
            Some(e) => e.clone(),
            None => {
                println!("[Estación {}] Error: tarjeta sin empresa", self.id);
                return;
            }
        };

        let empresa_id = match empresa_str.parse::<u64>() {
            Ok(id) => id,
            Err(_) => {
                println!("[Estación {}] Error: empresa_id inválida", self.id);
                return;
            }
        };

        // Según estado de conexión:
        match self.conexion {
            Conexion::Online => {
                // Si no hay líder conocido, nos vamos a OFFLINE y bufferizamos
                if self.shard_addr.is_none() {
                    println!(
                        "[Estación {}] Sin líder de shard → OFFLINE y bufferizo venta",
                        self.id
                    );
                    self.marcar_offline_y_buffer(Venta {
                        tarjeta_id: msg.tarjeta_id,
                        surtidor_id: msg.surtidor_id,
                        monto: msg.monto,
                    });
                    return;
                }

                let venta_para_buffer = Venta {
                    tarjeta_id: msg.tarjeta_id,
                    surtidor_id: msg.surtidor_id,
                    monto: msg.monto,
                };
                let cliente_actual = self.tcp_client.take();
                let estacion_id = self.id;
                let shard_addr = self.shard_addr.clone();

                let line = format!(
                    "VALIDAR_VENTA {} {} {}",
                    empresa_id, msg.tarjeta_id, msg.monto
                );

                ctx.spawn(
                    enviar_update_con_cliente(cliente_actual, shard_addr, line)
                        .into_actor(self)
                        .map(move |(nuevo_cliente, ok), act, _ctx| {
                            act.tcp_client = nuevo_cliente;
                            if ok {
                                act.conexion = Conexion::Online;
                                println!(
                                    "[Estación {}] Shard autoriza: tarjeta={} monto={}",
                                    estacion_id,
                                    venta_para_buffer.tarjeta_id,
                                    venta_para_buffer.monto
                                );

                                if let Some(surt) = act.surtidores.get(&venta_para_buffer.surtidor_id) {
                                    surt.do_send(SurtNuevoVehiculo {
                                        surtidor_id: venta_para_buffer.surtidor_id,
                                        tarjeta_id: venta_para_buffer.tarjeta_id,
                                        monto: venta_para_buffer.monto,
                                    });
                                } else {
                                    eprintln!(
                                        "[Estación {}] Surtidor {} no existe para venta autorizada",
                                        act.id, venta_para_buffer.surtidor_id
                                    );
                                }
                            } else {
                                // Si perdimos el cliente, asumimos caída de conexión → OFFLINE + buffer
                                if act.tcp_client.is_none() {
                                    eprintln!(
                                        "[Estación {}] Error de conexión con shard. Pasando a OFFLINE y bufferizando.",
                                        act.id
                                    );
                                    act.shard_addr = None;
                                    act.marcar_offline_y_buffer(venta_para_buffer.clone());
                                } else {
                                    println!(
                                        "[Estación {}] Venta denegada por shard: tarjeta={} monto={}",
                                        act.id,
                                        venta_para_buffer.tarjeta_id,
                                        venta_para_buffer.monto
                                    );
                                }
                            }
                        }),
                );
            }

            Conexion::Offline => {
                // igual que ya tenías
                println!(
                    "[Estación {}] Offline - bufferizando venta: tarjeta={} monto={}",
                    self.id, msg.tarjeta_id, msg.monto
                );
                self.buffer_offline.push(Venta {
                    tarjeta_id: msg.tarjeta_id,
                    surtidor_id: msg.surtidor_id,
                    monto: msg.monto,
                });
                self.save_to_disk();
            }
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
            }
            Conexion::Offline => {
                // When offline, ignore limits and consider the sale performed locally; buffer it for later upload.
                self.buffer_offline.push(msg.venta.clone());
            }
        }
    }
}
impl Handler<RegistrarTarjeta> for Estacion {
    type Result = ();

    fn handle(&mut self, msg: RegistrarTarjeta, _ctx: &mut Context<Self>) {
        self.tarjeta_empresa
            .insert(msg.tarjeta_id, msg.empresa_id.clone());

        println!(
            "[Estación {}] Registrada tarjeta {} → empresa {}",
            self.id, msg.tarjeta_id, msg.empresa_id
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
    shard_addr: Option<String>,
) -> io::Result<TcpClient> {
    if let Some(c) = cliente {
        return Ok(c);
    }

    let addr = match shard_addr {
        Some(a) => a,
        None => {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "No hay líder configurado (shard_addr = None)",
            ))
        }
    };

    match TcpClient::connect(&addr).await {
        Ok(c) => {
            println!("[Estación] Conectada al shard líder {}", addr);
            Ok(c)
        }
        Err(e) => {
            eprintln!("[Estación] Error conectando al shard líder {}: {e}", addr);
            Err(e)
        }
    }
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
            println!("[Estación] Redirigiendo a nuevo líder {}", leader_addr);

            match TcpClient::connect(&leader_addr).await {
                Ok(mut nuevo_cliente) => {
                    let resp2 = nuevo_cliente.send_line(&line).await;
                    match resp2 {
                        Ok(r2) if r2.starts_with("OK ") => {
                            println!("[Estación] Venta aceptada por líder {}: {r2}", leader_addr);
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
                            eprintln!("[Estación] Error enviando a líder {}: {e2}", leader_addr);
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
    shard_addr: Option<String>,
    line: String,
) -> (Option<TcpClient>, bool) {
    match crear_o_reusar_cliente(cliente, shard_addr).await {
        Ok(cli) => enviar_update_persistente(cli, line).await,
        Err(e) => {
            eprintln!("[Estación] No se pudo obtener cliente TCP al shard líder: {e}");
            (None, false)
        }
    }
}
