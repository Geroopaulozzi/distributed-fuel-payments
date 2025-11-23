use actix::prelude::*;
use std::collections::HashMap;
use ypf_tcp::TcpLine;
use serde::{Serialize, Deserialize};
use tokio::{
    net::TcpListener,
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader}
};
use std::{fs, path::Path};

// ===============================
//           Tipos
// ===============================

pub type TarjetaId = u64;
pub type EmpresaId = u64;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum Role {
    Master,
    Replica,
}

// ===============================
//       Persistencia
// ===============================

#[derive(Serialize, Deserialize)]
struct ShardState {
    role: Role,
    gastos: HashMap<EmpresaId, HashMap<TarjetaId, u64>>,
}

impl ShardState {
    const FILE: &'static str = "data/shard_state.json";
}

// ===============================
//       Mensajes Actix
// ===============================

#[derive(Message)]
#[rtype(result = "RespuestaUpdate")]
pub struct UpdateSpending {
    pub empresa_id: EmpresaId,
    pub tarjeta_id: TarjetaId,
    pub monto: u64,
}

#[derive(Debug, Clone)]
pub struct RespuestaUpdate {
    pub ok: bool,
    pub empresa_total: u64,
    pub tarjeta_total: u64,
}

#[derive(Message)]
#[rtype(result = "RespuestaQuery")]
pub struct QueryEmpresa {
    pub empresa_id: EmpresaId,
}

#[derive(Debug, Clone)]
pub struct RespuestaQuery {
    pub saldos_tarjetas: HashMap<TarjetaId, u64>,
    pub empresa_total: u64,
}

// ===============================
//             SHARD
// ===============================

pub struct Shard {
    pub role: Role,
    gastos: HashMap<EmpresaId, HashMap<TarjetaId, u64>>,
}

impl Shard {
    pub fn new(role: Role) -> Self {
        let mut shard = Self {
            role,
            gastos: HashMap::new(),
        };

        shard.load_from_disk();
        shard
    }

    fn to_state(&self) -> ShardState {
        ShardState {
            role: self.role,
            gastos: self.gastos.clone(),
        }
    }

    fn apply_state(&mut self, st: ShardState) {
        self.role = st.role;
        self.gastos = st.gastos;
    }

    pub fn save_to_disk(&self) {
        if let Some(parent) = Path::new(ShardState::FILE).parent() {
            let _ = fs::create_dir_all(parent);
        }

        match serde_json::to_string_pretty(&self.to_state()) {
            Ok(json) => {
                if let Err(e) = fs::write(ShardState::FILE, json) {
                    eprintln!("[Shard] Error guardando estado: {:?}", e);
                } else {
                    println!("[Shard] Estado guardado en {}", ShardState::FILE);
                }
            }
            Err(e) => eprintln!("[Shard] Error serializando estado: {:?}", e),
        }
    }

    pub fn load_from_disk(&mut self) {
        match fs::read_to_string(ShardState::FILE) {
            Ok(data) => match serde_json::from_str::<ShardState>(&data) {
                Ok(st) => {
                    self.apply_state(st);
                    println!("[Shard] Estado cargado desde {}", ShardState::FILE);
                }
                Err(e) => eprintln!("[Shard] Error parseando estado: {:?}", e),
            },
            Err(_) => {
                println!("[Shard] No existe estado previo — iniciando Shard limpio");
            }
        }
    }

    fn apply_update(&mut self, empresa_id: &EmpresaId, tarjeta_id: &TarjetaId, monto: u64) -> (u64, u64) {
        let empresa = self.gastos.entry(*empresa_id).or_insert_with(HashMap::new);
        let tarjeta_total_ref = empresa.entry(*tarjeta_id).or_insert(0);

        *tarjeta_total_ref = tarjeta_total_ref.saturating_add(monto);

        let empresa_total = empresa.values().copied().sum();
        let tarjeta_total = *empresa.get(tarjeta_id).unwrap_or(&0);

        (empresa_total, tarjeta_total)
    }
}

// ===============================
//           ACTOR
// ===============================

impl Actor for Shard {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Shard] Iniciado con rol: {:?}", self.role);

        // Autosave cada 5 segundos
        ctx.run_interval(std::time::Duration::from_secs(5), |act, _ctx| {
            act.save_to_disk();
        });

        // Listener TCP
        let listen_addr = "127.0.0.1:4000".to_string();
        spawn_listener(listen_addr, ctx.address().recipient());
    }
}

// ===============================
//        Handlers Actix
// ===============================

impl Handler<UpdateSpending> for Shard {
    type Result = MessageResult<UpdateSpending>;

    fn handle(&mut self, msg: UpdateSpending, _: &mut Context<Self>) -> Self::Result {
        if let Role::Replica = self.role {
            let empresa_total = self.gastos.get(&msg.empresa_id)
                .map(|m| m.values().sum()).unwrap_or(0);
            let tarjeta_total = self.gastos.get(&msg.empresa_id)
                .and_then(|m| m.get(&msg.tarjeta_id).copied())
                .unwrap_or(0);

            return MessageResult(RespuestaUpdate { ok: true, empresa_total, tarjeta_total });
        }

        let (empresa_total, tarjeta_total) =
            self.apply_update(&msg.empresa_id, &msg.tarjeta_id, msg.monto);

        MessageResult(RespuestaUpdate {
            ok: true,
            empresa_total,
            tarjeta_total,
        })
    }
}

impl Handler<QueryEmpresa> for Shard {
    type Result = MessageResult<QueryEmpresa>;

    fn handle(&mut self, msg: QueryEmpresa, _: &mut Context<Self>) -> Self::Result {
        let saldos =
            self.gastos.get(&msg.empresa_id).cloned().unwrap_or_default();
        let total = saldos.values().copied().sum();

        MessageResult(RespuestaQuery {
            saldos_tarjetas: saldos,
            empresa_total: total,
        })
    }
}

impl Handler<TcpLine> for Shard {
    type Result = Option<String>;

    fn handle(&mut self, msg: TcpLine, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Shard] tcp recibido: {}", msg.0);
        let parts: Vec<&str> = msg.0.split_whitespace().collect();
        if parts.is_empty() { return None; }

        match parts[0] {
            "UPDATE" if parts.len() >= 4 => {
                // UPDATE <empresa_id> <tarjeta_id> <monto>
                match (parts[1].parse::<u64>(), parts[2].parse::<u64>()) {
                    (Ok(emp_id), Ok(tar_id)) => {
                        if let Ok(monto) = parts[3].parse::<u64>() {
                            let (empresa_total, tarjeta_total) = self.apply_update(&emp_id, &tar_id, monto);
                            println!("[Shard] UPDATE aplicado: empresa_id={} empresa_total={} tarjeta_id={} tarjeta_total={}", emp_id, empresa_total, tar_id, tarjeta_total);
                        } else {
                            println!("[Shard] UPDATE monto inválido: {}", parts[3]);
                        }
                    }
                    (Err(_), _) => println!("[Shard] UPDATE empresa_id inválido: {}", parts[1]),
                    (_, Err(_)) => println!("[Shard] UPDATE tarjeta_id inválido: {}", parts[2]),
                }
            }
            "SAVE" => {
                addr_clone.do_send(TcpLine("SAVE".into()));
                let _ = write_half.write_all(b"OK saved\n").await;
            }

            "QUERY" if parts.len() >= 2 => {
                match parts[1].parse::<u64>() {
                    Ok(emp_id) => {
                        let saldos = self.gastos.get(&emp_id).cloned().unwrap_or_default();
                        let empresa_total: u64 = saldos.values().copied().sum();
                        println!("[Shard] QUERY empresa_id={} total={} saldos={:?}", emp_id, empresa_total, saldos);
                        return Some(format!("QUERY_RESP empresa_id={} total={} saldos={:?}", emp_id, empresa_total, saldos));
                    }
                    Err(_) => println!("[Shard] QUERY empresa_id inválido: {}", parts[1]),
                }
            }

            // CONSULTAR_EMPRESA <empresa_id>
            "CONSULTAR_EMPRESA" if parts.len() >= 2 => {
                match parts[1].parse::<u64>() {
                    Ok(emp_id) => {
                        let saldos = self.gastos.get(&emp_id).cloned().unwrap_or_default();
                        let empresa_total: u64 = saldos.values().copied().sum();
                        // Devolver una respuesta legible al cliente TCP
                        let resp = format!("CONSULTAR_EMPRESA_RESP empresa_id={} total={} saldos={:?}", emp_id, empresa_total, saldos);
                        println!("[Shard] CONSULTAR_EMPRESA_RESP empresa_id={} total={} saldos={:?}", emp_id, empresa_total, saldos);
                        return Some(resp);
                    }
                    Err(_) => println!("[Shard] CONSULTAR_EMPRESA empresa_id inválido: {}", parts[1]),
                }
            }

            // CONSULTAR_TARJETA <empresa_id> <tarjeta_id>
            "CONSULTAR_TARJETA" if parts.len() >= 3 => {
                match (parts[1].parse::<u64>(), parts[2].parse::<u64>()) {
                    (Ok(emp_id), Ok(tar_id)) => {
                        let saldos = self.gastos.get(&emp_id).cloned().unwrap_or_default();
                        let tarjeta_saldo: u64 = saldos.get(&tar_id).copied().unwrap_or(0);
                        let resp = format!("CONSULTAR_TARJETA_RESP empresa_id={} tarjeta_id={} saldo={}", emp_id, tar_id, tarjeta_saldo);
                        println!("[Shard] CONSULTAR_TARJETA_RESP empresa_id={} tarjeta_id={} saldo={}", emp_id, tar_id, tarjeta_saldo);
                        return Some(resp);
                    }
                    (Err(_), _) => println!("[Shard] CONSULTAR_TARJETA empresa_id inválido: {}", parts[1]),
                    (_, Err(_)) => println!("[Shard] CONSULTAR_TARJETA tarjeta_id inválido: {}", parts[2]),
                }
            }
            _ => println!("[Shard] comando TCP desconocido: {}", msg.0),
        }

        None
    }
}
