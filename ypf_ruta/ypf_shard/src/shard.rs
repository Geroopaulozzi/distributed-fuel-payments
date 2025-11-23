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
        let addr = ctx.address();

        tokio::spawn(async move {
            let listener = match TcpListener::bind(&listen_addr).await {
                Ok(l) => {
                    println!("[Shard TCP] Listening on {}", listen_addr);
                    l
                }
                Err(e) => {
                    eprintln!("[Shard TCP] Bind error {}: {}", listen_addr, e);
                    return;
                }
            };

            loop {
                let (socket, peer) = match listener.accept().await {
                    Ok(x) => x,
                    Err(e) => {
                        eprintln!("[Shard TCP] Accept error: {}", e);
                        continue;
                    }
                };

                let addr_clone = addr.clone();

                tokio::spawn(async move {
                    let (read_half, mut write_half) = socket.into_split();
                    let mut reader = BufReader::new(read_half);
                    let mut line = String::new();

                    loop {
                        line.clear();
                        match reader.read_line(&mut line).await {
                            Ok(0) => {
                                println!("[Shard TCP] Connection closed: {}", peer);
                                break;
                            }
                            Ok(_) => {
                                let cmd = line.trim();
                                let parts: Vec<&str> = cmd.split_whitespace().collect();

                                match parts.get(0).map(|s| *s).unwrap_or("") {

                                    "SAVE" => {
                                        addr_clone.do_send(TcpLine("SAVE".into()));
                                        let _ = write_half.write_all(b"OK saved\n").await;
                                    }

                                    "QUERY" if parts.len() >= 2 => {
                                        if let Ok(emp_id) = parts[1].parse::<u64>() {
                                            match addr_clone.send(QueryEmpresa { empresa_id: emp_id }).await {
                                                Ok(resp) => {
                                                    let body = serde_json::to_string(&resp.saldos_tarjetas).unwrap();
                                                    let out = format!("OK {} {}\n", resp.empresa_total, body);
                                                    let _ = write_half.write_all(out.as_bytes()).await;
                                                }
                                                Err(e) => {
                                                    let _ = write_half.write_all(format!("ERR {}\n", e).as_bytes()).await;
                                                }
                                            }
                                        }
                                    }

                                    "UPDATE" if parts.len() >= 4 => {
                                        if let (Ok(emp), Ok(tar), Ok(monto)) =
                                            (parts[1].parse::<u64>(), parts[2].parse::<u64>(), parts[3].parse::<u64>())
                                        {
                                            match addr_clone.send(UpdateSpending { empresa_id: emp, tarjeta_id: tar, monto }).await {
                                                Ok(resp) => {
                                                    let out = format!("OK {} {}\n", resp.empresa_total, resp.tarjeta_total);
                                                    let _ = write_half.write_all(out.as_bytes()).await;
                                                }
                                                Err(e) => {
                                                    let _ = write_half.write_all(format!("ERR {}\n", e).as_bytes()).await;
                                                }
                                            }
                                        }
                                    }

                                     // CONSULTAR_EMPRESA <empresa_id>
                                    "CONSULTAR_EMPRESA" if parts.len() >= 2 => {
                                        match parts[1].parse::<u64>() {
                                            Ok(emp_id) => {
                                                let saldos = addr_clone.send(QueryEmpresa { empresa_id: emp_id }).await;
                                                match saldos {
                                                    Ok(resp) => {
                                                        let empresa_total = resp.empresa_total;
                                                        let body = serde_json::to_string(&resp.saldos_tarjetas).unwrap();
                                                        let out = format!("CONSULTAR_EMPRESA_RESP empresa_id={} total={} {}\n", emp_id, empresa_total, body);
                                                        println!("[Shard] CONSULTAR_EMPRESA_RESP empresa_id={} total={} saldos={:?}", emp_id, empresa_total, resp.saldos_tarjetas);
                                                        let _ = write_half.write_all(out.as_bytes()).await;
                                                    }
                                                    Err(e) => {
                                                        let _ = write_half.write_all(format!("ERR {}\n", e).as_bytes()).await;
                                                    }
                                                }
                                            }
                                            Err(_) => {
                                                let _ = write_half.write_all(format!("ERR invalid_empresa_id {}\n", parts[1]).as_bytes()).await;
                                            }
                                        }
                                    }

                                    // CONSULTAR_TARJETA <empresa_id> <tarjeta_id>
                                    "CONSULTAR_TARJETA" if parts.len() >= 3 => {
                                        match (parts[1].parse::<u64>(), parts[2].parse::<u64>()) {
                                            (Ok(emp_id), Ok(tar_id)) => {
                                                match addr_clone.send(QueryEmpresa { empresa_id: emp_id }).await {
                                                    Ok(resp) => {
                                                        let tarjeta_saldo: u64 = resp.saldos_tarjetas.get(&tar_id).copied().unwrap_or(0);
                                                        let out = format!("CONSULTAR_TARJETA_RESP empresa_id={} tarjeta_id={} saldo={}\n", emp_id, tar_id, tarjeta_saldo);
                                                        println!("[Shard] CONSULTAR_TARJETA_RESP empresa_id={} tarjeta_id={} saldo={}", emp_id, tar_id, tarjeta_saldo);
                                                        let _ = write_half.write_all(out.as_bytes()).await;
                                                    }
                                                    Err(e) => {
                                                        let _ = write_half.write_all(format!("ERR {}\n", e).as_bytes()).await;
                                                    }
                                                }
                                            }
                                            (Err(_), _) => {
                                                let _ = write_half.write_all(format!("ERR invalid_empresa_id {}\n", parts[1]).as_bytes()).await;
                                            }
                                            (_, Err(_)) => {
                                                let _ = write_half.write_all(format!("ERR invalid_tarjeta_id {}\n", parts[2]).as_bytes()).await;
                                            }
                                        }
                                    }

                                    other => {
                                        let _ = write_half.write_all(format!("ERR unknown {}\n", other).as_bytes()).await;
                                    }
                                }

                                let _ = write_half.flush().await;
                            }
                            Err(e) => {
                                eprintln!("[Shard TCP] Read error {}: {}", peer, e);
                                break;
                            }
                        }
                    }
                });
            }
        });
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

    fn handle(&mut self, msg: TcpLine, _: &mut Context<Self>) -> Self::Result {
        match msg.0.trim() {
            "SAVE" => {
                self.save_to_disk();
                return Some("OK saved".to_string());
            }
            _ => {}
        }

        None
    }
}