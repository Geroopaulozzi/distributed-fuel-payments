use actix::prelude::*;
use std::collections::HashMap;
use ypf_tcp::TcpLine;

pub type TarjetaId = String;
pub type EmpresaId = String;

/// Rol del nodo shard. Hardcodeado por ahora.
#[derive(Debug, Clone, Copy)]
pub enum Role {
    Master,
    Replica,
}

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

pub struct Shard {
    pub role: Role,
    /// gastos[empresa_id][tarjeta_id] = monto acumulado
    gastos: HashMap<EmpresaId, HashMap<TarjetaId, u64>>,
}

impl Shard {
    pub fn new(role: Role) -> Self {
        Self {
            role,
            gastos: HashMap::new(),
        }
    }

    fn apply_update(&mut self, empresa_id: &EmpresaId, tarjeta_id: &TarjetaId, monto: u64) -> (u64, u64) {
        let empresa = self.gastos.entry(empresa_id.clone()).or_insert_with(HashMap::new);
        {
            let tarjeta_total_ref = empresa.entry(tarjeta_id.clone()).or_insert(0);
            *tarjeta_total_ref = tarjeta_total_ref.saturating_add(monto);
        }
        let empresa_total = empresa.values().copied().sum();
        let tarjeta_total = empresa.get(tarjeta_id).copied().unwrap_or(0);
        (empresa_total, tarjeta_total)
    }
}

impl Actor for Shard {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Shard] Iniciado con rol: {:?}", self.role);

        // arrancar listener TCP que reenvía líneas a este actor
        let listen_addr = "127.0.0.1:4000".to_string();
        ypf_tcp::spawn_listener(listen_addr, ctx.address().recipient());
    }
}

impl Handler<UpdateSpending> for Shard {
    type Result = MessageResult<UpdateSpending>;

    fn handle(&mut self, msg: UpdateSpending, _ctx: &mut Context<Self>) -> Self::Result {
        if let Role::Replica = self.role {
            let empresa_total = self.gastos.get(&msg.empresa_id)
                .map(|m| m.values().copied().sum()).unwrap_or(0);
            let tarjeta_total = self.gastos.get(&msg.empresa_id)
                .and_then(|m| m.get(&msg.tarjeta_id).copied()).unwrap_or(0);
            let resp = RespuestaUpdate { ok: true, empresa_total, tarjeta_total };
            return MessageResult(resp);
        }

        let (empresa_total, tarjeta_total) = self.apply_update(&msg.empresa_id, &msg.tarjeta_id, msg.monto);
        let resp = RespuestaUpdate { ok: true, empresa_total, tarjeta_total };
        MessageResult(resp)
    }
}

impl Handler<QueryEmpresa> for Shard {
    type Result = MessageResult<QueryEmpresa>;

    fn handle(&mut self, msg: QueryEmpresa, _ctx: &mut Context<Self>) -> Self::Result {
        let saldos = self.gastos.get(&msg.empresa_id)
            .cloned()
            .unwrap_or_else(HashMap::new);
        let empresa_total = saldos.values().copied().sum();
        let resp = RespuestaQuery {
            saldos_tarjetas: saldos,
            empresa_total,
        };
        MessageResult(resp)
    }
}

impl Handler<TcpLine> for Shard {
    type Result = ();

    fn handle(&mut self, msg: TcpLine, _ctx: &mut Context<Self>) {
        println!("[Shard] tcp recibido: {}", msg.0);
        let parts: Vec<&str> = msg.0.split_whitespace().collect();
        if parts.is_empty() {
            return;
        }
        match parts[0] {
            // formato: UPDATE <empresa_id> <tarjeta_id> <monto>
            "UPDATE" if parts.len() >= 4 => {
                let empresa = parts[1].to_string();
                let tarjeta = parts[2].to_string();
                if let Ok(monto) = parts[3].parse::<u64>() {
                    let (empresa_total, tarjeta_total) = self.apply_update(&empresa, &tarjeta, monto);
                    println!(
                        "[Shard] UPDATE aplicado: empresa_total={} tarjeta_total={}",
                        empresa_total, tarjeta_total
                    );
                } else {
                    println!("[Shard] UPDATE monto inválido: {}", parts[3]);
                }
            }
            // formato: QUERY <empresa_id>
            "QUERY" if parts.len() >= 2 => {
                let empresa = parts[1].to_string();
                let saldos = self.gastos.get(&empresa).cloned().unwrap_or_else(HashMap::new);
                let empresa_total = saldos.values().copied().sum::<u64>();
                println!(
                    "[Shard] QUERY empresa={} total={} saldos={:?}",
                    empresa, empresa_total, saldos
                );
            }
            _ => {
                println!("[Shard] comando TCP desconocido: {}", msg.0);
            }
        }
    }
}