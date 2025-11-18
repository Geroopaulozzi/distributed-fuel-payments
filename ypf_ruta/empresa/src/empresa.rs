use actix::prelude::*;
use std::collections::HashMap;
use serde::{Deserialize, Serialize};
use ypf_estacion::estacion::Estacion;
use ypf_gateway::gateway_mock::Gateway;
use serde_json;

pub type TarjetaId = String;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TarjetaInfo {
    pub tarjeta_id: TarjetaId,
    pub limite_individual: u64,
    pub saldo_local: u64,
}

// ============ Mensajes de entrada hacia Empresa =============

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarSaldoEmpresa;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarSaldoTarjeta {
    pub tarjeta_id: TarjetaId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CambiarLimiteEmpresa {
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CambiarLimiteTarjeta {
    pub tarjeta_id: TarjetaId,
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct OrdenarCargaCombustible {
    pub tarjeta_id: TarjetaId,
    pub estacion_id: String,
    pub monto: u64,
}


// ============ Respuestas desde Shard =============

#[derive(Message)]
#[rtype(result = "()")]
pub struct RespuestaShardSaldoEmpresa {
    pub saldos_tarjetas: HashMap<TarjetaId, u64>,
}


// ============ Respuestas desde Estación =============

#[derive(Message)]
#[rtype(result = "()")]
pub struct RespuestaEstacionCarga {
    pub tarjeta_id: TarjetaId,
    pub ok: bool,
    pub monto: u64,
}

// ============ Handlers =============
// Debug
#[derive(Message)]
#[rtype(result = "()")]
pub struct PrintState;

pub struct Empresa {
    pub empresa_id: String,
    pub nombre: String,

    pub limite_empresa: u64,

    pub tarjetas: HashMap<TarjetaId, TarjetaInfo>,

    pub estaciones: HashMap<String, Addr<Estacion>>,
 /*    pub shard: Addr<crate::actors::shard::Shard>, */

    pub saldos_tarjetas_shard: HashMap<TarjetaId, u64>,
}

impl Empresa {
    pub fn new(
        empresa_id: String,
        nombre: String,
        limite_empresa: u64,
        tarjetas: HashMap<TarjetaId, TarjetaInfo>,
        estaciones: HashMap<String, Addr<Estacion>>,
        /* shard: Addr<crate::actors::shard::Shard>, */
    ) -> Self {
        Empresa {
            empresa_id,
            nombre,
            limite_empresa,
            tarjetas,
            estaciones,
            /* shard, */
            saldos_tarjetas_shard: HashMap::new(),
        }
    }

    /// Crea y arranca un actor `Empresa` a partir de un JSON con la forma:
    /// {
    ///   "empresa_id": "empresa_123",
    ///   "nombre": "ACME S.A.",
    ///   "limite_empresa": 50000,
    ///   "estaciones": ["est1","est2"],
    ///   "tarjetas": [ { tarjeta_id, limite_individual, saldo_local }, ... ]
    /// }
    pub fn start_from_json(json: &str) -> Result<Addr<Empresa>, serde_json::Error> {
        #[derive(serde::Deserialize)]
        struct EmpresaConfig {
            empresa_id: String,
            nombre: String,
            limite_empresa: u64,
            estaciones: Vec<String>,
            tarjetas: Vec<TarjetaInfo>,
        }

        let cfg: EmpresaConfig = serde_json::from_str(json)?;

        // Crear estaciones: asignamos IDs numéricos secuenciales y creamos un Gateway por estación.
        let mut estaciones_map: HashMap<String, Addr<Estacion>> = HashMap::new();
        for (idx, est_name) in cfg.estaciones.iter().enumerate() {
            let gw = Gateway.start();
            let est = Estacion::new((idx as u64) + 1, gw).start();
            estaciones_map.insert(est_name.clone(), est);
        }

        // Crear mapa de tarjetas
        let mut tarjetas_map: HashMap<TarjetaId, TarjetaInfo> = HashMap::new();
        for t in cfg.tarjetas.into_iter() {
            tarjetas_map.insert(t.tarjeta_id.clone(), t);
        }

        let empresa = Empresa::new(
            cfg.empresa_id,
            cfg.nombre,
            cfg.limite_empresa,
            tarjetas_map,
            estaciones_map,
            /* shard */
        );

        Ok(empresa.start())
    }
}

impl Actor for Empresa {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Empresa {}] Actor iniciado", self.empresa_id);
    }
}

impl Handler<ConsultarSaldoEmpresa> for Empresa {
    type Result = ();

    fn handle(&mut self, _msg: ConsultarSaldoEmpresa, _ctx: &mut Context<Self>) {
        println!("[Empresa {}] Consultando saldo global...", self.empresa_id);
/*         println!("[Empresa {}] Pidiendo saldo global al shard…", self.empresa_id);
        self.shard.do_send(ConsultarSaldoEmpresa); */
    }
}

 impl Handler<ConsultarSaldoTarjeta> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: ConsultarSaldoTarjeta, _ctx: &mut Context<Self>) {
/*         println!(
            "[Empresa {}] Pidiendo saldo tarjeta {} al shard…",
            self.empresa_id, msg.tarjeta_id
        );
        self.shard.do_send(msg); */
    }
}

impl Handler<CambiarLimiteEmpresa> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: CambiarLimiteEmpresa, _ctx: &mut Context<Self>) {
/*         self.limite_empresa = msg.nuevo_limite;

        println!(
            "[Empresa {}] Nuevo límite empresa = {}. Enviando a estaciones…",
            self.empresa_id, msg.nuevo_limite
        );

        for (_id, est) in &self.estaciones {
            est.do_send(CambiarLimiteEmpresa {
                nuevo_limite: msg.nuevo_limite,
            });
        } */
    }
}
 impl Handler<CambiarLimiteTarjeta> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: CambiarLimiteTarjeta, _ctx: &mut Context<Self>) {
 /*        if let Some(tarjeta) = self.tarjetas.get_mut(&msg.tarjeta_id) {
            tarjeta.limite_individual = msg.nuevo_limite;

            println!(
                "[Empresa {}] Límite tarjeta {} actualizado.",
                self.empresa_id, msg.tarjeta_id
            );

            for (_id, est) in &self.estaciones {
                est.do_send(CambiarLimiteTarjeta {
                    tarjeta_id: msg.tarjeta_id,
                    nuevo_limite: msg.nuevo_limite,
                });
            }
        } else {
            println!(
                "[Empresa {}] Tarjeta {} no existe.",
                self.empresa_id, msg.tarjeta_id
            );
        } */
    }
}
 
impl Handler<OrdenarCargaCombustible> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: OrdenarCargaCombustible, _ctx: &mut Context<Self>) {
/*         println!(
            "[Empresa {}] Mandando a cargar tarjeta {} en estación {} por {}...",
            self.empresa_id, msg.tarjeta_id, msg.estacion_id, msg.monto
        );

        if let Some(estacion) = self.estaciones.get(&msg.estacion_id) {
            estacion.do_send(msg);
        } else {
            println!("[Empresa] Estación {} no existe.", msg.estacion_id);
        } */
    }
}

impl Handler<RespuestaShardSaldoEmpresa> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: RespuestaShardSaldoEmpresa, _ctx: &mut Context<Self>) {
/*         self.saldos_tarjetas_shard = msg.saldos_tarjetas;
        println!("[Empresa {}] Saldos actualizados desde shard.", self.empresa_id); */
    }
}

impl Handler<RespuestaEstacionCarga> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: RespuestaEstacionCarga, _ctx: &mut Context<Self>) {
/*         if msg.ok {
            if let Some(tarjeta) = self.tarjetas.get_mut(&msg.tarjeta_id) {
                tarjeta.saldo_local += msg.monto;
            }
            println!(
                "[Empresa {}] Carga OK para tarjeta {} (+{}).",
                self.empresa_id, msg.tarjeta_id, msg.monto
            );
        } else {
            println!(
                "[Empresa {}] Carga DENEGADA para tarjeta {}.",
                self.empresa_id, msg.tarjeta_id
            );
        } */
    }
}

impl Handler<PrintState> for Empresa {
    type Result = ();

    fn handle(&mut self, _msg: PrintState, _ctx: &mut Context<Self>) {
        println!("=== Estado Empresa {} ===", self.empresa_id);
        println!("Límite empresa: {}", self.limite_empresa);
        println!("Tarjetas: {:?}", self.tarjetas);
        println!("Saldos shard cache: {:?}", self.saldos_tarjetas_shard);
        println!("============================");
    }
}
