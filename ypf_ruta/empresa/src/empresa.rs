use actix::prelude::*;
use std::collections::HashMap;
use ypf_tcp::{TcpLine, tcp_send};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TarjetaInfo {
    pub tarjeta_id: String,
    pub limite_individual: u64,
    pub saldo_local: u64,
}

// ================== Mensajes ==================
#[derive(Message)]
#[rtype(result = "()")]
pub struct SendTcp {
    pub host: String,
    pub line: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct PrintState;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarSaldoEmpresa;

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarSaldoTarjeta {
    pub tarjeta_id: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CambiarLimiteEmpresa {
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CambiarLimiteTarjeta {
    pub tarjeta_id: String,
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct OrdenarCargaCombustible {
    pub tarjeta_id: String,
    pub estacion_id: String,
    pub monto: u64,
}

// ================== Actor Empresa ==================
pub struct Empresa {
    pub empresa_id: u64,
    pub nombre: String,
    pub limite_empresa: u64,
    pub tarjetas: HashMap<String, TarjetaInfo>,
    pub estaciones: Vec<String>,
}

impl Empresa {
    pub fn new(
        empresa_id: u64,
        nombre: String,
        limite_empresa: u64,
        tarjetas: HashMap<String, TarjetaInfo>,
    ) -> Self {
        Self {
            empresa_id,
            nombre,
            limite_empresa,
            tarjetas,
            estaciones: Vec::new(),
        }
    }

    pub fn start_from_json(json: &str) -> Result<Empresa, serde_json::Error> {
        #[derive(Deserialize)]
        struct EmpresaConfig {
            empresa_id: u64,
            nombre: String,
            limite_empresa: u64,
            tarjetas: Vec<TarjetaInfo>,
            estaciones: Option<Vec<String>>,
        }

        let cfg: EmpresaConfig = serde_json::from_str(json)?;

        let mut tarjetas_map = HashMap::new();
        for t in cfg.tarjetas.into_iter() {
            tarjetas_map.insert(t.tarjeta_id.clone(), t);
        }

        Ok(Empresa {
            empresa_id: cfg.empresa_id,
            nombre: cfg.nombre,
            limite_empresa: cfg.limite_empresa,
            tarjetas: tarjetas_map,
            estaciones: cfg.estaciones.unwrap_or_default(),
        })
    }

    // ================== Lector de terminal ==================
    fn spawn_terminal_reader(dest: Recipient<TcpLine>) {
        use tokio::io::{AsyncBufReadExt, BufReader};
        use tokio::sync::mpsc;

        let (tx, mut rx) = mpsc::unbounded_channel::<String>();

        actix_rt::spawn(async move {
            while let Some(line) = rx.recv().await {
                let _ = dest.do_send(TcpLine(line));
            }
        });

        tokio::spawn(async move {
            let stdin = tokio::io::stdin();
            let mut reader = BufReader::new(stdin).lines();
            while let Ok(Some(line)) = reader.next_line().await {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
    }
}

impl Actor for Empresa {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Empresa {}] Actor iniciado.", self.empresa_id);

        // Spawn lector de terminal
        Self::spawn_terminal_reader(ctx.address().recipient());

        // Host TCP donde escuchará
        let port = 4300u16.saturating_add(self.empresa_id as u16);
        let listener_host = format!("127.0.0.1:{}", port);

        // Lanza el listener igual que Estacion
        let _ = ypf_tcp::spawn_listener(listener_host, ctx.address().recipient());
    }
}

// ================== Handler TCP ==================
impl Handler<TcpLine> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: TcpLine, ctx: &mut Context<Self>) {
        let line = msg.0.trim();
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() { return; }

        match parts[0].to_uppercase().as_str() {
            "PRINT" => ctx.address().do_send(PrintState),
            "CONSULTAR_EMPRESA" => ctx.address().do_send(ConsultarSaldoEmpresa),
            "CONSULTAR_TARJETA" if parts.len() >= 2 => {
                ctx.address().do_send(ConsultarSaldoTarjeta { tarjeta_id: parts[1].to_string() });
            }
            "CAMBIAR_LIMITE_EMPRESA" if parts.len() >= 2 => {
                if let Ok(n) = parts[1].parse::<u64>() {
                    ctx.address().do_send(CambiarLimiteEmpresa { nuevo_limite: n });
                }
            }
            "CAMBIAR_LIMITE_TARJETA" if parts.len() >= 3 => {
                if let Ok(n) = parts[2].parse::<u64>() {
                    ctx.address().do_send(CambiarLimiteTarjeta {
                        tarjeta_id: parts[1].to_string(),
                        nuevo_limite: n,
                    });
                }
            }
            "TCP" if parts.len() >= 3 => {
                let host = parts[1].to_string();
                let mensaje = parts[2..].join(" ");
                ctx.address().do_send(SendTcp { host, line: mensaje });
            }
            _ => println!("[Empresa {}] Comando desconocido: {}", self.empresa_id, line),
        }
    }
}

// ================== Handlers Lógicos ==================
impl Handler<PrintState> for Empresa {
    type Result = ();

    fn handle(&mut self, _msg: PrintState, _ctx: &mut Context<Self>) {
        println!("=== Estado Empresa {} ===", self.empresa_id);
        println!("Límite empresa: {}", self.limite_empresa);
        println!("Tarjetas: {:?}", self.tarjetas);
        println!("============================");
    }
}

impl Handler<CambiarLimiteEmpresa> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: CambiarLimiteEmpresa, ctx: &mut Context<Self>) {
        self.limite_empresa = msg.nuevo_limite;
        println!("[Empresa {}] Nuevo límite empresa = {}", self.empresa_id, msg.nuevo_limite);

        // Notificar a las estaciones conocidas vía TCP
        let line = format!("CAMBIAR_LIMITE_EMPRESA {} {}", self.empresa_id, msg.nuevo_limite);
        for host in self.estaciones.clone().into_iter() {
            ctx.address().do_send(SendTcp { host, line: line.clone() });
        }
    }
}



// Al cambiar el límite de una tarjeta, también notificar a las estaciones vía TCP
impl Handler<CambiarLimiteTarjeta> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: CambiarLimiteTarjeta, ctx: &mut Context<Self>) {
        // Actualizar estado local si existe
        if let Some(t) = self.tarjetas.get_mut(&msg.tarjeta_id) {
            t.limite_individual = msg.nuevo_limite;
            println!("[Empresa {}] Nuevo límite tarjeta {} = {}", self.empresa_id, msg.tarjeta_id, msg.nuevo_limite);
        } else {
            println!("[Empresa {}] Tarjeta {} no encontrada", self.empresa_id, msg.tarjeta_id);
        }

        // Enviar a estaciones conocidas
        let line = format!("CAMBIAR_LIMITE_TARJETA {} {}", msg.tarjeta_id, msg.nuevo_limite);
        for host in self.estaciones.clone().into_iter() {
            ctx.address().do_send(SendTcp { host, line: line.clone() });
        }
    }
}

impl Handler<ConsultarSaldoEmpresa> for Empresa {
    type Result = ();

    fn handle(&mut self, _msg: ConsultarSaldoEmpresa, _ctx: &mut Context<Self>) {
        println!("=== Saldo Empresa {} ===", self.empresa_id);
        println!("Límite empresa: {}", self.limite_empresa);
        println!("Tarjetas: {:?}", self.tarjetas);
        println!("========================");
    }
}

impl Handler<ConsultarSaldoTarjeta> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: ConsultarSaldoTarjeta, _ctx: &mut Context<Self>) {
        if let Some(t) = self.tarjetas.get(&msg.tarjeta_id) {
            println!("[Empresa {}] Saldo tarjeta {} = {}", self.empresa_id, msg.tarjeta_id, t.saldo_local);
        } else {
            println!("[Empresa {}] Tarjeta {} no encontrada", self.empresa_id, msg.tarjeta_id);
        }
    }
}

impl Handler<SendTcp> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: SendTcp, _ctx: &mut Context<Self>) {
        let host = msg.host.clone();
        let line = msg.line.clone();

        actix_rt::spawn(async move {
            match tcp_send(&host, &line).await {
                Ok(resp) => println!("[Empresa] TCP send OK: {}", resp),
                Err(e) => println!("[Empresa] TCP send error: {}", e),
            }
        });
    }
}
