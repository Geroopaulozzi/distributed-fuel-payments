use actix::prelude::*;
use std::collections::HashMap;
use ypf_estacion::estacion::EstacionId;
use ypf_tcp::{TcpLine, TcpClient};
use tokio::time::{timeout, Duration};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TarjetaInfo {
    pub tarjeta_id: u64,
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
    pub tarjeta_id: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CambiarLimiteEmpresa {
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ApplyLimiteEmpresa {
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ApplyLimiteTarjeta {
    pub tarjeta_id: u64,
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CambiarLimiteTarjeta {
    pub tarjeta_id: u64,
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct OrdenarCargaCombustible {
    pub tarjeta_id: u64,
    pub estacion_id: String,
    pub monto: u64,
}
#[derive(Message)]
#[rtype(result = "()")]
pub struct EstacionesOnline;

// ================== Actor Empresa ==================
#[derive(Debug)]
pub struct Empresa {
    pub empresa_id: u64,
    pub nombre: String,
    pub limite_empresa: u64,
    pub tarjetas: HashMap<u64, TarjetaInfo>,
    pub estaciones: HashMap<EstacionId, String>,
    pub json_path: String,
    pub conexiones: HashMap<String, TcpClient>,
}

impl Empresa {
    pub fn new(
        empresa_id: u64,
        nombre: String,
        limite_empresa: u64,
        tarjetas: HashMap<u64, TarjetaInfo>,
        estaciones: HashMap<EstacionId, String>,
        json_path: String,
    ) -> Self {
        Self {
            empresa_id,
            nombre,
            limite_empresa,
            tarjetas,
            estaciones,
            json_path,
            conexiones: HashMap::new(),
        }
    }

    pub fn start_from_json(json: &str, path: &str) -> Result<Empresa, serde_json::Error> {
        use serde::Deserialize;

        #[derive(Deserialize)]
        struct EmpresaConfigRaw {
            empresa_id: u64,
            nombre: String,
            limite_empresa: u64,
            tarjetas: Vec<RawTarjeta>,
            estaciones: Option<HashMap<String, String>>,
        }

        #[derive(Deserialize)]
        struct RawTarjeta {
            tarjeta_id: serde_json::Value,
            limite_individual: u64,
            saldo_local: u64,
        }

        // Parsear JSON
        let cfg: EmpresaConfigRaw = serde_json::from_str(json)?;

        // Parsear tarjetas
        let mut tarjetas_map = HashMap::new();
        for t in cfg.tarjetas.into_iter() {
            let tid = match t.tarjeta_id {
                serde_json::Value::Number(ref n) => n.as_u64().ok_or_else(|| {
                    serde_json::Error::io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "tarjeta_id number out of range",
                    ))
                })?,
                serde_json::Value::String(ref s) => s.parse::<u64>().map_err(|e| {
                    serde_json::Error::io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("invalid tarjeta_id '{s}' : {e}"),
                    ))
                })?,
                _ => {
                    return Err(serde_json::Error::io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "tarjeta_id must be string or number",
                    )))
                }
            };

            tarjetas_map.insert(
                tid,
                TarjetaInfo {
                    tarjeta_id: tid,
                    limite_individual: t.limite_individual,
                    saldo_local: t.saldo_local,
                },
            );
        }

        // Parsear estaciones como HashMap<u64, String>
        let estaciones_map: HashMap<u64, String> = cfg
            .estaciones
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(k, v)| match k.parse::<u64>() {
                Ok(id) => Some((id, v)),
                Err(e) => {
                    eprintln!("[Empresa] estación_id inválido en JSON: {k} ({e})");
                    None
                }
            })
            .collect();

        Ok(Empresa::new(
            cfg.empresa_id,
            cfg.nombre,
            cfg.limite_empresa,
            tarjetas_map,
            estaciones_map,
            path.to_string(),
        ))
    }

    fn save_to_json(&self) {
        #[derive(serde::Serialize)]
        struct RawTarjeta {
            tarjeta_id: u64,
            limite_individual: u64,
            saldo_local: u64,
        }

        #[derive(serde::Serialize)]
        struct EmpresaConfigRaw {
            empresa_id: u64,
            nombre: String,
            limite_empresa: u64,
            tarjetas: Vec<RawTarjeta>,
            estaciones: HashMap<String, String>,
        }

        let tarjetas: Vec<RawTarjeta> = self
            .tarjetas
            .values()
            .map(|t| RawTarjeta {
                tarjeta_id: t.tarjeta_id,
                limite_individual: t.limite_individual,
                saldo_local: t.saldo_local,
            })
            .collect();

        let estaciones: HashMap<String, String> = self
            .estaciones
            .iter()
            .map(|(id, host)| (id.to_string(), host.clone()))
            .collect();

        let cfg = EmpresaConfigRaw {
            empresa_id: self.empresa_id,
            nombre: self.nombre.clone(),
            limite_empresa: self.limite_empresa,
            tarjetas,
            estaciones,
        };

        if let Ok(json) = serde_json::to_string_pretty(&cfg) {
            if let Err(e) = std::fs::write(self.json_path.clone(), json) {
                eprintln!(
                    "[Empresa] Error escribiendo JSON en {}: {}",
                    self.json_path, e
                );
            }
        }
    }

    // ================== Lector de terminal ==================
    fn spawn_terminal_reader(dest: Recipient<TcpLine>) {
        use tokio::io::{AsyncBufReadExt, BufReader};
        use tokio::sync::mpsc;

        let (tx, mut rx) = mpsc::unbounded_channel::<String>();

        actix_rt::spawn(async move {
            while let Some(line) = rx.recv().await {
                dest.do_send(TcpLine(line));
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
        let listener_host = format!("127.0.0.1:{port}");

        // Lanza el listener igual que Estacion
        ypf_tcp::spawn_listener(listener_host, ctx.address().recipient());
    }
}

// ================== Handler TCP ==================
impl Handler<TcpLine> for Empresa {
    type Result = Option<String>;

    fn handle(&mut self, msg: TcpLine, ctx: &mut Context<Self>) -> Self::Result {
        let line = msg.0.trim();
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() {
            return None;
        }

        match parts[0].to_uppercase().as_str() {
            "PRINT" => ctx.address().do_send(PrintState),
            "CONSULTAR_EMPRESA" => {
                if parts.len() >= 2 {
                    // con host explícito
                    let host = parts[1].to_string();
                    let line = format!("CONSULTAR_EMPRESA {}", self.empresa_id);
                    ctx.address().do_send(SendTcp { host, line });
                } else {
                    // Sin host → usar host por defecto
                    let host = "127.0.0.1:4003".to_string();
                    let line = format!("CONSULTAR_EMPRESA {}", self.empresa_id);
                    ctx.address().do_send(SendTcp { host, line });
                }
            }
            "CONSULTAR_TARJETA" => {
                if parts.len() >= 3 {
                    // Remota: host explícito
                    let host = parts[1].to_string();
                    match parts[2].parse::<u64>() {
                        Ok(tid) => {
                            let line = format!("CONSULTAR_TARJETA {} {}", self.empresa_id, tid);
                            ctx.address().do_send(SendTcp { host, line });
                        }
                        Err(_) => println!(
                            "[Empresa {}] CONSULTAR_TARJETA: tarjeta_id inválida: {}",
                            self.empresa_id, parts[2]
                        ),
                    }
                } else if parts.len() >= 2 {
                    // Sin host → usar host por defecto
                    match parts[1].parse::<u64>() {
                        Ok(tid) => {
                            let host = "127.0.0.1:4003".to_string();
                            let line = format!("CONSULTAR_TARJETA {} {}", self.empresa_id, tid);
                            ctx.address().do_send(SendTcp { host, line });
                        }
                        Err(_) => println!(
                            "[Empresa {}] CONSULTAR_TARJETA: tarjeta_id inválida: {}",
                            self.empresa_id, parts[1]
                        ),
                    }
                } else {
                    println!(
                        "[Empresa {}] CONSULTAR_TARJETA: formato inválido",
                        self.empresa_id
                    );
                }
            }

            "CAMBIAR_LIMITE_EMPRESA" if parts.len() >= 2 => {
                if let Ok(n) = parts[1].parse::<u64>() {
                    ctx.address()
                        .do_send(CambiarLimiteEmpresa { nuevo_limite: n });
                }
            }
            "CAMBIAR_LIMITE_TARJETA" if parts.len() >= 3 => match parts[1].parse::<u64>() {
                Ok(tid) => {
                    if let Ok(n) = parts[2].parse::<u64>() {
                        ctx.address().do_send(CambiarLimiteTarjeta {
                            tarjeta_id: tid,
                            nuevo_limite: n,
                        });
                    } else {
                        println!(
                            "[Empresa {}] CAMBIAR_LIMITE_TARJETA: nuevo_limite inválido: {}",
                            self.empresa_id, parts[2]
                        );
                    }
                }
                Err(_) => println!(
                    "[Empresa {}] CAMBIAR_LIMITE_TARJETA: tarjeta_id inválida: {}",
                    self.empresa_id, parts[1]
                ),
            },
            "TCP" if parts.len() >= 3 => {
                let host = parts[1].to_string();
                let mensaje = parts[2..].join(" ");
                ctx.address().do_send(SendTcp {
                    host,
                    line: mensaje,
                });
            }
            "CARGAR_VEHICULO" if parts.len() >= 5 => {
                // Formato: CARGAR_VEHICULO <estacion_id> <surtidor_id> <tarjeta_id> <monto>
                let estacion_id_str = parts[1];
                let surtidor_id_str = parts[2];
                let tarjeta_id_str = parts[3];
                let monto_str = parts[4];

                let estacion_id: EstacionId = match estacion_id_str.parse() {
                    Ok(id) => id,
                    Err(_) => {
                        println!(
                            "[Empresa {}] CARGAR_VEHICULO: estacion_id inválido: {}",
                            self.empresa_id, estacion_id_str
                        );
                        return None;
                    }
                };

                let surtidor_id: u64 = match surtidor_id_str.parse() {
                    Ok(id) => id,
                    Err(_) => {
                        println!(
                            "[Empresa {}] CARGAR_VEHICULO: surtidor_id inválido: {}",
                            self.empresa_id, surtidor_id_str
                        );
                        return None;
                    }
                };

                let tarjeta_id: u64 = match tarjeta_id_str.parse() {
                    Ok(id) => id,
                    Err(_) => {
                        println!(
                            "[Empresa {}] CARGAR_VEHICULO: tarjeta_id inválido: {}",
                            self.empresa_id, tarjeta_id_str
                        );
                        return None;
                    }
                };

                let monto: u64 = match monto_str.parse() {
                    Ok(m) => m,
                    Err(_) => {
                        println!(
                            "[Empresa {}] CARGAR_VEHICULO: monto inválido: {}",
                            self.empresa_id, monto_str
                        );
                        return None;
                    }
                };

                if let Some(host) = self.estaciones.get(&estacion_id) {
                    let line = format!("NUEVO_VEHICULO {surtidor_id} {tarjeta_id} {monto}",);

                    ctx.address().do_send(SendTcp {
                        host: host.clone(),
                        line,
                    });
                } else {
                    println!(
                        "[Empresa {}] CARGAR_VEHICULO: estación {} no conocida en self.estaciones",
                        self.empresa_id, estacion_id
                    );
                }
            }
            "ONLINE" => {
                ctx.address().do_send(EstacionesOnline);
            }
            _ => println!(
                "[Empresa {}] Comando desconocido: {}",
                self.empresa_id, line
            ),
        }

        None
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
        let estaciones: Vec<String> = self.estaciones.values().cloned().collect();
        let empresa_id = self.empresa_id;
        let nuevo = msg.nuevo_limite;
        let addr = ctx.address();

        println!(
            "[Empresa {}] Iniciando 2PC para nuevo límite = {}",
            self.empresa_id, nuevo
        );

        // Sacamos del pool las conexiones a estas estaciones
        let mut conexiones_para_2pc = HashMap::new();
        for host in estaciones.iter() {
            if let Some(cli) = self.conexiones.remove(host) {
                conexiones_para_2pc.insert(host.clone(), cli);
            }
        }

        ctx.spawn(
            two_phase_commit_empresa(conexiones_para_2pc, estaciones.clone(), empresa_id, nuevo)
                .into_actor(self)
                .map(move |(nuevas_conexiones, ok), act, _ctx| {
                    // Devolvemos las conexiones actualizadas al pool
                    for (h, cli) in nuevas_conexiones {
                        act.conexiones.insert(h, cli);
                    }

                    if ok {
                        addr.do_send(ApplyLimiteEmpresa {
                            nuevo_limite: nuevo,
                        });
                        println!(
                            "[Empresa {empresa_id}] 2PC COMMIT aplicado localmente (enviar APPLY)"
                        );
                    } else {
                        println!(
                            "[Empresa {empresa_id}] 2PC ABORT, no se aplica el cambio localmente"
                        );
                    }
                }),
        );
    }
}

impl Handler<CambiarLimiteTarjeta> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: CambiarLimiteTarjeta, ctx: &mut Context<Self>) {
        let estaciones: Vec<String> = self.estaciones.values().cloned().collect();

        let empresa_id = self.empresa_id;
        let tarjeta_id = msg.tarjeta_id;
        let nuevo = msg.nuevo_limite;
        let addr = ctx.address();

        println!(
            "[Empresa {empresa_id}] Iniciando 2PC para tarjeta {tarjeta_id} nuevo límite = {nuevo}"
        );

        // Sacamos del pool las conexiones a estas estaciones
        let mut conexiones_para_2pc = HashMap::new();
        for host in estaciones.iter() {
            if let Some(cli) = self.conexiones.remove(host) {
                conexiones_para_2pc.insert(host.clone(), cli);
            }
        }

        ctx.spawn(
            two_phase_commit_tarjeta(
                conexiones_para_2pc,
                estaciones.clone(),
                empresa_id,
                tarjeta_id,
                nuevo,
            )
                .into_actor(self)
                .map(move |(nuevas_conexiones, ok), act, _ctx| {
                    for (h, cli) in nuevas_conexiones {
                        act.conexiones.insert(h, cli);
                    }

                    if ok {
                        addr.do_send(ApplyLimiteTarjeta {
                            tarjeta_id,
                            nuevo_limite: nuevo,
                        });
                        println!(
                            "[Empresa {empresa_id}] 2PC COMMIT tarjeta {tarjeta_id} aplicado localmente"
                        );
                    } else {
                        println!(
                            "[Empresa {empresa_id}] 2PC ABORT tarjeta {tarjeta_id}, no se aplica localmente"
                        );
                    }
                }),
        );
    }
}

impl Handler<ApplyLimiteTarjeta> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: ApplyLimiteTarjeta, ctx: &mut Context<Self>) {
        if let Some(t) = self.tarjetas.get_mut(&msg.tarjeta_id) {
            t.limite_individual = msg.nuevo_limite;
            println!(
                "[Empresa {}] Nuevo límite tarjeta {} = {} (APPLY)",
                self.empresa_id, msg.tarjeta_id, msg.nuevo_limite
            );
        } else {
            println!(
                "[Empresa {}] Tarjeta {} no encontrada en APPLY",
                self.empresa_id, msg.tarjeta_id
            );
        }

        let line = format!(
            "CAMBIAR_LIMITE_TARJETA {} {}",
            msg.tarjeta_id, msg.nuevo_limite
        );

        for host in self.estaciones.values().cloned() {
            ctx.address().do_send(SendTcp {
                host,
                line: line.clone(),
            });
        }

        self.save_to_json();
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
            println!(
                "[Empresa {}] Saldo tarjeta {} = {}",
                self.empresa_id, msg.tarjeta_id, t.saldo_local
            );
        } else {
            println!(
                "[Empresa {}] Tarjeta {} no encontrada",
                self.empresa_id, msg.tarjeta_id
            );
        }
    }
}

impl Handler<ApplyLimiteEmpresa> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: ApplyLimiteEmpresa, ctx: &mut Context<Self>) {
        self.limite_empresa = msg.nuevo_limite;
        println!(
            "[Empresa {}] Nuevo límite empresa aplicado (COMMIT) = {}",
            self.empresa_id, msg.nuevo_limite
        );

        let line = format!(
            "CAMBIAR_LIMITE_EMPRESA {} {}",
            self.empresa_id, msg.nuevo_limite
        );

        for host in self.estaciones.values().cloned() {
            ctx.address().do_send(SendTcp {
                host,
                line: line.clone(),
            });
        }

        self.save_to_json();
    }
}

impl Handler<SendTcp> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: SendTcp, ctx: &mut Context<Self>) {
        let host = msg.host.clone();
        let line = msg.line.clone();

        // Sacamos cliente previo (si había) para ese host
        let cliente_existente = self.conexiones.remove(&host);

        ctx.spawn(
            enviar_linea_con_cliente(cliente_existente, host.clone(), line)
                .into_actor(self)
                .map(move |(nuevo_cliente, resp_opt), act, _ctx| {
                    if let Some(cli) = nuevo_cliente {
                        act.conexiones.insert(host.clone(), cli);
                    }

                    if let Some(resp) = resp_opt {
                        println!("[Empresa] TCP send OK desde {host}: {resp}");
                    } else {
                        println!("[Empresa] TCP send falló o sin respuesta desde {host}");
                    }
                }),
        );
    }
}
impl Handler<EstacionesOnline> for Empresa {
    type Result = ();

    fn handle(&mut self, _msg: EstacionesOnline, ctx: &mut Context<Self>) {
        if self.estaciones.is_empty() {
            println!("[Empresa {}] No hay estaciones registradas.", self.empresa_id);
            return;
        }

        println!(
            "[Empresa {}] Enviando ONLINE a todas las estaciones ({})",
            self.empresa_id,
            self.estaciones.len()
        );

        for (est_id, host) in self.estaciones.iter() {
            println!(
                "[Empresa {}] → ONLINE a estación {} ({})",
                self.empresa_id, est_id, host
            );
            ctx.address().do_send(SendTcp {
                host: host.clone(),
                line: "ONLINE".to_string(),
            });
        }
    }
}
async fn enviar_linea_con_cliente(
    cliente: Option<TcpClient>,
    host: String,
    line: String,
) -> (Option<TcpClient>, Option<String>) {
    // 1) Reusar cliente si existe, sino conectar
    let mut cli = match cliente {
        Some(c) => c,
        None => match TcpClient::connect(&host).await {
            Ok(c) => {
                println!("[Empresa] Conectada a {host}");
                c
            }
            Err(e) => {
                eprintln!("[Empresa] Error conectando a {host}: {e}");
                return (None, None);
            }
        },
    };

    // 2) Enviar línea y leer respuesta
    match cli.send_line(&line).await {
        Ok(resp) => (Some(cli), Some(resp)),
        Err(e) => {
            eprintln!("[Empresa] Error enviando a {host}: {e}");
            (None, None)
        }
    }
}
async fn enviar_con_timeout(
    conexiones: &mut HashMap<String, TcpClient>,
    host: &str,
    line: String,
    seconds: u64,
) -> (Option<String>, bool) {
    let cliente_existente = conexiones.remove(host);
    let fut = enviar_linea_con_cliente(cliente_existente, host.to_string(), line);

    match timeout(Duration::from_secs(seconds), fut).await {
        Ok((nuevo_cliente, resp_opt)) => {
            if let Some(cli) = nuevo_cliente {
                conexiones.insert(host.to_string(), cli);
            }
            (resp_opt, true)
        }
        Err(_) => {
            eprintln!("[Empresa] Timeout hablando con {host}");
            (None, false)
        }
    }
}
async fn two_phase_commit_empresa(
    mut conexiones: HashMap<String, TcpClient>,
    estaciones: Vec<String>,
    empresa_id: u64,
    nuevo: u64,
) -> (HashMap<String, TcpClient>, bool) {
    let mut prepare_ok = true;
    let mut ok_hosts: Vec<String> = Vec::new();

    // ===== PHASE 1: PREPARE =====
    for host in estaciones.iter() {
        let line = format!("PREPARE_CAMBIAR_LIMITE_EMPRESA {empresa_id} {nuevo}");
        let (resp_opt, ok_net) =
            enviar_con_timeout(&mut conexiones, host, line, 2).await;

        if !ok_net {
            prepare_ok = false;
            break;
        }

        match resp_opt {
            Some(resp) if resp.trim().starts_with("PREPARE_OK") => {
                ok_hosts.push(host.clone());
            }
            Some(resp) => {
                println!(
                    "[Empresa {empresa_id}] PREPARE rechazado por {host}: {resp}"
                );
                prepare_ok = false;
                break;
            }
            None => {
                println!(
                    "[Empresa {empresa_id}] PREPARE sin respuesta desde {host}"
                );
                prepare_ok = false;
                break;
            }
        }
    }

    // ===== PHASE 2: COMMIT / ABORT =====
    if prepare_ok {
        for host in estaciones.iter() {
            let line = format!("COMMIT_CAMBIAR_LIMITE_EMPRESA {empresa_id} {nuevo}");
            let _ = enviar_con_timeout(&mut conexiones, host, line, 2).await;
        }
        println!("[Empresa {empresa_id}] 2PC COMMIT enviado a todas las estaciones");
        (conexiones, true)
    } else {
        for host in ok_hosts.iter() {
            let line = format!("ABORT_CAMBIAR_LIMITE_EMPRESA {empresa_id}");
            let _ = enviar_con_timeout(&mut conexiones, host, line, 2).await;
        }
        println!("[Empresa {empresa_id}] 2PC ABORT ejecutado");
        (conexiones, false)
    }
}
async fn two_phase_commit_tarjeta(
    mut conexiones: HashMap<String, TcpClient>,
    estaciones: Vec<String>,
    empresa_id: u64,
    tarjeta_id: u64,
    nuevo: u64,
) -> (HashMap<String, TcpClient>, bool) {
    let mut prepare_ok = true;
    let mut ok_hosts: Vec<String> = Vec::new();

    // ===== PHASE 1: PREPARE =====
    for host in estaciones.iter() {
        let line = format!("PREPARE_CAMBIAR_LIMITE_TARJETA {tarjeta_id} {nuevo}");
        let (resp_opt, ok_net) =
            enviar_con_timeout(&mut conexiones, host, line, 2).await;

        if !ok_net {
            prepare_ok = false;
            break;
        }

        match resp_opt {
            Some(resp) if resp.trim().starts_with("PREPARE_OK") => {
                ok_hosts.push(host.clone());
            }
            Some(resp) => {
                println!(
                    "[Empresa {empresa_id}] PREPARE tarjeta {tarjeta_id} rechazado por {host}: {resp}",
                );
                prepare_ok = false;
                break;
            }
            None => {
                println!(
                    "[Empresa {empresa_id}] PREPARE tarjeta {tarjeta_id} sin respuesta desde {host}",
                );
                prepare_ok = false;
                break;
            }
        }
    }

    // ===== PHASE 2: COMMIT / ABORT =====
    if prepare_ok {
        for host in estaciones.iter() {
            let line = format!("COMMIT_CAMBIAR_LIMITE_TARJETA {tarjeta_id} {nuevo}");
            let _ = enviar_con_timeout(&mut conexiones, host, line, 2).await;
        }
        println!(
            "[Empresa {empresa_id}] 2PC COMMIT tarjeta {tarjeta_id} enviado a estaciones"
        );
        (conexiones, true)
    } else {
        for host in ok_hosts.iter() {
            let line = format!("ABORT_CAMBIAR_LIMITE_TARJETA {tarjeta_id}");
            let _ = enviar_con_timeout(&mut conexiones, host, line, 2).await;
        }
        println!(
            "[Empresa {empresa_id}] 2PC ABORT tarjeta {tarjeta_id} ejecutado"
        );
        (conexiones, false)
    }
}
