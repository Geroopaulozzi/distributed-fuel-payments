use actix::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::time::{timeout, Duration};
use ypf_tcp::{TcpClient, TcpLine};

/// ================== Tipos básicos ==================
pub type EmpresaId = u64;
pub type TarjetaId = u64;
pub type RegionId = String;

/// Info de una tarjeta dentro de una empresa
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TarjetaInfo {
    pub tarjeta_id: TarjetaId,
    pub limite_individual: u64,
    pub saldo_local: u64,
}

/// Info de una empresa administrada
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmpresaInfo {
    pub empresa_id: EmpresaId,
    pub nombre: String,
    pub limite_empresa: u64,
    pub tarjetas: HashMap<TarjetaId, TarjetaInfo>,
    pub region: RegionId,
}

/// ================== Mensajes internos ==================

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
pub struct RegistrarEmpresa {
    pub json_path: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarSaldoEmpresa {
    pub empresa_id: EmpresaId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ConsultarSaldoTarjeta {
    pub empresa_id: EmpresaId,
    pub tarjeta_id: TarjetaId,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CambiarLimiteEmpresa {
    pub empresa_id: EmpresaId,
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ApplyLimiteEmpresa {
    pub empresa_id: EmpresaId,
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CambiarLimiteTarjeta {
    pub empresa_id: EmpresaId,
    pub tarjeta_id: TarjetaId,
    pub nuevo_limite: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct ApplyLimiteTarjeta {
    pub empresa_id: EmpresaId,
    pub tarjeta_id: TarjetaId,
    pub nuevo_limite: u64,
}

/// ================== Config JSON del Admin ==================

#[derive(Deserialize)]
struct AdminConfigRaw {
    pub shards: HashMap<String, Vec<String>>,
    /// listado opcional de empresas iniciales
    pub empresas: Option<Vec<EmpresaRaw>>,
}

#[derive(Deserialize)]
struct EmpresaRaw {
    pub empresa_id: EmpresaId,
    pub nombre: String,
    pub limite_empresa: u64,
    pub region: String,
    pub tarjetas: Option<Vec<TarjetaRaw>>,
}

#[derive(Deserialize)]
struct TarjetaRaw {
    pub tarjeta_id: TarjetaId,
    pub limite_individual: u64,
    pub saldo_local: u64,
}

/// ================== Actor Admin global ==================

#[derive(Debug)]
pub struct Admin {
    /// empresas administradas: empresa_id -> EmpresaInfo
    pub empresas: HashMap<EmpresaId, EmpresaInfo>,
    /// shards por región: "A" -> [host_master, replica1, replica2]
    pub shards: HashMap<RegionId, Vec<String>>,
    /// conexiones TCP reusables: host -> TcpClient
    pub conexiones: HashMap<String, TcpClient>,
    /// ruta al json de config para persistir
    pub json_path: String,
}

impl Admin {
    pub fn start_from_json(path: &str) -> std::io::Result<Self> {
        let data = std::fs::read_to_string(path)?;
        let cfg: AdminConfigRaw = serde_json::from_str(&data)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        let mut empresas = HashMap::new();

        if let Some(lista) = cfg.empresas {
            for e in lista {
                let mut tarjetas = HashMap::new();
                if let Some(ts) = e.tarjetas {
                    for t in ts {
                        tarjetas.insert(
                            t.tarjeta_id,
                            TarjetaInfo {
                                tarjeta_id: t.tarjeta_id,
                                limite_individual: t.limite_individual,
                                saldo_local: t.saldo_local,
                            },
                        );
                    }
                }

                let info = EmpresaInfo {
                    empresa_id: e.empresa_id,
                    nombre: e.nombre,
                    limite_empresa: e.limite_empresa,
                    tarjetas,
                    region: e.region,
                };
                empresas.insert(info.empresa_id, info);
            }
        }

        Ok(Self {
            empresas,
            shards: cfg.shards,
            conexiones: HashMap::new(),
            json_path: path.to_string(),
        })
    }

    fn save_to_json(&self) {
        #[derive(Serialize)]
        struct AdminConfigOut<'a> {
            shards: &'a HashMap<String, Vec<String>>,
            empresas: Vec<EmpresaOut<'a>>,
        }

        #[derive(Serialize)]
        struct EmpresaOut<'a> {
            empresa_id: EmpresaId,
            nombre: &'a str,
            limite_empresa: u64,
            region: &'a str,
            tarjetas: Vec<&'a TarjetaInfo>,
        }

        let empresas_vec: Vec<EmpresaOut> = self
            .empresas
            .values()
            .map(|e| EmpresaOut {
                empresa_id: e.empresa_id,
                nombre: &e.nombre,
                limite_empresa: e.limite_empresa,
                region: &e.region,
                tarjetas: e.tarjetas.values().collect(),
            })
            .collect();

        let out = AdminConfigOut {
            shards: &self.shards,
            empresas: empresas_vec,
        };

        if let Ok(json) = serde_json::to_string_pretty(&out) {
            if let Err(e) = std::fs::write(&self.json_path, json) {
                eprintln!("[Admin] Error escribiendo JSON {}: {e}", self.json_path);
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

    fn hosts_de_region(&self, empresa_id: EmpresaId) -> Option<Vec<String>> {
        let empresa = self.empresas.get(&empresa_id)?;
        let region = &empresa.region;
        self.shards
            .get(region)
            .map(|v| v.iter().cloned().collect::<Vec<_>>())
    }
}

impl Actor for Admin {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Admin] Actor iniciado.");

        Self::spawn_terminal_reader(ctx.address().recipient());

        // puerto fijo para Admin, por ejemplo 5000
        let listener_host = "127.0.0.1:5000".to_string();
        println!("[Admin] Escuchando TCP en {listener_host}");
        ypf_tcp::spawn_listener(listener_host, ctx.address().recipient());
    }
}

/// ================== Handler de líneas TCP ==================
impl Handler<TcpLine> for Admin {
    type Result = Option<String>;

    fn handle(&mut self, msg: TcpLine, ctx: &mut Context<Self>) -> Self::Result {
        let line = msg.0.trim();
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() {
            return None;
        }

        match parts[0].to_uppercase().as_str() {
            "PRINT" => ctx.address().do_send(PrintState),

            // REGISTRAR_EMPRESA <ruta_json>
            // REGISTRAR_EMPRESA <ruta_json>
            "REGISTRAR_EMPRESA" if parts.len() >= 2 => {
                let path = parts[1].to_string();
                ctx.address().do_send(RegistrarEmpresa { json_path: path });
            }

            // CONSULTAR_EMPRESA <empresa_id>
            "CONSULTAR_EMPRESA" if parts.len() >= 2 => {
                if let Ok(eid) = parts[1].parse::<EmpresaId>() {
                    ctx.address()
                        .do_send(ConsultarSaldoEmpresa { empresa_id: eid });
                } else {
                    println!(
                        "[Admin] CONSULTAR_EMPRESA: empresa_id inválido {}",
                        parts[1]
                    );
                }
            }

            // CONSULTAR_TARJETA <empresa_id> <tarjeta_id>
            "CONSULTAR_TARJETA" if parts.len() >= 3 => {
                let eid = match parts[1].parse::<EmpresaId>() {
                    Ok(v) => v,
                    Err(_) => {
                        println!(
                            "[Admin] CONSULTAR_TARJETA: empresa_id inválido {}",
                            parts[1]
                        );
                        return None;
                    }
                };
                let tid = match parts[2].parse::<TarjetaId>() {
                    Ok(v) => v,
                    Err(_) => {
                        println!(
                            "[Admin] CONSULTAR_TARJETA: tarjeta_id inválido {}",
                            parts[2]
                        );
                        return None;
                    }
                };
                ctx.address().do_send(ConsultarSaldoTarjeta {
                    empresa_id: eid,
                    tarjeta_id: tid,
                });
            }

            // CAMBIAR_LIMITE_EMPRESA <empresa_id> <nuevo_limite>
            "CAMBIAR_LIMITE_EMPRESA" if parts.len() >= 3 => {
                let eid = match parts[1].parse::<EmpresaId>() {
                    Ok(v) => v,
                    Err(_) => {
                        println!(
                            "[Admin] CAMBIAR_LIMITE_EMPRESA: empresa_id inválido {}",
                            parts[1]
                        );
                        return None;
                    }
                };
                let nuevo = match parts[2].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => {
                        println!(
                            "[Admin] CAMBIAR_LIMITE_EMPRESA: nuevo límite inválido {}",
                            parts[2]
                        );
                        return None;
                    }
                };
                ctx.address().do_send(CambiarLimiteEmpresa {
                    empresa_id: eid,
                    nuevo_limite: nuevo,
                });
            }

            // CAMBIAR_LIMITE_TARJETA <empresa_id> <tarjeta_id> <nuevo_limite>
            "CAMBIAR_LIMITE_TARJETA" if parts.len() >= 4 => {
                let eid = match parts[1].parse::<EmpresaId>() {
                    Ok(v) => v,
                    Err(_) => {
                        println!(
                            "[Admin] CAMBIAR_LIMITE_TARJETA: empresa_id inválido {}",
                            parts[1]
                        );
                        return None;
                    }
                };
                let tid = match parts[2].parse::<TarjetaId>() {
                    Ok(v) => v,
                    Err(_) => {
                        println!(
                            "[Admin] CAMBIAR_LIMITE_TARJETA: tarjeta_id inválido {}",
                            parts[2]
                        );
                        return None;
                    }
                };
                let nuevo = match parts[3].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => {
                        println!(
                            "[Admin] CAMBIAR_LIMITE_TARJETA: nuevo límite inválido {}",
                            parts[3]
                        );
                        return None;
                    }
                };
                ctx.address().do_send(CambiarLimiteTarjeta {
                    empresa_id: eid,
                    tarjeta_id: tid,
                    nuevo_limite: nuevo,
                });
            }

            "TCP" if parts.len() >= 3 => {
                let host = parts[1].to_string();
                let mensaje = parts[2..].join(" ");
                ctx.address().do_send(SendTcp {
                    host,
                    line: mensaje,
                });
            }

            _ => println!("[Admin] Comando desconocido: {line}"),
        }

        None
    }
}

/// ================== Handlers lógicos ==================

impl Handler<PrintState> for Admin {
    type Result = ();

    fn handle(&mut self, _msg: PrintState, _ctx: &mut Context<Self>) {
        println!("=== Admin ===");
        println!("Shards por región: {:?}", self.shards.keys());
        for e in self.empresas.values() {
            println!(
                "Empresa {} ({}) – región {} – límite {} – {} tarjetas",
                e.empresa_id,
                e.nombre,
                e.region,
                e.limite_empresa,
                e.tarjetas.len()
            );
        }
        println!("=============");
    }
}

impl Handler<RegistrarEmpresa> for Admin {
    type Result = ();

    fn handle(&mut self, msg: RegistrarEmpresa, _ctx: &mut Context<Self>) {
        use serde::Deserialize;
        use std::fs;

        #[derive(Deserialize)]
        struct EmpresaConfigRaw {
            empresa_id: EmpresaId,
            nombre: String,
            limite_empresa: u64,
            tarjetas: Vec<RawTarjeta>,
            // lo tenemos en el JSON pero por ahora Admin no lo usa
            estaciones: Option<HashMap<String, String>>,
        }

        #[derive(Deserialize)]
        struct RawTarjeta {
            tarjeta_id: serde_json::Value,
            limite_individual: u64,
            saldo_local: u64,
        }

        let path = msg.json_path;

        // Leer archivo JSON
        let data = match fs::read_to_string(&path) {
            Ok(d) => d,
            Err(e) => {
                eprintln!("[Admin] Error leyendo empresa JSON {path}: {e}");
                return;
            }
        };

        // Parsear JSON
        let cfg: EmpresaConfigRaw = match serde_json::from_str(&data) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("[Admin] Error parseando empresa JSON {path}: {e}");
                return;
            }
        };

        // Parsear tarjetas (aceptamos número o string para tarjeta_id)
        let mut tarjetas = HashMap::new();
        for t in cfg.tarjetas {
            let tid: u64 = match t.tarjeta_id {
                serde_json::Value::Number(ref n) => match n.as_u64() {
                    Some(v) => v,
                    None => {
                        eprintln!("[Admin] tarjeta_id numérico fuera de rango en {path}: {n}");
                        continue;
                    }
                },
                serde_json::Value::String(ref s) => match s.parse::<u64>() {
                    Ok(v) => v,
                    Err(e) => {
                        eprintln!("[Admin] tarjeta_id string inválido en {path}: '{s}' ({e})");
                        continue;
                    }
                },
                other => {
                    eprintln!(
                        "[Admin] tarjeta_id debe ser string o number en {path}, vino: {other}"
                    );
                    continue;
                }
            };

            tarjetas.insert(
                tid,
                TarjetaInfo {
                    tarjeta_id: tid,
                    limite_individual: t.limite_individual,
                    saldo_local: t.saldo_local,
                },
            );
        }

        // Por ahora nos olvidamos de la región → usamos algo fijo
        let region = "A".to_string();

        let info = EmpresaInfo {
            empresa_id: cfg.empresa_id,
            nombre: cfg.nombre,
            limite_empresa: cfg.limite_empresa,
            tarjetas,
            region,
        };

        self.empresas.insert(info.empresa_id, info);

        let e = &self.empresas[&cfg.empresa_id];
        println!(
            "[Admin] Registrada empresa {} ({}) con límite {} y {} tarjetas desde {}",
            e.empresa_id,
            e.nombre,
            e.limite_empresa,
            e.tarjetas.len(),
            path
        );

        self.save_to_json();
    }
}

impl Handler<ConsultarSaldoEmpresa> for Admin {
    type Result = ();

    fn handle(&mut self, msg: ConsultarSaldoEmpresa, _ctx: &mut Context<Self>) {
        if let Some(e) = self.empresas.get(&msg.empresa_id) {
            println!("=== Empresa {} ({}) ===", e.empresa_id, e.nombre);
            println!("Región: {}", e.region);
            println!("Límite empresa: {}", e.limite_empresa);
            println!("Tarjetas: {:?}", e.tarjetas);
            println!("=======================");
        } else {
            println!("[Admin] Empresa {} no encontrada", msg.empresa_id);
        }
    }
}

impl Handler<ConsultarSaldoTarjeta> for Admin {
    type Result = ();

    fn handle(&mut self, msg: ConsultarSaldoTarjeta, _ctx: &mut Context<Self>) {
        if let Some(e) = self.empresas.get(&msg.empresa_id) {
            if let Some(t) = e.tarjetas.get(&msg.tarjeta_id) {
                println!(
                    "[Admin] Empresa {} Tarjeta {} – saldo {} – límite {}",
                    e.empresa_id, t.tarjeta_id, t.saldo_local, t.limite_individual
                );
            } else {
                println!(
                    "[Admin] Tarjeta {} no encontrada en empresa {}",
                    msg.tarjeta_id, msg.empresa_id
                );
            }
        } else {
            println!("[Admin] Empresa {} no encontrada", msg.empresa_id);
        }
    }
}

impl Handler<ApplyLimiteEmpresa> for Admin {
    type Result = ();

    fn handle(&mut self, msg: ApplyLimiteEmpresa, _ctx: &mut Context<Self>) {
        if let Some(e) = self.empresas.get_mut(&msg.empresa_id) {
            e.limite_empresa = msg.nuevo_limite;
            println!(
                "[Admin] Nuevo límite empresa {} = {}",
                msg.empresa_id, msg.nuevo_limite
            );
            self.save_to_json();
        }
    }
}

impl Handler<ApplyLimiteTarjeta> for Admin {
    type Result = ();

    fn handle(&mut self, msg: ApplyLimiteTarjeta, _ctx: &mut Context<Self>) {
        if let Some(e) = self.empresas.get_mut(&msg.empresa_id) {
            if let Some(t) = e.tarjetas.get_mut(&msg.tarjeta_id) {
                t.limite_individual = msg.nuevo_limite;
                println!(
                    "[Admin] Nuevo límite tarjeta {} de empresa {} = {}",
                    msg.tarjeta_id, msg.empresa_id, msg.nuevo_limite
                );
                self.save_to_json();
            }
        }
    }
}

impl Handler<CambiarLimiteEmpresa> for Admin {
    type Result = ();

    fn handle(&mut self, msg: CambiarLimiteEmpresa, ctx: &mut Context<Self>) {
        let empresa_id = msg.empresa_id;
        let nuevo = msg.nuevo_limite;

        let Some(hosts) = self.hosts_de_region(empresa_id) else {
            println!(
                "[Admin] Cambiar límite empresa: empresa {} desconocida",
                empresa_id
            );
            return;
        };

        let mut conexiones_para_2pc = HashMap::new();
        for h in hosts.iter() {
            if let Some(cli) = self.conexiones.remove(h) {
                conexiones_para_2pc.insert(h.clone(), cli);
            }
        }

        let addr = ctx.address();
        ctx.spawn(
            two_phase_commit_empresa(conexiones_para_2pc, hosts.clone(), empresa_id, nuevo)
                .into_actor(self)
                .map(move |(nuevas_conexiones, ok), act, _| {
                    for (h, cli) in nuevas_conexiones {
                        act.conexiones.insert(h, cli);
                    }
                    if ok {
                        addr.do_send(ApplyLimiteEmpresa {
                            empresa_id,
                            nuevo_limite: nuevo,
                        });
                    } else {
                        println!(
                            "[Admin] 2PC ABORT – no se aplica nuevo límite empresa {}",
                            empresa_id
                        );
                    }
                }),
        );
    }
}

impl Handler<CambiarLimiteTarjeta> for Admin {
    type Result = ();

    fn handle(&mut self, msg: CambiarLimiteTarjeta, ctx: &mut Context<Self>) {
        let empresa_id = msg.empresa_id;
        let tarjeta_id = msg.tarjeta_id;
        let nuevo = msg.nuevo_limite;

        let Some(hosts) = self.hosts_de_region(empresa_id) else {
            println!(
                "[Admin] Cambiar límite tarjeta: empresa {} desconocida",
                empresa_id
            );
            return;
        };

        let mut conexiones_para_2pc = HashMap::new();
        for h in hosts.iter() {
            if let Some(cli) = self.conexiones.remove(h) {
                conexiones_para_2pc.insert(h.clone(), cli);
            }
        }

        let addr = ctx.address();
        ctx.spawn(
            two_phase_commit_tarjeta(
                conexiones_para_2pc,
                hosts.clone(),
                empresa_id,
                tarjeta_id,
                nuevo,
            )
            .into_actor(self)
            .map(move |(nuevas_conexiones, ok), act, _| {
                for (h, cli) in nuevas_conexiones {
                    act.conexiones.insert(h, cli);
                }
                if ok {
                    addr.do_send(ApplyLimiteTarjeta {
                        empresa_id,
                        tarjeta_id,
                        nuevo_limite: nuevo,
                    });
                } else {
                    println!(
                        "[Admin] 2PC ABORT – no se aplica nuevo límite tarjeta {} empresa {}",
                        tarjeta_id, empresa_id
                    );
                }
            }),
        );
    }
}

/// ================== SendTcp ==================
impl Handler<SendTcp> for Admin {
    type Result = ();

    fn handle(&mut self, msg: SendTcp, ctx: &mut Context<Self>) {
        let host = msg.host.clone();
        let line = msg.line.clone();

        let cliente_existente = self.conexiones.remove(&host);

        ctx.spawn(
            enviar_linea_con_cliente(cliente_existente, host.clone(), line)
                .into_actor(self)
                .map(move |(nuevo_cliente, resp_opt), act, _ctx| {
                    if let Some(cli) = nuevo_cliente {
                        act.conexiones.insert(host.clone(), cli);
                    }
                    if let Some(resp) = resp_opt {
                        println!("[Admin] TCP OK {host}: {resp}");
                    } else {
                        println!("[Admin] TCP fallo o sin respuesta desde {host}");
                    }
                }),
        );
    }
}

/// ================== Helpers async ==================

async fn enviar_linea_con_cliente(
    cliente: Option<TcpClient>,
    host: String,
    line: String,
) -> (Option<TcpClient>, Option<String>) {
    let mut cli = match cliente {
        Some(c) => c,
        None => match TcpClient::connect(&host).await {
            Ok(c) => {
                println!("[Admin] Conectado a {host}");
                c
            }
            Err(e) => {
                eprintln!("[Admin] Error conectando a {host}: {e}");
                return (None, None);
            }
        },
    };

    match cli.send_line(&line).await {
        Ok(resp) => (Some(cli), Some(resp)),
        Err(e) => {
            eprintln!("[Admin] Error enviando a {host}: {e}");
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
            eprintln!("[Admin] Timeout hablando con {host}");
            (None, false)
        }
    }
}

async fn two_phase_commit_empresa(
    mut conexiones: HashMap<String, TcpClient>,
    hosts: Vec<String>,
    empresa_id: EmpresaId,
    nuevo: u64,
) -> (HashMap<String, TcpClient>, bool) {
    let mut prepare_ok = true;
    let mut ok_hosts = Vec::new();

    // PHASE 1: PREPARE
    for host in hosts.iter() {
        let line = format!("PREPARE_CAMBIAR_LIMITE_EMPRESA {empresa_id} {nuevo}");
        let (resp_opt, ok_net) = enviar_con_timeout(&mut conexiones, host, line, 2).await;

        if !ok_net {
            prepare_ok = false;
            break;
        }

        match resp_opt {
            Some(resp) if resp.trim().starts_with("PREPARE_OK") => {
                ok_hosts.push(host.clone());
            }
            Some(resp) => {
                println!("[Admin {empresa_id}] PREPARE rechazado por {host}: {resp}");
                prepare_ok = false;
                break;
            }
            None => {
                println!("[Admin {empresa_id}] PREPARE sin respuesta desde {host}");
                prepare_ok = false;
                break;
            }
        }
    }

    // PHASE 2: COMMIT / ABORT
    if prepare_ok {
        for host in hosts.iter() {
            let line = format!("COMMIT_CAMBIAR_LIMITE_EMPRESA {empresa_id} {nuevo}");
            let _ = enviar_con_timeout(&mut conexiones, host, line, 2).await;
        }
        println!("[Admin {empresa_id}] 2PC COMMIT enviado a hosts de la región");
        (conexiones, true)
    } else {
        for host in ok_hosts.iter() {
            let line = format!("ABORT_CAMBIAR_LIMITE_EMPRESA {empresa_id}");
            let _ = enviar_con_timeout(&mut conexiones, host, line, 2).await;
        }
        println!("[Admin {empresa_id}] 2PC ABORT ejecutado");
        (conexiones, false)
    }
}

async fn two_phase_commit_tarjeta(
    mut conexiones: HashMap<String, TcpClient>,
    hosts: Vec<String>,
    empresa_id: EmpresaId,
    tarjeta_id: TarjetaId,
    nuevo: u64,
) -> (HashMap<String, TcpClient>, bool) {
    let mut prepare_ok = true;
    let mut ok_hosts = Vec::new();

    for host in hosts.iter() {
        let line = format!("PREPARE_CAMBIAR_LIMITE_TARJETA {tarjeta_id} {nuevo}");
        let (resp_opt, ok_net) = enviar_con_timeout(&mut conexiones, host, line, 2).await;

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
                    "[Admin {empresa_id}] PREPARE tarjeta {tarjeta_id} rechazado por {host}: {resp}"
                );
                prepare_ok = false;
                break;
            }
            None => {
                println!(
                    "[Admin {empresa_id}] PREPARE tarjeta {tarjeta_id} sin respuesta desde {host}"
                );
                prepare_ok = false;
                break;
            }
        }
    }

    if prepare_ok {
        for host in hosts.iter() {
            let line = format!("COMMIT_CAMBIAR_LIMITE_TARJETA {tarjeta_id} {nuevo}");
            let _ = enviar_con_timeout(&mut conexiones, host, line, 2).await;
        }
        println!(
            "[Admin {empresa_id}] 2PC COMMIT tarjeta {tarjeta_id} enviado a hosts de la región"
        );
        (conexiones, true)
    } else {
        for host in ok_hosts.iter() {
            let line = format!("ABORT_CAMBIAR_LIMITE_TARJETA {tarjeta_id}");
            let _ = enviar_con_timeout(&mut conexiones, host, line, 2).await;
        }
        println!("[Admin {empresa_id}] 2PC ABORT tarjeta {tarjeta_id} ejecutado");
        (conexiones, false)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use actix::prelude::*; // para Context

    fn admin_vacio() -> Admin {
        Admin {
            empresas: HashMap::new(),
            shards: HashMap::new(),
            conexiones: HashMap::new(),
            json_path: "test_admin.json".to_string(),
        }
    }

    #[test]
    fn registrar_empresa_agrega_entrada() {
        let mut admin = admin_vacio();
        let mut ctx = Context::<Admin>::new();

        let msg = RegistrarEmpresa {
            empresa_id: 1,
            nombre: "Empresa A".to_string(),
            limite_empresa: 10_000,
            region: "A".to_string(),
        };

        admin.handle(msg, &mut ctx);

        assert_eq!(admin.empresas.len(), 1);
        let e = admin.empresas.get(&1).expect("empresa no creada");
        assert_eq!(e.empresa_id, 1);
        assert_eq!(e.nombre, "Empresa A");
        assert_eq!(e.limite_empresa, 10_000);
        assert_eq!(e.region, "A");

        // ahora debería tener tarjetas instanciadas
        assert!(!e.tarjetas.is_empty());
        // ejemplo: chequeamos que exista la primera tarjeta 1000
        let t = e
            .tarjetas
            .get(&1000)
            .expect("no se creó la tarjeta default");
        assert_eq!(t.limite_individual, 10_000);
        assert_eq!(t.saldo_local, 0);
    }

    #[test]
    fn apply_limite_empresa_actualiza_valor() {
        let mut admin = admin_vacio();
        let mut ctx = Context::<Admin>::new();

        admin.empresas.insert(
            1,
            EmpresaInfo {
                empresa_id: 1,
                nombre: "Empresa A".into(),
                limite_empresa: 5_000,
                tarjetas: HashMap::new(),
                region: "A".into(),
            },
        );

        let msg = ApplyLimiteEmpresa {
            empresa_id: 1,
            nuevo_limite: 20_000,
        };

        admin.handle(msg, &mut ctx);

        let e = admin.empresas.get(&1).unwrap();
        assert_eq!(e.limite_empresa, 20_000);
    }

    #[test]
    fn apply_limite_tarjeta_actualiza_valor() {
        let mut admin = admin_vacio();
        let mut ctx = Context::<Admin>::new();

        let mut tarjetas = HashMap::new();
        tarjetas.insert(
            100,
            TarjetaInfo {
                tarjeta_id: 100,
                limite_individual: 1_000,
                saldo_local: 0,
            },
        );

        admin.empresas.insert(
            1,
            EmpresaInfo {
                empresa_id: 1,
                nombre: "Empresa A".into(),
                limite_empresa: 5_000,
                tarjetas,
                region: "A".into(),
            },
        );

        let msg = ApplyLimiteTarjeta {
            empresa_id: 1,
            tarjeta_id: 100,
            nuevo_limite: 2_500,
        };

        admin.handle(msg, &mut ctx);

        let e = admin.empresas.get(&1).unwrap();
        let t = e.tarjetas.get(&100).unwrap();
        assert_eq!(t.limite_individual, 2_500);
    }

    #[test]
    fn hosts_de_region_devuelve_hosts_correctos() {
        let mut admin = admin_vacio();

        // shard región A con 3 nodos (master + 2 réplicas)
        admin.shards.insert(
            "A".to_string(),
            vec![
                "127.0.0.1:4100".to_string(),
                "127.0.0.1:4101".to_string(),
                "127.0.0.1:4102".to_string(),
            ],
        );

        admin.empresas.insert(
            1,
            EmpresaInfo {
                empresa_id: 1,
                nombre: "Empresa A".into(),
                limite_empresa: 5_000,
                tarjetas: HashMap::new(),
                region: "A".into(),
            },
        );

        let hosts = admin.hosts_de_region(1).expect("no encontró región");
        assert_eq!(hosts.len(), 3);
        assert!(hosts.contains(&"127.0.0.1:4100".to_string()));
        assert!(hosts.contains(&"127.0.0.1:4101".to_string()));
        assert!(hosts.contains(&"127.0.0.1:4102".to_string()));
    }
}
