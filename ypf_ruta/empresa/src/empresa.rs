use actix::prelude::*;
use std::collections::HashMap;
use ypf_tcp::{TcpLine, tcp_send};
use ypf_estacion::estacion::EstacionId;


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

// ================== Actor Empresa ==================
#[derive(Debug)]
pub struct Empresa {
    pub empresa_id: u64,
    pub nombre: String,
    pub limite_empresa: u64,
    pub tarjetas: HashMap<u64, TarjetaInfo>,
    pub estaciones: HashMap<EstacionId, String>,
    pub json_path: String,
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

            // estaciones ahora es dict { "1": "127.0.0.1:4101" }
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
                        format!("invalid tarjeta_id '{}' : {}", s, e),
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
                    eprintln!("[Empresa] estación_id inválido en JSON: {} ({})", k, e);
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
            estaciones: std::collections::HashMap<String, String>,
        }

        let tarjetas: Vec<RawTarjeta> = self.tarjetas
            .values()
            .map(|t| RawTarjeta {
                tarjeta_id: t.tarjeta_id,
                limite_individual: t.limite_individual,
                saldo_local: t.saldo_local,
            })
            .collect();

        let estaciones: std::collections::HashMap<String, String> = self.estaciones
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
                eprintln!("[Empresa] Error escribiendo JSON en {}: {}", self.json_path, e);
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
    type Result = Option<String>;

    fn handle(&mut self, msg: TcpLine, ctx: &mut Context<Self>) -> Self::Result {
        let line = msg.0.trim();
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() { return None; }

        match parts[0].to_uppercase().as_str() {
            "PRINT" => ctx.address().do_send(PrintState),
            "CONSULTAR_EMPRESA" => {
                // Si se pasa un host: CONSULTAR_EMPRESA <host>
                // entonces delegamos al shard vía TCP: enviamos `CONSULTAR_EMPRESA <empresa_id>`
                if parts.len() >= 2 {
                    let host = parts[1].to_string();
                    let line = format!("CONSULTAR_EMPRESA {}", self.empresa_id);
                    ctx.address().do_send(SendTcp { host, line });
                } else {
                    // Sin host, comportamiento local (imprimir estado)
                    ctx.address().do_send(ConsultarSaldoEmpresa);
                }
            }
            "CONSULTAR_TARJETA" => {
                // Soporta dos formas:
                // - Local:  CONSULTAR_TARJETA <tarjeta_id>
                // - Remota: CONSULTAR_TARJETA <host> <tarjeta_id>
                if parts.len() >= 3 {
                    // Remota: parts[1]=host, parts[2]=tarjeta_id
                    let host = parts[1].to_string();
                    match parts[2].parse::<u64>() {
                        Ok(tid) => {
                            let line = format!("CONSULTAR_TARJETA {} {}", self.empresa_id, tid);
                            ctx.address().do_send(SendTcp { host, line });
                        }
                        Err(_) => println!("[Empresa {}] CONSULTAR_TARJETA: tarjeta_id inválida: {}", self.empresa_id, parts[2]),
                    }
                } else if parts.len() >= 2 {
                    // Local: parts[1]=tarjeta_id
                    match parts[1].parse::<u64>() {
                        Ok(tid) => ctx.address().do_send(ConsultarSaldoTarjeta { tarjeta_id: tid }),
                        Err(_) => println!("[Empresa {}] CONSULTAR_TARJETA: tarjeta_id inválida: {}", self.empresa_id, parts[1]),
                    }
                } else {
                    println!("[Empresa {}] CONSULTAR_TARJETA: formato inválido", self.empresa_id);
                }
            }
            "CAMBIAR_LIMITE_EMPRESA" if parts.len() >= 2 => {
                if let Ok(n) = parts[1].parse::<u64>() {
                    ctx.address().do_send(CambiarLimiteEmpresa { nuevo_limite: n });
                }
            }
            "CAMBIAR_LIMITE_TARJETA" if parts.len() >= 3 => {
                match parts[1].parse::<u64>() {
                    Ok(tid) => {
                        if let Ok(n) = parts[2].parse::<u64>() {
                            ctx.address().do_send(CambiarLimiteTarjeta { tarjeta_id: tid, nuevo_limite: n });
                        } else {
                            println!("[Empresa {}] CAMBIAR_LIMITE_TARJETA: nuevo_limite inválido: {}", self.empresa_id, parts[2]);
                        }
                    }
                    Err(_) => println!("[Empresa {}] CAMBIAR_LIMITE_TARJETA: tarjeta_id inválida: {}", self.empresa_id, parts[1]),
                }
            }
            "TCP" if parts.len() >= 3 => {
                let host = parts[1].to_string();
                let mensaje = parts[2..].join(" ");
                ctx.address().do_send(SendTcp { host, line: mensaje });
            }
            "CARGAR_VEHICULO" if parts.len() >= 5 => {
                // Formato esperado: CARGAR_VEHICULO <host> <surtidor_id> <tarjeta_id> <monto>
                let host = parts[1].to_string();
                if let Ok(surtidor_id) = parts[2].parse::<u64>() {
                    if let Ok(tarjeta_id_num) = parts[3].parse::<u64>() {
                        if let Ok(monto) = parts[4].parse::<u64>() {
                            // La estación espera: NUEVO_VEHICULO <surtidor_id> <tarjeta_id> <monto>
                            let line = format!("NUEVO_VEHICULO {} {} {}", surtidor_id, tarjeta_id_num, monto);
                            ctx.address().do_send(SendTcp { host, line });
                        } else {
                            println!("[Empresa {}] monto inválido en CARGAR_VEHICULO", self.empresa_id);
                        }
                    } else {
                        println!("[Empresa {}] tarjeta_id inválido en CARGAR_VEHICULO", self.empresa_id);
                    }
                } else {
                    println!("[Empresa {}] surtidor_id inválido en CARGAR_VEHICULO", self.empresa_id);
                }
            }
            "CARGAR" if parts.len() >= 4 => {
                // CARGAR <estacion_id> <tarjeta_id> <monto>
                let estacion_id_str = parts[1];
                let tarjeta_id_str  = parts[2];
                let monto_str       = parts[3];

                let estacion_id: EstacionId = match estacion_id_str.parse() {
                    Ok(id) => id,
                    Err(_) => {
                        println!(
                            "[Empresa {}] CARGAR: estacion_id inválido: {}",
                            self.empresa_id,
                            estacion_id_str
                        );
                        return None;
                    }
                };

                let tarjeta_id: u64 = match tarjeta_id_str.parse() {
                    Ok(t) => t,
                    Err(_) => {
                        println!(
                            "[Empresa {}] CARGAR: tarjeta_id inválido: {}",
                            self.empresa_id,
                            tarjeta_id_str
                        );
                        return None;
                    }
                };

                let monto: u64 = match monto_str.parse() {
                    Ok(m) => m,
                    Err(_) => {
                        println!(
                            "[Empresa {}] CARGAR: monto inválido: {}",
                            self.empresa_id,
                            monto_str
                        );
                        return None;
                    }
                };

                // Buscar host de la estación
                if let Some(host) = self.estaciones.get(&estacion_id) {
                    let line = format!("NUEVO_VEHICULO_ANY {} {}", tarjeta_id, monto);
                    ctx.address().do_send(SendTcp {
                        host: host.clone(),
                        line,
                    });
                } else {
                    println!(
                        "[Empresa {}] CARGAR: estación {} no conocida en self.estaciones",
                        self.empresa_id,
                        estacion_id
                    );
                }
            }

            _ => println!("[Empresa {}] Comando desconocido: {}", self.empresa_id, line),
        }

        // No response by default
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
        // Two-phase commit coordinator: PREPARE -> COMMIT/ABORT

        // Convertir el HashMap en una lista de hosts (Vec<String>)
        let estaciones: Vec<String> = self.estaciones.values().cloned().collect();

        let empresa_id = self.empresa_id;
        let nuevo = msg.nuevo_limite;
        let addr = ctx.address();

        println!("[Empresa {}] Iniciando 2PC para nuevo límite = {}", self.empresa_id, nuevo);

        actix_rt::spawn(async move {
            use tokio::time::{timeout, Duration};

            let mut prepare_ok = true;
            let mut ok_hosts: Vec<String> = Vec::new();

            // ============================================================
            // PHASE 1: PREPARE
            // ============================================================
            for host in estaciones.iter() {
                let line = format!("PREPARE_CAMBIAR_LIMITE_EMPRESA {} {}", empresa_id, nuevo);
                let send_fut = tcp_send(host, &line);

                match timeout(Duration::from_secs(2), send_fut).await {
                    Ok(Ok(resp)) => {
                        if resp.trim().starts_with("PREPARE_OK") {
                            ok_hosts.push(host.clone());
                        } else {
                            prepare_ok = false;
                            println!(
                                "[Empresa {}] PREPARE rechazado por {}: {}",
                                empresa_id, host, resp
                            );
                            break;
                        }
                    }
                    Ok(Err(e)) => {
                        prepare_ok = false;
                        println!(
                            "[Empresa {}] Error TCP PREPARE a {}: {}",
                            empresa_id, host, e
                        );
                        break;
                    }
                    Err(_) => {
                        prepare_ok = false;
                        println!(
                            "[Empresa {}] Timeout PREPARE a {}",
                            empresa_id, host
                        );
                        break;
                    }
                }
            }

            // ============================================================
            // PHASE 2: COMMIT o ABORT
            // ============================================================
            if prepare_ok {
                // ---------- COMMIT ----------
                for host in estaciones.iter() {
                    let line = format!("COMMIT_CAMBIAR_LIMITE_EMPRESA {} {}", empresa_id, nuevo);
                    let _ = tcp_send(host, &line).await;
                }

                // Aplicar localmente
                let _ = addr.do_send(ApplyLimiteEmpresa { nuevo_limite: nuevo });
                println!("[Empresa {}] 2PC COMMIT aplicado localmente", empresa_id);

            } else {
                // ---------- ABORT ----------
                for host in ok_hosts.iter() {
                    let line = format!("ABORT_CAMBIAR_LIMITE_EMPRESA {}", empresa_id);
                    let _ = tcp_send(host, &line).await;
                }

                println!("[Empresa {}] 2PC ABORT ejecutado", empresa_id);
            }
        });
    }
}




// Al cambiar el límite de una tarjeta, también notificar a las estaciones vía TCP
impl Handler<CambiarLimiteTarjeta> for Empresa {
    type Result = ();

    fn handle(&mut self, msg: CambiarLimiteTarjeta, ctx: &mut Context<Self>) {
        // Two-phase commit coordinator for tarjeta limit: PREPARE -> COMMIT/ABORT

        // Nos quedamos solo con la lista de hosts de estaciones
        let estaciones: Vec<String> = self.estaciones.values().cloned().collect();

        let empresa_id = self.empresa_id;
        let tarjeta_id = msg.tarjeta_id;
        let nuevo = msg.nuevo_limite;
        let addr = ctx.address();

        println!(
            "[Empresa {}] Iniciando 2PC para tarjeta {} nuevo límite = {}",
            empresa_id, tarjeta_id, nuevo
        );

        actix_rt::spawn(async move {
            use tokio::time::{timeout, Duration};

            let mut prepare_ok = true;
            let mut ok_hosts: Vec<String> = Vec::new();

            // ================== PHASE 1: PREPARE ==================
            for host in estaciones.iter() {
                let line = format!(
                    "PREPARE_CAMBIAR_LIMITE_TARJETA {} {}",
                    tarjeta_id, nuevo
                );
                let send_fut = tcp_send(host, &line);

                match timeout(Duration::from_secs(2), send_fut).await {
                    Ok(Ok(resp)) => {
                        if resp.trim().starts_with("PREPARE_OK") {
                            ok_hosts.push(host.clone());
                        } else {
                            prepare_ok = false;
                            println!(
                                "[Empresa {}] PREPARE tarjeta {} rechazado por {}: {}",
                                empresa_id, tarjeta_id, host, resp
                            );
                            break;
                        }
                    }
                    Ok(Err(e)) => {
                        prepare_ok = false;
                        println!(
                            "[Empresa {}] Error TCP PREPARE tarjeta {} a {}: {}",
                            empresa_id, tarjeta_id, host, e
                        );
                        break;
                    }
                    Err(_) => {
                        prepare_ok = false;
                        println!(
                            "[Empresa {}] Timeout PREPARE tarjeta {} a {}",
                            empresa_id, tarjeta_id, host
                        );
                        break;
                    }
                }
            }

            // ================== PHASE 2: COMMIT / ABORT ==================
            if prepare_ok {
                // COMMIT en todas las estaciones
                for host in estaciones.iter() {
                    let line = format!(
                        "COMMIT_CAMBIAR_LIMITE_TARJETA {} {}",
                        tarjeta_id, nuevo
                    );
                    let _ = tcp_send(host, &line).await;
                }

                // Aplicar localmente
                let _ = addr.do_send(ApplyLimiteTarjeta {
                    tarjeta_id,
                    nuevo_limite: nuevo,
                });
                println!(
                    "[Empresa {}] 2PC COMMIT tarjeta {} aplicado localmente",
                    empresa_id, tarjeta_id
                );
            } else {
                // ABORT a las estaciones que habían respondido OK en el prepare
                for host in ok_hosts.iter() {
                    let line =
                        format!("ABORT_CAMBIAR_LIMITE_TARJETA {}", tarjeta_id);
                    let _ = tcp_send(host, &line).await;
                }
                println!(
                    "[Empresa {}] 2PC ABORT tarjeta {} ejecutado",
                    empresa_id, tarjeta_id
                );
            }
        });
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

        // 🎯 CORRECTO: iterar solo por los hosts (los valores)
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
            println!("[Empresa {}] Saldo tarjeta {} = {}", self.empresa_id, msg.tarjeta_id, t.saldo_local);
        } else {
            println!("[Empresa {}] Tarjeta {} no encontrada", self.empresa_id, msg.tarjeta_id);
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