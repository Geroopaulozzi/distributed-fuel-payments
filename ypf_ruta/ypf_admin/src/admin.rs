use actix::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use ypf_tcp::{spawn_listener, TcpClient, TcpLine};
use tokio::time::{timeout, Duration as TokioDuration};

pub type RegionId = String;

// =================== Mensajes ====================
#[derive(Message)]
#[rtype(result = "()")]
pub struct PrintAdmin;

#[derive(Message)]
#[rtype(result = "()")]
pub struct RegistrarEmpresa {
    pub path_json: String,
}

// =================== JSON =========================
// #[derive(Deserialize)]
// struct ShardJson {
//     id: RegionId,
//     addr: String,
// }

#[derive(Deserialize)]
struct AdminJson {
    regiones: Vec<RegionId>,
}

#[derive(Serialize, Deserialize, Debug)]
struct TarjetaConfig {
    limite_individual: u64,
    saldo_local: u64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct TarjetaShard {
    tarjeta_id: u64,
    limite_individual: u64,
    saldo_local: u64,
}


#[derive(Deserialize)]
struct EmpresaJson {
    empresa_id: u64,
    nombre: String,
    region_id: RegionId,
    limite_empresa: u64,
    tarjetas: Vec<TarjetaConfig>,
}

#[derive(Serialize)]
struct EmpresaParaShard {
    empresa_id: u64,
    nombre: String,
    region_id: RegionId,
    limite_empresa: u64,
    tarjetas: Vec<TarjetaShard>,
}

// Agregar esta estructura después de EmpresaParaShard
#[derive(Serialize, Clone)]
struct PrepareEmpresa {
    empresa_id: u64,
    nombre: String,
    region_id: RegionId,
    limite_empresa: u64,
    tarjetas: Vec<TarjetaShard>,
}

// =================== Actor Admin ==================
pub struct Admin {
    pub shards: HashMap<RegionId, (Option<String>, Option<TcpClient>)>,
}

impl Admin {
    pub fn start_from_json(path: &str) -> std::io::Result<Self> {
        let data = fs::read_to_string(path)?;
        let parsed: AdminJson = serde_json::from_str(&data)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        let mut shards = HashMap::new();

        for region_id in parsed.regiones {
            println!("[Admin] Registrando región {} sin líder inicial", region_id);
            shards.insert(region_id, (None, None));
        }

        Ok(Self { shards })
    }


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
            let mut reader = BufReader::new(tokio::io::stdin()).lines();
            while let Ok(Some(line)) = reader.next_line().await {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
    }

    // ================== Envío a shard ===================
    fn enviar_a_shard(
        &mut self,
        ctx: &mut Context<Self>,
        shard_id: RegionId,
        host: String,
        line: String,
    ) {
        // Podemos usar &shard_id para buscar en el HashMap
        let prev_conn = self.shards.get_mut(&shard_id).and_then(|(_, c)| c.take());

        // Clones separados para cada closure
        let shard_id_async = shard_id.clone();
        let shard_id_map = shard_id; // el original se mueve acá

        ctx.spawn(
            async move {
                let mut client = match prev_conn {
                    Some(c) => c,
                    None => match TcpClient::connect(&host).await {
                        Ok(c) => {
                            println!("[Admin] Conectado a {}", host);
                            c
                        }
                        Err(e) => {
                            eprintln!("[Admin] Error conectando a {}: {}", host, e);
                            return None;
                        }
                    },
                };

                match client.send_line(&line).await {
                    Ok(resp) => {
                        println!(
                            "[Admin] Respuesta desde shard {}: {}",
                            shard_id_async, resp
                        );
                        Some(client)
                    }
                    Err(e) => {
                        eprintln!("[Admin] Error enviando a {}: {}", host, e);
                        None
                    }
                }
            }
                .into_actor(self)
                .map(move |nuevo_conn, act, _| {
                    if let Some((_, slot)) = act.shards.get_mut(&shard_id_map) {
                        *slot = nuevo_conn;
                    }
                }),
        );
    }

    pub fn consultar_saldo(
        &mut self,
        ctx: &mut Context<Self>,
        comando: &str,
        id: u64,
    ) -> Option<String> {

        let line_to_send = format!("{} {}", comando, id);

        let shard_ids_hosts: Vec<(RegionId, String)> = self
            .shards
            .iter()
            .filter_map(|(id, (addr_opt, _))| {
                addr_opt.as_ref().map(|addr| (id.clone(), addr.clone()))
            })
            .collect();

        if shard_ids_hosts.is_empty() {
            return Some(format!(
                "ERR_SIN_LIDERES no hay líderes para {}",
                comando
            ));
        }

        for (shard_id, host) in shard_ids_hosts {
            self.enviar_a_shard(ctx, shard_id, host, line_to_send.clone());
        }

        Some(format!("OK_{}_ENVIADO", comando))
    }

    pub fn registrar_empresa(
        &mut self,
        ctx: &mut Context<Self>,
        path_json: &str,
    ) -> Result<String, String> {
        let data = fs::read_to_string(path_json)
            .map_err(|e| format!("Error leyendo {}: {}", path_json, e))?;

        let empresa: EmpresaJson = serde_json::from_str(&data)
            .map_err(|e| format!("JSON inválido: {}", e))?;

        let region_id = empresa.region_id.clone();

        // La región debe existir en el Admin
        let (leader_addr_opt, _) = match self.shards.get(&region_id) {
            Some(tuple) => tuple,
            None => {
                return Err(format!(
                    "ERR_REGION_DESCONOCIDA no hay región {} configurada en Admin",
                    region_id
                ));
            }
        };

        if leader_addr_opt.is_none() {
            eprintln!(
                "[Admin] No hay líder registrado para la región {}. No se puede registrar la empresa {} todavía.",
                region_id, empresa.empresa_id
            );
            return Err(format!(
                "ERR_SIN_LIDER region {}: reintentar cuando haya líder",
                region_id
            ));
        }

        // Generamos los IDs de las tarjetas a partir del empresa_id
        let empresa_id = empresa.empresa_id;
        let tarjetas_shard: Vec<TarjetaShard> = empresa
            .tarjetas
            .into_iter()
            .enumerate()
            .map(|(i, t_cfg)| {
                let tarjeta_id = empresa_id * 1000 + (i as u64 + 1);
                TarjetaShard {
                    tarjeta_id,
                    limite_individual: t_cfg.limite_individual,
                    saldo_local: t_cfg.saldo_local,
                }
            })
            .collect();

        let empresa_preparada = PrepareEmpresa {
            empresa_id,
            nombre: empresa.nombre,
            region_id,
            limite_empresa: empresa.limite_empresa,
            tarjetas: tarjetas_shard,
        };

        // Obtener todos los líderes conocidos
        let shard_ids_hosts: Vec<(RegionId, String)> = self
            .shards
            .iter()
            .filter_map(|(id, (addr_opt, _))| {
                addr_opt.as_ref().map(|addr| (id.clone(), addr.clone()))
            })
            .collect();

        if shard_ids_hosts.is_empty() {
            eprintln!(
                "[Admin] No hay ningún líder registrado en ninguna región. No se puede registrar la empresa {}.",
                empresa_id
            );
            return Err("ERR_SIN_LIDERES en ningún cluster".to_string());
        }

        // ===== FASE 1: PREPARE (asíncrono) =====
        println!(
            "[Admin] Iniciando 2PC para empresa {} - FASE PREPARE",
            empresa_id
        );

        let prepare_json = serde_json::to_string(&empresa_preparada)
            .map_err(|e| format!("Error serializando para PREPARE: {}", e))?;
        
        let prepare_line = format!("PREPARE_EMPRESA {}", prepare_json);

        // Lanzar el 2PC de forma asíncrona
        self.ejecutar_2pc_async(ctx, empresa_id, shard_ids_hosts, prepare_line);

        // Retornar inmediatamente (el 2PC continúa en background)
        Ok(format!("OK_INICIANDO_2PC_EMPRESA_{}", empresa_id))
    }

    fn ejecutar_2pc_async(
        &mut self,
        ctx: &mut Context<Self>,
        empresa_id: u64,
        shards: Vec<(RegionId, String)>,
        prepare_line: String,
    ) {
        use tokio::sync::mpsc;
        
        let (tx, mut rx) = mpsc::unbounded_channel();
        let total_shards = shards.len();
        let shards_clone = shards.clone();
        
        // Enviar PREPARE a todos los shards
        for (region_id, host) in shards {
            let tx_clone = tx.clone();
            let prepare_line_clone = prepare_line.clone();
            
            println!(
                "[Admin] Enviando PREPARE a shard región {} ({})",
                region_id, host
            );

            tokio::spawn(async move {
                match TcpClient::connect(&host).await {
                    Ok(mut client) => {
                        match timeout(
                            TokioDuration::from_secs(5),
                            client.send_line(&prepare_line_clone)
                        ).await {
                            Ok(Ok(resp)) => {
                                let _ = tx_clone.send((region_id, Ok(resp)));
                            }
                            Ok(Err(e)) => {
                                let _ = tx_clone.send((
                                    region_id,
                                    Err(format!("Error enviando: {}", e))
                                ));
                            }
                            Err(_) => {
                                let _ = tx_clone.send((
                                    region_id,
                                    Err("Timeout en PREPARE".to_string())
                                ));
                            }
                        }
                    }
                    Err(e) => {
                        let _ = tx_clone.send((
                            region_id,
                            Err(format!("Error conectando: {}", e))
                        ));
                    }
                }
            });
        }
        
        drop(tx);
        
        // Esperar respuestas y decidir COMMIT o ABORT
        ctx.spawn(
            async move {
                let mut respuestas = 0;
                let mut errores = Vec::new();
                
                let resultado = timeout(TokioDuration::from_secs(6), async {
                    while let Some((region_id, resultado)) = rx.recv().await {
                        respuestas += 1;
                        
                        match resultado {
                            Ok(resp) => {
                                if resp.starts_with("PREPARED") {
                                    println!(
                                        "[Admin] ✓ Shard región {} respondió: {}",
                                        region_id, resp
                                    );
                                } else {
                                    errores.push(format!(
                                        "Shard {} respondió con error: {}",
                                        region_id, resp
                                    ));
                                }
                            }
                            Err(e) => {
                                errores.push(format!("Shard {}: {}", region_id, e));
                            }
                        }
                        
                        if respuestas >= total_shards {
                            break;
                        }
                    }
                    
                    (errores.is_empty(), errores)
                }).await;
                
                match resultado {
                    Ok((true, _)) => {
                        // COMMIT
                        (true, shards_clone, empresa_id)
                    }
                    Ok((false, errores)) => {
                        // ABORT
                        eprintln!("[Admin] Errores en PREPARE: {}", errores.join(", "));
                        (false, shards_clone, empresa_id)
                    }
                    Err(_) => {
                        // TIMEOUT -> ABORT
                        eprintln!(
                            "[Admin] Timeout esperando PREPARE (recibidas {}/{})",
                            respuestas, total_shards
                        );
                        (false, shards_clone, empresa_id)
                    }
                }
            }
            .into_actor(self)
            .map(|(commit, shards, empresa_id), act, ctx| {
                if commit {
                    // ===== FASE 2: COMMIT =====
                    println!(
                        "[Admin] ✓ Todos los shards respondieron PREPARED - enviando COMMIT para empresa {}",
                        empresa_id
                    );

                    let commit_line = format!("COMMIT_EMPRESA {}", empresa_id);
                    
                    for (id, host) in shards {
                        println!(
                            "[Admin] Enviando COMMIT a shard región {} ({})",
                            id, host
                        );
                        act.enviar_a_shard(ctx, id, host, commit_line.clone());
                    }
                    
                    println!("[Admin] ✓ 2PC COMPLETADO exitosamente para empresa {}", empresa_id);
                } else {
                    // ===== FASE 2: ABORT =====
                    println!(
                        "[Admin] ✗ Fallo en PREPARE - enviando ABORT para empresa {}",
                        empresa_id
                    );

                    let abort_line = format!("ABORT_EMPRESA {}", empresa_id);
                    
                    for (id, host) in shards {
                        println!(
                            "[Admin] Enviando ABORT a shard región {} ({})",
                            id, host
                        );
                        act.enviar_a_shard(ctx, id, host, abort_line.clone());
                    }
                    
                    println!("[Admin] ✗ 2PC ABORTADO para empresa {}", empresa_id);
                }
            })
        );
    }
}
// ================= Actor impl ====================
impl Actor for Admin {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Admin] Actor iniciado.");

        let listen_addr = "127.0.0.1:5000".to_string();
        println!("[Admin] escuchando TCP en {}", listen_addr);
        spawn_listener(listen_addr, ctx.address().recipient());

        Self::spawn_terminal_reader(ctx.address().recipient());
    }
}

// ================= Handler TCP ====================
impl Handler<TcpLine> for Admin {
    type Result = Option<String>;

    fn handle(&mut self, msg: TcpLine, ctx: &mut Context<Self>) -> Self::Result {
        let line = msg.0.trim();

        match line {
            "PRINT" => {
                println!("[Admin] Estado de shards:");
                for (id, (host_opt, conn)) in &self.shards {
                    let host_str = host_opt
                        .as_deref()
                        .unwrap_or("<sin líder registrado>");
                    println!(
                        "  Región {} → {} ({})",
                        id,
                        host_str,
                        if conn.is_some() { "Conectado" } else { "No conectado" }
                    );
                }

                Some("OK_PRINT".to_string())
            }

            _ if line.starts_with("REGISTRAR_EMPRESA ") => {
                let path = line["REGISTRAR_EMPRESA ".len()..].trim();
                match self.registrar_empresa(ctx, path) {
                    Ok(resp) => Some(resp),
                    Err(err) => Some(err),
                }
            }

            _ if line.starts_with("CAMBIAR_LIMITE_EMPRESA ") => {
                let rest = line["CAMBIAR_LIMITE_EMPRESA ".len()..].trim();
                let parts: Vec<&str> = rest.split_whitespace().collect();
                if parts.len() < 2 {
                    return Some("ERR CAMBIAR_LIMITE_EMPRESA requires <empresa_id> <nuevo_limite>".to_string());
                }

                let empresa_id = match parts[0].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("ERR invalid empresa_id".to_string()),
                };

                let nuevo_limite = match parts[1].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("ERR invalid nuevo_limite".to_string()),
                };

                // Enviar el comando a todos los shards registrados
                let line_to_send = format!("CAMBIAR_LIMITE_EMPRESA {} {}", empresa_id, nuevo_limite);

                let shard_ids_hosts: Vec<(RegionId, String)> = self
                    .shards
                    .iter()
                    .filter_map(|(id, (addr_opt, _))| {
                        addr_opt.as_ref().map(|addr| (id.clone(), addr.clone()))
                    })
                    .collect();

                if shard_ids_hosts.is_empty() {
                    return Some(
                        "ERR_SIN_LIDERES no hay líderes para CAMBIAR_LIMITE_EMPRESA".to_string()
                    );
                }

                for (id, host) in shard_ids_hosts {
                    self.enviar_a_shard(ctx, id, host, line_to_send.clone());
                }

                Some("OK_CAMBIO_ENVIADO".to_string())
            }

            _ if line.starts_with("CAMBIAR_LIMITE_TARJETA ") => {
                let rest = line["CAMBIAR_LIMITE_TARJETA ".len()..].trim();
                let parts: Vec<&str> = rest.split_whitespace().collect();
                if parts.len() < 2 {
                    return Some("ERR CAMBIAR_LIMITE_TARJETA requires <tarjeta_id> <nuevo_limite>".to_string());
                }

                let tarjeta_id = match parts[0].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("ERR invalid tarjeta_id".to_string()),
                };

                let nuevo_limite = match parts[1].parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("ERR invalid nuevo_limite".to_string()),
                };

                let line_to_send = format!("CAMBIAR_LIMITE_TARJETA {} {}", tarjeta_id, nuevo_limite);

                let shard_ids_hosts: Vec<(RegionId, String)> = self
                    .shards
                    .iter()
                    .filter_map(|(id, (addr_opt, _))| {
                        addr_opt.as_ref().map(|addr| (id.clone(), addr.clone()))
                    })
                    .collect();

                if shard_ids_hosts.is_empty() {
                    return Some(
                        "ERR_SIN_LIDERES no hay líderes para CAMBIAR_LIMITE_TARJETA".to_string()
                    );
                }

                for (id, host) in shard_ids_hosts {
                    self.enviar_a_shard(ctx, id, host, line_to_send.clone());
                }

                Some("OK_CAMBIO_TARJETA_ENVIADO".to_string())
            }

            _ if line.starts_with("CONSULTAR_SALDO_EMPRESA ") => {
                let rest = line["CONSULTAR_SALDO_EMPRESA ".len()..].trim();

                let empresa_id = match rest.parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("ERR invalid empresa_id".to_string()),
                };

                return self.consultar_saldo(
                    ctx,
                    "CONSULTAR_SALDO_EMPRESA",
                    empresa_id
                );
            }

            _ if line.starts_with("CONSULTAR_SALDO_TARJETA ") => {
                let rest = line["CONSULTAR_SALDO_TARJETA ".len()..].trim();

                let tarjeta_id = match rest.parse::<u64>() {
                    Ok(v) => v,
                    Err(_) => return Some("ERR invalid tarjeta_id".to_string()),
                };

                return self.consultar_saldo(
                    ctx,
                    "CONSULTAR_SALDO_TARJETA",
                    tarjeta_id
                );
            } 

            _ if line.starts_with("NUEVO_LIDER ") => {
                // Formato esperado:
                // NUEVO_LIDER <region_id> <addr>
                let rest = &line["NUEVO_LIDER ".len()..];
                let parts: Vec<&str> = rest.split_whitespace().collect();

                if parts.len() < 2 {
                    return Some("ERR NUEVO_LIDER requiere <region> <addr>".to_string());
                }

                let region_id: RegionId = parts[0].to_string();
                let addr = parts[1].to_string();

                match self.shards.get_mut(&region_id) {
                    Some((host_opt, conn_opt)) => {
                        let old = host_opt.as_deref().unwrap_or("<sin líder>");
                        println!(
                            "[Admin] Actualizando líder de región {}: {} -> {}",
                            region_id, old, addr
                        );
                        *host_opt = Some(addr.clone());
                        *conn_opt = None;
                    }
                    None => {
                        println!(
                            "[Admin] NUEVO_LIDER para región {} que no existía, insertando {}",
                            region_id, addr
                        );
                        self.shards.insert(region_id, (Some(addr.clone()), None));
                    }
                }

                Some("OK_NUEVO_LIDER_ADMIN".to_string())
            }

            _ => {
                println!("[Admin] Comando TCP desconocido: '{}'", line);
                None
            }
        }
    }
}