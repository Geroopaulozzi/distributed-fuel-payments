use actix::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use ypf_tcp::{spawn_listener, TcpClient, TcpLine};

pub type RegionId = u64;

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

        // Ahora el JSON es: { "regiones": [1, 4] }
        for region_id in parsed.regiones {
            println!("[Admin] Registrando región {} sin líder inicial", region_id);
            // addr = None, conn = None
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
        let prev_conn = self.shards.get_mut(&shard_id).and_then(|(_, c)| c.take());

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
                        println!("[Admin] Respuesta desde shard {}: {}", shard_id, resp);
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
                    if let Some((_, slot)) = act.shards.get_mut(&shard_id) {
                        *slot = nuevo_conn;
                    }
                }),
        );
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

        let region_id = empresa.region_id;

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

        //  Debe haber líder para esa región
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

        let empresa_shard = EmpresaParaShard {
            empresa_id,
            nombre: empresa.nombre,
            region_id,
            limite_empresa: empresa.limite_empresa,
            tarjetas: tarjetas_shard,
        };

        let line_to_send = serde_json::to_string(&empresa_shard)
            .map_err(|e| format!("Error serializando para shard: {}", e))?;

        // Enviar a TODOS los líderes conocidos (solo regiones con addr = Some)
        let shard_ids_hosts: Vec<(RegionId, String)> = self
            .shards
            .iter()
            .filter_map(|(id, (addr_opt, _))| {
                addr_opt.as_ref().map(|addr| (*id, addr.clone()))
            })
            .collect();

        if shard_ids_hosts.is_empty() {
            eprintln!(
                "[Admin] No hay ningún líder registrado en ninguna región. No se puede registrar la empresa {}.",
                empresa_id
            );
            return Err("ERR_SIN_LIDERES en ningún cluster".to_string());
        }

        for (id, host) in shard_ids_hosts {
            println!(
                "[Admin] Enviando registro de empresa {} a shard región {} ({})",
                empresa_shard.empresa_id, id, host
            );
            self.enviar_a_shard(ctx, id, host, line_to_send.clone());
        }

        Ok("OK_REGISTRAR_EMPRESA".to_string())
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
                        addr_opt.as_ref().map(|addr| (*id, addr.clone()))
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
                        addr_opt.as_ref().map(|addr| (*id, addr.clone()))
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
            _ if line.starts_with("NUEVO_LIDER ") => {
                // Formato esperado:
                // NUEVO_LIDER <region_id> <addr>
                let rest = &line["NUEVO_LIDER ".len()..];
                let parts: Vec<&str> = rest.split_whitespace().collect();

                if parts.len() < 2 {
                    return Some(
                        "ERR NUEVO_LIDER requiere <region_id> <addr>".to_string()
                    );
                }

                let region_id: RegionId = match parts[0].parse() {
                    Ok(v) => v,
                    Err(_) => return Some("ERR invalid region_id".to_string()),
                };

                let addr = parts[1].to_string();

                match self.shards.get_mut(&region_id) {
                    Some((host_opt, conn_opt)) => {
                        let old = host_opt
                            .as_deref()
                            .unwrap_or("<sin líder>");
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
                        self.shards
                            .insert(region_id, (Some(addr.clone()), None));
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
