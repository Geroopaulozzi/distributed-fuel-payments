use actix::prelude::*;
use serde::Deserialize;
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
#[derive(Deserialize)]
struct ShardJson {
    id: RegionId,
    addr: String,
}

#[derive(Deserialize)]
struct AdminJson {
    shards: Vec<ShardJson>,
}


// =================== Actor Admin ==================
pub struct Admin {
    pub shards: HashMap<RegionId, (String, Option<TcpClient>)>,
}

impl Admin {
    pub fn start_from_json(path: &str) -> std::io::Result<Self> {
        let data = fs::read_to_string(path)?;
        let parsed: AdminJson = serde_json::from_str(&data)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        let mut shards = HashMap::new();
        for s in parsed.shards {
            shards.insert(s.id, (s.addr, None));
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
}

// ================= Actor impl ====================
impl Actor for Admin {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Admin] Actor iniciado.");

        // Listener TCP para recibir comandos (ej. PRINT)
        let listen_addr = "127.0.0.1:5000".to_string();
        println!("[Admin] escuchando TCP en {}", listen_addr);
        spawn_listener(listen_addr, ctx.address().recipient());

        Self::spawn_terminal_reader(ctx.address().recipient());
    }
}

// ================= Handler TCP ====================
impl Handler<TcpLine> for Admin {
    type Result = Option<String>;

    fn handle(&mut self, msg: TcpLine, _ctx: &mut Context<Self>) -> Self::Result {
        let line = msg.0.trim();
        match line {
            "PRINT" => {
                println!("[Admin] Estado de shards:");
                for (id, (host, conn)) in &self.shards {
                    println!(
                        "  Shard {} → {} ({})",
                        id,
                        host,
                        if conn.is_some() { "Conectado" } else { "No conectado" }
                    );
                }
                Some("OK_PRINT".to_string())
            }
            
            _ => {
                println!("[Admin] Comando TCP desconocido: '{}'", line);
                None
            }
        }
    }
}