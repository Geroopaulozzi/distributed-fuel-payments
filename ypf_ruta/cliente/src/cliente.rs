use actix::prelude::*;
use serde::Deserialize;
use std::collections::HashMap;
use std::fs;
use ypf_estacion::estacion::EstacionId;
use ypf_tcp::{TcpClient, TcpLine};

#[derive(Message)]
#[rtype(result = "()")]
pub struct SendTcp {
    pub estacion_id: EstacionId,
    pub line: String,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct PrintState;

#[derive(Message)]
#[rtype(result = "()")]
pub struct CargarVehiculo {
    pub estacion_id: EstacionId,
    pub surtidor_id: u32,
    pub tarjeta_id: u64,
    pub monto: u64,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct EstacionesOnline;

#[derive(Deserialize)]
pub struct ClienteJson {
    pub cliente_id: u64,
    pub nombre: String,
    pub estaciones: Vec<EstacionJson>,
}

#[derive(Deserialize)]
pub struct EstacionJson {
    pub estacion_id: EstacionId,
    pub host: String,
}

pub struct Cliente {
    pub cliente_id: u64,
    pub nombre: String,
    pub estaciones: HashMap<EstacionId, (String, Option<TcpClient>)>,
}

impl Cliente {
    pub fn start_from_json(path: &str) -> std::io::Result<Self> {
        let data = fs::read_to_string(path)?;
        let parsed: ClienteJson = serde_json::from_str(&data)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        let mut estaciones = HashMap::new();
        for est in parsed.estaciones {
            estaciones.insert(est.estacion_id, (est.host, None));
        }

        Ok(Self {
            cliente_id: parsed.cliente_id,
            nombre: parsed.nombre,
            estaciones,
        })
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

impl Actor for Cliente {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[Cliente {}] Actor iniciado.", self.cliente_id);

        Self::spawn_terminal_reader(ctx.address().recipient());

        let port = 4500u16 + (self.cliente_id as u16);
        let listener = format!("127.0.0.1:{port}");

        println!(
            "[Cliente {}] Listening TCP en {}",
            self.cliente_id, listener
        );

        ypf_tcp::spawn_listener(listener, ctx.address().recipient());
    }
}

impl Handler<TcpLine> for Cliente {
    type Result = Option<String>;

    fn handle(&mut self, msg: TcpLine, ctx: &mut Context<Self>) -> Self::Result {
        let line = msg.0.trim();
        let parts: Vec<&str> = line.split_whitespace().collect();

        if parts.is_empty() {
            return None;
        }

        match parts[0].to_uppercase().as_str() {
            "PRINT" => ctx.address().do_send(PrintState),

            "CARGAR_VEHICULO" if parts.len() >= 5 => {
                let estacion_id: EstacionId = match parts[1].parse() {
                    Ok(id) => id,
                    Err(_) => {
                        println!(
                            "[Cliente {}] CARGAR_VEHICULO: estacion_id inválido: {}",
                            self.cliente_id, parts[1]
                        );
                        return None;
                    }
                };

                let surtidor_id: u32 = match parts[2].parse() {
                    Ok(id) => id,
                    Err(_) => {
                        println!(
                            "[Cliente {}] CARGAR_VEHICULO: surtidor_id inválido: {}",
                            self.cliente_id, parts[2]
                        );
                        return None;
                    }
                };

                let tarjeta_id: u64 = match parts[3].parse() {
                    Ok(id) => id,
                    Err(_) => {
                        println!(
                            "[Cliente {}] CARGAR_VEHICULO: tarjeta_id inválido: {}",
                            self.cliente_id, parts[3]
                        );
                        return None;
                    }
                };

                let monto: u64 = match parts[4].parse() {
                    Ok(m) => m,
                    Err(_) => {
                        println!(
                            "[Cliente {}] CARGAR_VEHICULO: monto inválido: {}",
                            self.cliente_id, parts[4]
                        );
                        return None;
                    }
                };

                ctx.address().do_send(CargarVehiculo {
                    estacion_id,
                    surtidor_id,
                    tarjeta_id,
                    monto,
                });
            }

            "ONLINE" => ctx.address().do_send(EstacionesOnline),

            _ => println!("[Cliente] Comando desconocido: {}", line),
        }

        None
    }
}

impl Handler<CargarVehiculo> for Cliente {
    type Result = ();

    fn handle(&mut self, msg: CargarVehiculo, ctx: &mut Context<Self>) {
        if self.estaciones.contains_key(&msg.estacion_id) {
            let line = format!(
                "NUEVO_VEHICULO {} {} {}",
                msg.surtidor_id, msg.tarjeta_id, msg.monto
            );

            ctx.address().do_send(SendTcp {
                estacion_id: msg.estacion_id,
                line,
            });
        } else {
            println!(
                "[Cliente {}] CARGAR_VEHICULO: estación {} no conocida.",
                self.cliente_id, msg.estacion_id
            );
        }
    }
}

impl Handler<PrintState> for Cliente {
    type Result = ();

    fn handle(&mut self, _msg: PrintState, _ctx: &mut Context<Self>) {
        println!("=== Cliente {} ===", self.cliente_id);
        println!("Nombre: {}", self.nombre);

        for (id, (host, conn)) in &self.estaciones {
            println!(
                "  Estación {} → {} ({})",
                id,
                host,
                if conn.is_some() {
                    "Conectado"
                } else {
                    "No conectado"
                }
            );
        }

        println!("==================");
    }
}

impl Handler<EstacionesOnline> for Cliente {
    type Result = ();

    fn handle(&mut self, _msg: EstacionesOnline, ctx: &mut Context<Self>) {
        for (eid, _) in self.estaciones.keys().copied().zip(0..) {
            ctx.address().do_send(SendTcp {
                estacion_id: eid,
                line: "ONLINE".to_string(),
            });
        }
    }
}

impl Handler<SendTcp> for Cliente {
    type Result = ();

    fn handle(&mut self, msg: SendTcp, ctx: &mut Context<Self>) {
        let estacion_id = msg.estacion_id;

        if let Some((host, conn_slot)) = self.estaciones.get_mut(&estacion_id) {
            let host_cloned = host.clone();
            let prev_conn = conn_slot.take();
            let line = msg.line.clone();

            ctx.spawn(
                enviar_linea(prev_conn, host_cloned.clone(), line)
                    .into_actor(self)
                    .map(move |(nuevo_conn, resp), act, _| {
                        if let Some((_, slot)) = act.estaciones.get_mut(&estacion_id) {
                            *slot = nuevo_conn;
                        }

                        if let Some(r) = resp {
                            println!("[Cliente] Respuesta desde {}: {}", host_cloned, r);
                        } else {
                            println!("[Cliente] Sin respuesta desde {}", host_cloned);
                        }
                    }),
            );
        }
    }
}

async fn enviar_linea(
    cliente: Option<TcpClient>,
    host: String,
    line: String,
) -> (Option<TcpClient>, Option<String>) {
    let mut cli = match cliente {
        Some(c) => c,
        None => match TcpClient::connect(&host).await {
            Ok(c) => {
                println!("[Cliente] Conectado a {}", host);
                c
            }
            Err(e) => {
                eprintln!("[Cliente] Error conectando a {}: {}", host, e);
                return (None, None);
            }
        },
    };

    match cli.send_line(&line).await {
        Ok(resp) => (Some(cli), Some(resp)),
        Err(e) => {
            eprintln!("[Cliente] Error enviando a {}: {}", host, e);
            (None, None)
        }
    }
}
