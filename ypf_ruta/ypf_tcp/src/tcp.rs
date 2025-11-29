use actix::prelude::*;
use std::io;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

#[derive(Message, Clone)]
#[rtype(result = "Option<String>")]
pub struct TcpLine(pub String);

pub type LineHandler = Arc<dyn Fn(String) + Send + Sync>;

/// Spawn listener TCP que reenvía líneas a un actor Actix 
pub fn spawn_listener(addr: String, dest: Recipient<TcpLine>) {
    let dest_arc = Arc::new(dest);

    tokio::spawn(async move {
        let listener = match TcpListener::bind(&addr).await {
            Ok(l) => {
                println!("[TCP] Listening on {addr}");
                l
            }
            Err(e) => {
                eprintln!("[TCP] Bind error {addr}: {e}");
                return;
            }
        };

        loop {
            let (socket, peer) = match listener.accept().await {
                Ok(x) => x,
                Err(e) => {
                    eprintln!("[TCP] Accept error: {e}");
                    continue;
                }
            };

            let dest_clone = dest_arc.clone();

            tokio::spawn(async move {
                let (read_half, mut write_half) = socket.into_split();
                let mut reader = BufReader::new(read_half);
                let mut line = String::new();

                loop {
                    line.clear();
                    match reader.read_line(&mut line).await {
                        Ok(0) => {
                            println!("[TCP] Connection closed: {peer}");
                            break;
                        }
                        Ok(_) => {
                            let clean = line.trim_end_matches(&['\r', '\n'][..]).to_string();

                            // Enviar al actor y esperar respuesta opcional
                            let recipient = (*dest_clone).clone();
                            match recipient.send(TcpLine(clean.clone())).await {
                                Ok(Some(resp)) => {
                                    if let Err(e) =
                                        write_half.write_all(format!("{resp}\n").as_bytes()).await
                                    {
                                        eprintln!("[TCP] Write response error {peer}: {e}");
                                        break;
                                    }
                                    if let Err(e) = write_half.flush().await {
                                        eprintln!("[TCP] Flush error {peer}: {e}");
                                        break;
                                    }
                                }
                                Ok(None) => {
                                    // responder ACK
                                    if let Err(e) = write_half.write_all(b"ACK\n").await {
                                        eprintln!("[TCP] ACK error {peer}: {e}");
                                        break;
                                    }
                                    if let Err(e) = write_half.flush().await {
                                        eprintln!("[TCP] Flush error {peer}: {e}");
                                        break;
                                    }
                                }
                                Err(e) => {
                                    eprintln!("[TCP] Mailbox send error {peer}: {e}");
                                    // try to ACK anyway
                                    let _ = write_half.write_all(b"ACK\n").await;
                                    let _ = write_half.flush().await;
                                    break;
                                }
                            }
                        }
                        Err(e) => {
                            eprintln!("[TCP] Read error {peer}: {e}");
                            break;
                        }
                    }
                }
            });
        }
    });
}

/* ============================================================
   Cliente TCP con conexión persistente 
   ============================================================ */
#[derive(Debug)]
pub struct TcpClient {
    addr: String,
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

impl TcpClient {
    /// Conecta una sola vez y deja la conexión abierta
    pub async fn connect(addr: &str) -> io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        let (read_half, write_half) = stream.into_split();

        Ok(Self {
            addr: addr.to_string(),
            reader: BufReader::new(read_half),
            writer: write_half,
        })
    }

    /// Envía una línea y espera una respuesta (request/response)
    pub async fn send_line(&mut self, msg: &str) -> io::Result<String> {
        // Escribimos el mensaje
        self.writer.write_all(msg.as_bytes()).await?;
        self.writer.write_all(b"\n").await?;
        self.writer.flush().await?;

        // Leemos la respuesta
        let mut resp = String::new();
        let n = self.reader.read_line(&mut resp).await?;

        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("Conexión cerrada por el servidor {}", self.addr),
            ));
        }

        Ok(resp.trim_end_matches(&['\r', '\n'][..]).to_string())
    }
}

