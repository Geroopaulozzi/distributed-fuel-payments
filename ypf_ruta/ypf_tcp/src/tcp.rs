use actix::prelude::*;
use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use std::io;
use std::sync::Arc;

#[derive(Message, Clone)]
#[rtype(result = "Option<String>")]
pub struct TcpLine(pub String);

/// Actor-safe handler de líneas TCP
pub type LineHandler = Arc<dyn Fn(String) + Send + Sync>;

/// Spawn listener TCP que reenvía líneas a un actor Actix mediante `Recipient<TcpLine>`
pub fn spawn_listener(addr: String, dest: Recipient<TcpLine>) {
    let dest_arc = Arc::new(dest);

    tokio::spawn(async move {
        let listener = match TcpListener::bind(&addr).await {
            Ok(l) => {
                println!("[TCP] Listening on {}", addr);
                l
            }
            Err(e) => {
                eprintln!("[TCP] Bind error {}: {}", addr, e);
                return;
            }
        };

        loop {
            let (socket, peer) = match listener.accept().await {
                Ok(x) => x,
                Err(e) => {
                    eprintln!("[TCP] Accept error: {}", e);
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
                            println!("[TCP] Connection closed: {}", peer);
                            break;
                        }
                        Ok(_) => {
                            let clean = line.trim_end_matches(&['\r','\n'][..]).to_string();

                            // Enviar al actor y esperar respuesta opcional
                            let recipient = (*dest_clone).clone();
                            match recipient.send(TcpLine(clean.clone())).await {
                                Ok(Some(resp)) => {
                                    if let Err(e) = write_half.write_all(format!("{}\n", resp).as_bytes()).await {
                                        eprintln!("[TCP] Write response error {}: {}", peer, e);
                                        break;
                                    }
                                    if let Err(e) = write_half.flush().await {
                                        eprintln!("[TCP] Flush error {}: {}", peer, e);
                                        break;
                                    }
                                }
                                Ok(None) => {
                                    // responder ACK
                                    if let Err(e) = write_half.write_all(b"ACK\n").await {
                                        eprintln!("[TCP] ACK error {}: {}", peer, e);
                                        break;
                                    }
                                    if let Err(e) = write_half.flush().await {
                                        eprintln!("[TCP] Flush error {}: {}", peer, e);
                                        break;
                                    }
                                }
                                Err(e) => {
                                    eprintln!("[TCP] Mailbox send error {}: {}", peer, e);
                                    // try to ACK anyway
                                    let _ = write_half.write_all(b"ACK\n").await;
                                    let _ = write_half.flush().await;
                                    break;
                                }
                            }
                        }
                        Err(e) => {
                            eprintln!("[TCP] Read error {}: {}", peer, e);
                            break;
                        }
                    }
                }
            });
        }
    });
}

/// Enviar mensaje TCP con ACK, opcionalmente se pueden agregar retries
pub async fn tcp_send(addr: &str, msg: &str) -> io::Result<String> {
    let mut retries = 3;
    loop {
        match TcpStream::connect(addr).await {
            Ok(mut stream) => {
                stream.write_all(msg.as_bytes()).await?;
                stream.write_all(b"\n").await?;
                stream.flush().await?;

                let mut reader = BufReader::new(stream);
                let mut resp = String::new();
                reader.read_line(&mut resp).await?;
                return Ok(resp.trim_end().to_string());
            }
            Err(e) => {
                retries -= 1;
                if retries == 0 {
                    return Err(e);
                } else {
                    println!("[TCP] Retry connecting to {}...", addr);
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                }
            }
        }
    }
}
