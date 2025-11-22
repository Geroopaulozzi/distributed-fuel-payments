use actix::prelude::*;
use tokio::net::{TcpListener as TokioTcpListener, TcpStream as TokioTcpStream};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use std::io;

/// Mensaje Actix que contiene una línea recibida por TCP.
#[derive(Message, Clone)]
#[rtype(result = "()")]
pub struct TcpLine(pub String);

/// Lanza un listener TCP asíncrono en `addr`. Cada línea recibida
/// se envía vía `recipient.do_send(TcpLine(line))`.
pub fn spawn_listener(addr: String, recipient: Recipient<TcpLine>) {
    actix_rt::spawn(async move {
        match TokioTcpListener::bind(&addr).await {
            Ok(listener) => {
                println!("[ypf_tcp] listening on {}", addr);
                loop {
                    match listener.accept().await {
                        Ok((socket, peer)) => {
                            let rec = recipient.clone();
                            tokio::spawn(async move {
                                let mut reader = TokioBufReader::new(socket);
                                let mut line = String::new();
                                loop {
                                    line.clear();
                                    match reader.read_line(&mut line).await {
                                        Ok(0) => break, // conexión cerrada
                                        Ok(_) => {
                                            let s = line.trim_end().to_string();
                                            let _ = rec.do_send(TcpLine(s));
                                        }
                                        Err(e) => {
                                            eprintln!("[ypf_tcp] read error {}: {}", peer, e);
                                            break;
                                        }
                                    }
                                }
                                println!("[ypf_tcp] connection closed: {}", peer);
                            });
                        }
                        Err(e) => {
                            eprintln!("[ypf_tcp] accept error: {}", e);
                            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        }
                    }
                }
            }
            Err(e) => eprintln!("[ypf_tcp] bind {} failed: {}", addr, e),
        }
    });
}

/// Envía `msg` (añade '\n'), luego lee una línea de respuesta. Usar desde contextos async.
pub async fn tcp_send(addr: &str, msg: &str) -> io::Result<String> {
    let mut stream = TokioTcpStream::connect(addr).await?;
    stream.write_all(msg.as_bytes()).await?;
    stream.write_all(b"\n").await?;
    stream.flush().await?;
    let mut reader = TokioBufReader::new(stream);
    let mut resp = String::new();
    reader.read_line(&mut resp).await?;
    Ok(resp)
}