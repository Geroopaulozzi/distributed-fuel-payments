use actix::prelude::*;
use tokio::net::{TcpListener as TokioTcpListener, TcpStream as TokioTcpStream};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use std::io;

#[derive(Message, Clone)]
#[rtype(result = "()")]
pub struct TcpLine(pub String);

pub struct TcpRouter {
    pub dest: Recipient<TcpLine>,
}

impl Actor for TcpRouter {
    type Context = Context<Self>;
}

#[derive(Message)]
#[rtype(result = "()")]
struct RoutedLine(pub String);

impl Handler<RoutedLine> for TcpRouter {
    type Result = ();

    fn handle(&mut self, msg: RoutedLine, _ctx: &mut Context<Self>) {
        let _ = self.dest.do_send(TcpLine(msg.0));
    }
}

pub fn spawn_listener(addr: String, dest: Recipient<TcpLine>) {
    // 1) Crear actor router que reenvía hacia Actix de manera segura
    let router_addr = TcpRouter { dest }.start();

    // 2) Canal Tokio -> Actix (nunca se bloquea)
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();

    // 3) Task Actix que lee ese canal y reenvía al actor Router
    actix_rt::spawn(async move {
        while let Some(line) = rx.recv().await {
            let _ = router_addr.do_send(RoutedLine(line));
        }
    });

    // 4) Task Tokio que acepta conexiones y lee líneas
    tokio::spawn(async move {
        match TokioTcpListener::bind(&addr).await {
            Ok(listener) => {
                println!("[ypf_tcp] listening on {}", addr);

                loop {
                    let (socket, peer) = match listener.accept().await {
                        Ok(x) => x,
                        Err(e) => {
                            eprintln!("[ypf_tcp] accept error: {}", e);
                            continue;
                        }
                    };

                    let tx2 = tx.clone();

                    tokio::spawn(async move {
                        let (read_half, mut write_half) = tokio::io::split(socket);
                        let mut reader = TokioBufReader::new(read_half);

                        loop {
                            let mut line = String::new();

                            match reader.read_line(&mut line).await {
                                Ok(0) => {
                                    println!("[ypf_tcp] connection closed {}", peer);
                                    break;
                                }
                                Ok(_) => {
                                    let clean = line.trim_end_matches(&['\r','\n'][..]).to_string();

                                    if tx2.send(clean).is_err() {
                                        break;
                                    }

                                    // ACK CORREGIDO
                                    if let Err(e) = write_half.write_all(b"ACK\n").await {
                                        eprintln!("[ypf_tcp] ACK error {}: {}", peer, e);
                                        break;
                                    }
                                    if let Err(e) = write_half.flush().await {
                                        eprintln!("[ypf_tcp] flush error {}: {}", peer, e);
                                        break;
                                    }
                                }
                                Err(e) => {
                                    eprintln!("[ypf_tcp] read error {}: {}", peer, e);
                                    break;
                                }
                            }
                        }
                    });
                }
            }
            Err(e) => {
                eprintln!("[ypf_tcp] bind error {}: {}", addr, e);
            }
        }
    });
}

pub async fn tcp_send(addr: &str, msg: &str) -> io::Result<String> {
    let mut stream = TokioTcpStream::connect(addr).await?;
    stream.write_all(msg.as_bytes()).await?;
    stream.write_all(b"\n").await?;
    stream.flush().await?;

    let mut reader = TokioBufReader::new(stream);
    let mut resp = String::new();
    reader.read_line(&mut resp).await?;
    Ok(resp.trim_end().to_string())
}
