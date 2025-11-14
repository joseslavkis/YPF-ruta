use crate::central_server::server::CentralServer;
use crate::utils::messages::{
    ActMsgSendToSubserver, ActMsgSubserverDisconnected, SubserverToCentralMsg,
};
use actix::prelude::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;

pub struct SubserverConnection {
    subserver_id: usize,
    central_addr: Addr<CentralServer>,
    writer: Option<OwnedWriteHalf>,
}

impl SubserverConnection {
    pub fn new(subserver_id: usize, stream: TcpStream, central_addr: Addr<CentralServer>) -> Self {
        let (reader, writer) = stream.into_split();
        let central_addr_clone = central_addr.clone();
        actix::spawn(async move {
            subserver_read_loop(subserver_id, reader, central_addr_clone).await;
        });

        SubserverConnection {
            subserver_id,
            central_addr,
            writer: Some(writer),
        }
    }
}

impl Actor for SubserverConnection {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[SubserverConn {}] Actor iniciado", self.subserver_id);
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!("[SubserverConn {}] Actor detenido", self.subserver_id);
        self.central_addr.do_send(ActMsgSubserverDisconnected {
            subserver_id: self.subserver_id as u32,
        });
    }
}

async fn subserver_read_loop(
    subserver_id: usize,
    mut reader: OwnedReadHalf,
    central_addr: Addr<CentralServer>,
) {
    loop {
        match reader.read_u32().await {
            Ok(len) if len > 0 => {
                let mut buf = vec![0u8; len as usize];

                if let Err(e) = reader.read_exact(&mut buf).await {
                    println!(
                        "[SubserverConn {}] Error leyendo payload: {}",
                        subserver_id, e
                    );
                    break;
                }

                //deserializa el enum general SubserverToCentralMsg
                match bincode::deserialize::<SubserverToCentralMsg>(&buf) {
                    Ok(SubserverToCentralMsg::ReportBulk(msg)) => {
                        central_addr.do_send(msg);
                    }
                    Ok(SubserverToCentralMsg::BalanceCheckQuery(msg)) => {
                        central_addr.do_send(msg);
                    }
                    Ok(SubserverToCentralMsg::Coordinator(msg)) => {
                        central_addr.do_send(msg);
                    }
                    Ok(SubserverToCentralMsg::Handshake(_)) => {
                        println!(
                            "[SubserverConn {}] Handshake recibido (ignorado, ya manejado)",
                            subserver_id
                        );
                    }
                    Err(e) => {
                        println!(
                            "[SubserverConn {}] Error deserializando: {}",
                            subserver_id, e
                        );
                    }
                }
            }
            Ok(_) => {
                println!("[SubserverConn {}] Conexión cerrada (len 0)", subserver_id);
                break;
            }
            Err(e) => {
                println!(
                    "[SubserverConn {}] Error de lectura (desconexión): {}",
                    subserver_id, e
                );
                break;
            }
        }
    }
    central_addr.do_send(ActMsgSubserverDisconnected {
        subserver_id: subserver_id as u32,
    });
}

//recibe órdenes del Cerebro y las escribe en el socket.
impl Handler<ActMsgSendToSubserver> for SubserverConnection {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: ActMsgSendToSubserver, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(mut writer) = self.writer.take() {
            let subserver_id = self.subserver_id;

            Box::pin(
                async move {
                    let mut should_stop = false;

                    //serializa el enum CentralToSubserverMsg
                    if let Ok(payload) = bincode::serialize(&msg.0) {
                        let len = payload.len() as u32;

                        if writer.write_u32(len).await.is_err()
                            || writer.write_all(&payload).await.is_err()
                        {
                            println!("[SubserverConn {}] Error enviando mensaje", subserver_id);
                            should_stop = true;
                        } else {
                            writer.flush().await.ok();
                            println!(
                                "[SubserverConn {}] Mensaje enviado al subservidor",
                                subserver_id
                            );
                        }
                    }

                    (writer, should_stop)
                }
                .into_actor(self)
                .map(|(w, should_stop), act, ctx| {
                    if should_stop {
                        ctx.stop();
                    } else {
                        act.writer = Some(w);
                    }
                }),
            )
        } else {
            Box::pin(fut::ready(()))
        }
    }
}
