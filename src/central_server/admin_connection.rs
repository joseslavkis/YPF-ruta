use crate::central_server::server::CentralServer;
use crate::utils::messages::{
    ActMsgAdminDisconnected, ActMsgAdminRequest, ActMsgSendToAdmin, AdminToCentralMsg,
};
use actix::prelude::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;

pub struct AdminConnection {
    admin_id: u32,
    central_addr: Addr<CentralServer>,
    writer: Option<OwnedWriteHalf>,
}

impl AdminConnection {
    pub fn new(admin_id: u32, stream: TcpStream, central_addr: Addr<CentralServer>) -> Self {
        let (reader, writer) = stream.into_split();

        actix::spawn(admin_read_loop(admin_id, reader, central_addr.clone()));

        AdminConnection {
            admin_id,
            central_addr,
            writer: Some(writer),
        }
    }
}

impl Actor for AdminConnection {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[AdminConn {}] Actor iniciado", self.admin_id);
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!("[AdminConn {}] Actor detenido", self.admin_id);
        //notifica al cerebro del server central que este admin se desconectó
        self.central_addr.do_send(ActMsgAdminDisconnected {
            admin_id: self.admin_id,
        });
    }
}

async fn admin_read_loop(
    admin_id: u32,
    mut reader: OwnedReadHalf,
    central_addr: Addr<CentralServer>,
) {
    loop {
        match reader.read_u32().await {
            Ok(len) if len > 0 => {
                let mut buf = vec![0u8; len as usize];

                if let Err(e) = reader.read_exact(&mut buf).await {
                    println!("[AdminConn {}] Error leyendo payload: {}", admin_id, e);
                    break;
                }

                //deserializa el enum general AdminToCentralMsg
                match bincode::deserialize::<AdminToCentralMsg>(&buf) {
                    Ok(msg) => {
                        //envuelve el enum en el mensaje Actix
                        central_addr.do_send(ActMsgAdminRequest(msg));
                    }
                    Err(e) => {
                        println!("[AdminConn {}] Error deserializando: {}", admin_id, e);
                    }
                }
            }
            Ok(_) => {
                println!("[AdminConn {}] Conexión cerrada (len 0)", admin_id);
                break;
            }
            Err(e) => {
                println!(
                    "[AdminConn {}] Error de lectura (desconexión): {}",
                    admin_id, e
                );
                break;
            }
        }
    }
    central_addr.do_send(ActMsgAdminDisconnected { admin_id });
}

//recibe órdenes del cerebro y las escribe en el socket.
impl Handler<ActMsgSendToAdmin> for AdminConnection {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: ActMsgSendToAdmin, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(mut writer) = self.writer.take() {
            let admin_id = self.admin_id;

            Box::pin(
                async move {
                    let mut should_stop = false;

                    //serializa el enum CentralToAdminMsg
                    if let Ok(payload) = bincode::serialize(&msg.0) {
                        let len = payload.len() as u32;

                        if writer.write_u32(len).await.is_err()
                            || writer.write_all(&payload).await.is_err()
                        {
                            println!("[AdminConn {}] Error enviando mensaje", admin_id);
                            should_stop = true;
                        } else {
                            writer.flush().await.ok();
                            println!("[AdminConn {}] Mensaje enviado al admin", admin_id);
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
