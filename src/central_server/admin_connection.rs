use actix::prelude::*;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use crate::central_server::server::CentralServer;
use crate::utils::messages::ActMsgAdminDisconnected;

pub struct AdminConnection {
    admin_id: u32,
    central_addr: Addr<CentralServer>,
    stream: Option<TcpStream>,
    writer: Option<OwnedWriteHalf>,
}

impl AdminConnection {
    pub fn new(
        admin_id: u32,
        stream: TcpStream,
        central_addr: Addr<CentralServer>,
    ) -> Self {
        AdminConnection {
            admin_id,
            central_addr,
            stream: Some(stream),
            writer: None,
        }
    }
}

impl Actor for AdminConnection {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!(
            "[AdminConn {}] Actor iniciado",
            self.admin_id
        );

        let stream = match self.stream.take() {
            Some(s) => s,
            None => {
                println!(
                    "[AdminConn {}] Error: no hay stream disponible",
                    self.admin_id
                );
                return;
            }
        };
        let (reader, writer) = stream.into_split();
        self.writer = Some(writer);

        let admin_id = self.admin_id;
        let central = self.central_addr.clone();

        actix::spawn(async move {
            admin_read_loop(admin_id, reader, central).await;
        });
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!(
            "[AdminConn {}] Actor detenido",
            self.admin_id
        );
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
       let mut buf = vec![0u8; 1024];
       match reader.read(&mut buf).await {
           Ok(0) => {
               // Conexión cerrada
               println!("[AdminConn {}] Conexión cerrada", admin_id);
               central_addr.do_send(ActMsgAdminDisconnected {
                   admin_id,
               });
               return;
           }
           Ok(n) => {
               // Procesar datos leídos
               let data = &buf[..n];
               central_addr.do_send(ActMsgAdminData {
                   admin_id,
                   data: data.to_vec(),
               });
           }
           Err(e) => {
               eprintln!("[AdminConn {}] Error leyendo: {}", admin_id, e);
               central_addr.do_send(ActMsgAdminError {
                   admin_id,
                   error: e.to_string(),
               });
               return;
           }
       }
   }
}