use actix::prelude::*;

pub struct SubserverConnection {
    subserver_id: u32,
    central_addr: Addr<CentralServer>,
    stream: Option<TcpStream>,
    writer: Option<OwnedWriteHalf>,
}

impl SubserverConnection {
    pub fn new(
        subserver_id: u32,
        stream: TcpStream,
        central_addr: Addr<CentralServer>,
    ) -> Self {
        SubserverConnection {
            subserver_id,
            central_addr,
            stream: Some(stream),
            writer: None,
        }
    }
}

impl Actor for SubserverConnection {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!(
            "[SubserverConn {}] Actor iniciado",
            self.subserver_id
        );

        let stream = match self.stream.take() {
            Some(s) => s,
            None => {
                println!(
                    "[SubserverConn {}] Error: no hay stream disponible",
                    self.subserver_id
                );
                return;
            }
        };
        let (reader, writer) = stream.into_split();
        self.writer = Some(writer);

        let subserver_id = self.subserver_id;
        let central = self.central_addr.clone();

        actix::spawn(async move {
            subserver_read_loop(subserver_id, reader, central).await;
        });
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!(
            "[SubserverConn {}] Actor detenido",
            self.subserver_id
        );
        self.central_addr.do_send(ActMsgSubserverDisconnected {
            subserver_id: self.subserver_id,
        });
    }
}

async fn subserver_read_loop(
    subserver_id: u32,
    mut reader: OwnedReadHalf,
    central_addr: Addr<CentralServer>,
) {
   loop {
       let mut buf = vec![0u8; 1024];
       match reader.read(&mut buf).await {
           Ok(0) => {
               // Conexión cerrada
               println!("[SubserverConn {}] Conexión cerrada", subserver_id);
               central_addr.do_send(ActMsgSubserverDisconnected {
                   subserver_id,
               });
               return;
           }
           Ok(n) => {
               // Procesar datos leídos
               let data = &buf[..n];
               central_addr.do_send(ActMsgSubserverData {
                   subserver_id,
                   data: data.to_vec(),
               });
           }
           Err(e) => {
               eprintln!("[SubserverConn {}] Error leyendo: {}", subserver_id, e);
               central_addr.do_send(ActMsgSubserverError {
                   subserver_id,
                   error: e.to_string(),
               });
               return;
           }
       }
   }
}