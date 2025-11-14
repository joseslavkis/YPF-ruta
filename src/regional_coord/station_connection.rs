use crate::regional_coord::coordinator::RegionalCoordinator;
use crate::utils::messages::*;
use actix::prelude::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;

pub struct StationConnection {
    station_id: u32,
    coordinator_addr: Addr<RegionalCoordinator>,
    stream: Option<TcpStream>,
    writer: Option<OwnedWriteHalf>,
}

impl StationConnection {
    pub fn new(
        station_id: u32,
        stream: TcpStream,
        coordinator_addr: Addr<RegionalCoordinator>,
    ) -> Self {
        StationConnection {
            station_id,
            coordinator_addr,
            stream: Some(stream),
            writer: None,
        }
    }
}

impl Actor for StationConnection {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[StationConn {}] Actor iniciado", self.station_id);

        let stream = match self.stream.take() {
            Some(s) => s,
            None => {
                println!(
                    "[StationConn {}] Error: no hay stream disponible",
                    self.station_id
                );
                return;
            }
        };
        let (reader, writer) = stream.into_split();
        self.writer = Some(writer);

        let station_id = self.station_id;
        let coordinator = self.coordinator_addr.clone();

        actix::spawn(async move {
            station_read_loop(station_id, reader, coordinator).await;
        });
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!("[StationConn {}] Actor detenido", self.station_id);
        self.coordinator_addr.do_send(ActMsgStationDisconnected {
            station_id: self.station_id,
        });
    }
}

async fn station_read_loop(
    station_id: u32,
    mut reader: OwnedReadHalf,
    coordinator: Addr<RegionalCoordinator>,
) {
    loop {
        match reader.read_u32().await {
            Ok(len) if len > 0 => {
                let mut buf = vec![0u8; len as usize];

                if let Err(e) = reader.read_exact(&mut buf).await {
                    println!("[StationConn {}] Error leyendo payload: {}", station_id, e);
                    break;
                }

                match bincode::deserialize::<StationToSubserverMsg>(&buf) {
                    Ok(StationToSubserverMsg::PaymentRequest(req)) => {
                        coordinator.do_send(ActMsgStationPaymentRequest {
                            station_id,
                            request: req,
                        });
                    }
                    Ok(StationToSubserverMsg::ReportOfflineSale(report)) => {
                        coordinator.do_send(ActMsgStationOfflineSale {
                            station_id,
                            sale: report.sale,
                        });
                    }
                    Err(e) => {
                        println!("[StationConn {}] Error deserializando: {}", station_id, e);
                    }
                }
            }
            Ok(_) => continue,
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                println!("[StationConn {}] Estación desconectada", station_id);
                break;
            }
            Err(e) => {
                println!("[StationConn {}] Error de lectura: {}", station_id, e);
                break;
            }
        }
    }

    coordinator.do_send(ActMsgStationDisconnected { station_id });
}

impl Handler<ActMsgSendToStation> for StationConnection {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: ActMsgSendToStation, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(mut writer) = self.writer.take() {
            let station_id = self.station_id;
            let coordinator = self.coordinator_addr.clone();

            Box::pin(
                async move {
                    let mut should_disconnect = false;

                    if let Ok(payload) = bincode::serialize(&msg.0) {
                        let len = payload.len() as u32;

                        if writer.write_u32(len).await.is_err()
                            || writer.write_all(&payload).await.is_err()
                        {
                            println!("[StationConn {}] Error enviando mensaje", station_id);
                            should_disconnect = true;
                        } else {
                            writer.flush().await.ok();
                            println!("[StationConn {}] Mensaje enviado", station_id);
                        }
                    }

                    (writer, should_disconnect, coordinator)
                }
                .into_actor(self)
                .map(|(w, should_disconnect, coordinator), act, ctx| {
                    if should_disconnect {
                        coordinator.do_send(ActMsgStationDisconnected {
                            station_id: act.station_id,
                        });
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
