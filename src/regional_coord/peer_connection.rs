use crate::regional_coord::coordinator::RegionalCoordinator;
use crate::utils::messages::{
    ActMsgPeerDisconnected, ActMsgPeerMessage, ActMsgPongReceived, ActMsgReadLoopFailed,
    ActMsgSendToPeer, PeerToPeerMsg,
};
use actix::prelude::*;
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::time::Duration;

pub struct PeerConnection {
    peer_id: u32,
    coord_id: u32,
    coordinator_addr: Addr<RegionalCoordinator>,
    stream: Option<TcpStream>,
    writer: Option<OwnedWriteHalf>,
    last_pong_received: Instant,
}

impl PeerConnection {
    pub fn new(
        peer_id: u32,
        coord_id: u32,
        stream: TcpStream,
        coordinator_addr: Addr<RegionalCoordinator>,
    ) -> Self {
        PeerConnection {
            peer_id,
            coord_id,
            coordinator_addr,
            stream: Some(stream),
            writer: None,
            last_pong_received: Instant::now(),
        }
    }
}

impl Actor for PeerConnection {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[PeerConn {}] Actor iniciado", self.peer_id);

        let stream = match self.stream.take() {
            Some(s) => s,
            None => {
                println!(
                    "[PeerConn {}] Error: no hay stream disponible",
                    self.peer_id
                );
                return;
            }
        };
        let (reader, writer) = stream.into_split();
        self.writer = Some(writer);

        let peer_id = self.peer_id;
        let coordinator = self.coordinator_addr.clone();

        let self_addr = ctx.address();
        let self_addr_clone = self_addr.clone();
        let coord_id = self.coord_id;

        actix::spawn(async move {
            peer_read_loop(peer_id, reader, coordinator, self_addr).await;
        });

        ctx.run_interval(Duration::from_secs(10), move |_, _| {
            self_addr_clone.do_send(ActMsgSendToPeer(PeerToPeerMsg::Ping(coord_id)));
        });

        ctx.run_interval(Duration::from_secs(20), |act, ctx| {
            if act.last_pong_received.elapsed() > Duration::from_secs(15) {
                println!("[PeerConn {}] Timeout de Pong. Desconectando.", act.peer_id);
                ctx.stop();
            }
        });
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        println!("[PeerConn {}] Actor detenido", self.peer_id);
        self.coordinator_addr.do_send(ActMsgPeerDisconnected {
            peer_id: self.peer_id,
        });
    }
}

async fn peer_read_loop(
    peer_id: u32,
    mut reader: OwnedReadHalf,
    coordinator: Addr<RegionalCoordinator>,
    self_addr: Addr<PeerConnection>,
) {
    loop {
        match reader.read_u32().await {
            Ok(len) if len > 0 => {
                let mut buf = vec![0u8; len as usize];

                if let Err(e) = reader.read_exact(&mut buf).await {
                    println!("[PeerConn {}] Error leyendo payload: {}", peer_id, e);
                    break;
                }

                match bincode::deserialize::<PeerToPeerMsg>(&buf) {
                    Ok(PeerToPeerMsg::Ping(peer_id)) => {
                        println!("Ping recibido de {}", peer_id);
                        self_addr.do_send(ActMsgSendToPeer(PeerToPeerMsg::Pong(peer_id)));
                    }
                    Ok(PeerToPeerMsg::Pong(_)) => {
                        println!("[PeerConn {}] Pong recibido", peer_id);
                        self_addr.do_send(ActMsgPongReceived);
                    }
                    Ok(msg) => {
                        coordinator.do_send(ActMsgPeerMessage { peer_id, msg });
                    }
                    Err(e) => {
                        println!("[PeerConn {}] Error deserializando: {}", peer_id, e);
                    }
                }
            }
            Ok(_) => continue,
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                println!("[PeerConn {}] Par desconectado", peer_id);
                break;
            }
            Err(e) => {
                println!("[PeerConn {}] Error de lectura: {}", peer_id, e);
                break;
            }
        }
    }
    self_addr.do_send(ActMsgReadLoopFailed);
}

impl Handler<ActMsgSendToPeer> for PeerConnection {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: ActMsgSendToPeer, _ctx: &mut Context<Self>) -> Self::Result {
        if let Some(mut writer) = self.writer.take() {
            let peer_id = self.peer_id;
            let coordinator = self.coordinator_addr.clone();

            Box::pin(
                async move {
                    let mut should_disconnect = false;

                    if let Ok(payload) = bincode::serialize(&msg.0) {
                        let len = payload.len() as u32;

                        if writer.write_u32(len).await.is_err()
                            || writer.write_all(&payload).await.is_err()
                        {
                            println!("[PeerConn {}] Error enviando mensaje", peer_id);
                            should_disconnect = true;
                        } else {
                            let _ = writer.flush().await;
                            println!("[PeerConn {}] Mensaje enviado", peer_id);
                        }
                    }

                    (writer, should_disconnect, coordinator)
                }
                .into_actor(self)
                .map(|(w, should_disconnect, _), act, ctx| {
                    if should_disconnect {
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

impl Handler<ActMsgReadLoopFailed> for PeerConnection {
    type Result = ();

    fn handle(&mut self, _msg: ActMsgReadLoopFailed, ctx: &mut Context<Self>) -> Self::Result {
        ctx.stop();
    }
}

impl Handler<ActMsgPongReceived> for PeerConnection {
    type Result = ();

    fn handle(&mut self, _msg: ActMsgPongReceived, _ctx: &mut Context<Self>) -> Self::Result {
        self.last_pong_received = Instant::now();
    }
}
