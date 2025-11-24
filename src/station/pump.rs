use crate::station::station::Station;
use crate::utils::messages::{
    ActMsgProcessVehicleRequest, MsgAskForSale, MsgFinalDecision, VehicleChargeResponse,
};
use actix::prelude::*;
use std::collections::VecDeque;
use tokio::sync::oneshot;

/// Estado interno del Surtidor.
/// - `Idle`: disponible para atender inmediatamente la siguiente solicitud.
/// - `Busy`: procesando una solicitud y guardando el `sender` para responder al vehículo.
#[derive(Debug)]
pub enum SurtidorState {
    Idle,
    Busy {
        sender: oneshot::Sender<VehicleChargeResponse>,
    },
}

/// Actor que representa un surtidor individual dentro de una estación.
/// Mantiene su estado (`Idle`/`Busy`) y una cola de solicitudes pendientes.
pub struct Pump {
    id: usize,
    station_actor: Addr<Station>,
    state: SurtidorState,
    /// Cola FIFO de solicitudes en espera cuando el surtidor está ocupado.
    waiting_queue: VecDeque<ActMsgProcessVehicleRequest>,
}

impl Pump {
    /// Crea una nueva instancia de `Pump` en estado `Idle` con cola vacía.
    pub fn new(id: usize, station_address: Addr<Station>) -> Self {
        Pump {
            id,
            station_actor: station_address,
            state: SurtidorState::Idle,
            waiting_queue: VecDeque::new(),
        }
    }

    /// Procesa la siguiente solicitud encolada o vuelve a `Idle` si la cola está vacía.
    fn process_next_in_queue(&mut self, ctx: &mut Context<Self>) {
        if let Some(next_msg) = self.waiting_queue.pop_front() {
            println!(
                "[Surtidor {}]: Atendiendo al siguiente vehículo en cola (Card: {})...",
                self.id, next_msg.request.card_id
            );

            self.state = SurtidorState::Busy {
                sender: next_msg.sender,
            };

            self.station_actor.do_send(MsgAskForSale {
                card_id: next_msg.request.card_id,
                amount_price: (next_msg.request.liters * next_msg.request.fuel.price_per_liter)
                    as u64,
                pump_addr: ctx.address(),
            });
        } else {
            println!("[Surtidor {}]: Cola vacía, pasando a Idle.", self.id);
            self.state = SurtidorState::Idle;
        }
    }

    /// Devuelve `true` si el estado actual es `Idle`.
    pub fn is_idle(&self) -> bool {
        matches!(self.state, SurtidorState::Idle)
    }

    /// Cantidad de solicitudes actualmente encoladas.
    pub fn queue_len(&self) -> usize {
        self.waiting_queue.len()
    }
}

impl Actor for Pump {
    type Context = Context<Self>;

    /// Hook de arranque: loguea el inicio del surtidor.
    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Surtidor {}]: Iniciado en estado Idle.", self.id);
    }
}

impl Handler<ActMsgProcessVehicleRequest> for Pump {
    type Result = ();

    /// Maneja una nueva solicitud de carga de vehículo.
    /// Si está `Idle` la atiende de inmediato; si está `Busy` la encola.
    fn handle(
        &mut self,
        msg: ActMsgProcessVehicleRequest,
        ctx: &mut Context<Self>,
    ) -> Self::Result {
        println!(
            "[Surtidor {}]: Vehículo (TCP) con tarjeta {} solicita {} litros de {}",
            self.id, msg.request.card_id, msg.request.liters, msg.request.fuel.fuel_type
        );

        match &self.state {
            SurtidorState::Idle => {
                println!("[Surtidor {}]: Libre. Atendiendo...", self.id);
                self.state = SurtidorState::Busy { sender: msg.sender };
                self.station_actor.do_send(MsgAskForSale {
                    card_id: msg.request.card_id,
                    amount_price: (msg.request.liters * msg.request.fuel.price_per_liter) as u64,
                    pump_addr: ctx.address(),
                });
            }
            SurtidorState::Busy { .. } => {
                println!(
                    "[Surtidor {}]: Ocupado. Encolando vehículo (TCP) con tarjeta {}...",
                    self.id, msg.request.card_id
                );
                self.waiting_queue.push_back(msg);
            }
        }
    }
}

impl Handler<MsgFinalDecision> for Pump {
    type Result = ();

    /// Maneja la decisión final enviada por la estación, responde al vehículo y avanza la cola.
    fn handle(&mut self, msg: MsgFinalDecision, ctx: &mut Context<Self>) -> Self::Result {
        let (sender, response) = match std::mem::replace(&mut self.state, SurtidorState::Idle) {
            SurtidorState::Busy { sender } => {
                let response = VehicleChargeResponse {
                    approved: msg.approved,
                    reason: msg.reason,
                };
                if response.approved {
                    println!(
                        "[Surtidor {}]: Venta APROBADA. Respondiendo a tarea de red...",
                        self.id
                    );
                } else {
                    println!(
                        "[Surtidor {}]: Venta RECHAZADA. Respondiendo a tarea de red...",
                        self.id
                    );
                }
                (Some(sender), Some(response))
            }
            SurtidorState::Idle => {
                println!(
                    "[Surtidor {}]: Recibida MsgFinalDecision en estado Idle (ignorando).",
                    self.id
                );
                (None, None)
            }
        };

        if let (Some(sender), Some(response)) = (sender, response) {
            if sender.send(response).is_err() {
                println!(
                    "[Surtidor {}]: Error: Tarea de red (Vehículo) dejó de esperar la respuesta.",
                    self.id
                );
            }
        }

        self.process_next_in_queue(ctx);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ProcesoInfo;
    use crate::station::station::Station;
    use crate::utils::messages::VehicleChargeRequest;
    use std::collections::HashMap;
    use std::net::{Ipv4Addr, SocketAddr};
    use tokio::sync::oneshot;

    #[derive(Message)]
    #[rtype(result = "PumpStatus")]
    struct GetPumpStatus;

    #[derive(Debug)]
    struct PumpStatus {
        idle: bool,
        queue_len: usize,
    }

    impl Handler<GetPumpStatus> for Pump {
        type Result = MessageResult<GetPumpStatus>;
        fn handle(&mut self, _msg: GetPumpStatus, _ctx: &mut Context<Self>) -> Self::Result {
            MessageResult(PumpStatus {
                idle: self.is_idle(),
                queue_len: self.queue_len(),
            })
        }
    }

    fn make_station() -> Addr<Station> {
        // Direcciones loopback con puerto 0 (ephemeral)
        let sub_addr: SocketAddr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let listen_addr: SocketAddr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let map: HashMap<usize, ProcesoInfo> = HashMap::new();
        Station::new(1, sub_addr, listen_addr, map).start()
    }

    #[actix_rt::test]
    /// Prueba que un nuevo surtidor inicia en estado Idle con cola vacía.
    async fn pump_new_initial_state() {
        let station = make_station();
        let pump = Pump::new(0, station);
        assert!(pump.is_idle());
        assert_eq!(pump.queue_len(), 0);
    }

    #[actix_rt::test]
    /// Prueba que una solicitud cuando el surtidor está Idle se procesa inmediatamente y aprueba offline.
    async fn handle_request_when_idle_processes_immediately_and_approves_offline() {
        let station = make_station(); // Station starts offline -> aprueba todo
        let pump_addr = Pump::new(0, station.clone()).start();

        let (tx, rx) = oneshot::channel();
        let req = VehicleChargeRequest {
            card_id: 10,
            liters: 5.0,
            fuel: crate::utils::types::Fuel {
                fuel_type: "Diesel".into(),
                price_per_liter: 100.0,
            },
        };
        pump_addr.do_send(ActMsgProcessVehicleRequest {
            request: req,
            sender: tx,
        });

        let resp = rx.await.expect("vehicle response");
        assert!(resp.approved);
        assert_eq!(
            resp.reason.as_deref(),
            Some("Aprobado por protocolo Offline")
        );
    }

    #[actix_rt::test]
    /// Prueba que una segunda solicitud mientras el surtidor está ocupado se encola y se procesa después.
    async fn second_request_is_enqueued_then_processed_after_first_decision() {
        let station = make_station();
        let pump_addr = Pump::new(0, station.clone()).start();

        let (tx1, rx1) = oneshot::channel();
        let (tx2, rx2) = oneshot::channel();
        let req1 = VehicleChargeRequest {
            card_id: 11,
            liters: 3.0,
            fuel: crate::utils::types::Fuel {
                fuel_type: "Regular".into(),
                price_per_liter: 90.0,
            },
        };
        let req2 = VehicleChargeRequest {
            card_id: 12,
            liters: 4.0,
            fuel: crate::utils::types::Fuel {
                fuel_type: "Premium".into(),
                price_per_liter: 120.0,
            },
        };

        // Primera solicitud: pone el surtidor en ocupado
        pump_addr.do_send(ActMsgProcessVehicleRequest {
            request: req1,
            sender: tx1,
        });
        // Segunda solicitud llega mientras está ocupado, debe encolarse y procesarse después de que la primera termine
        pump_addr.do_send(ActMsgProcessVehicleRequest {
            request: req2,
            sender: tx2,
        });

        // Verificación explícita de orden: registramos qué respuesta llega primero
        let (ord_tx, mut ord_rx) = tokio::sync::mpsc::channel(2);
        let ord_tx1 = ord_tx.clone();
        let ord_tx2 = ord_tx.clone();

        tokio::spawn(async move {
            let r1 = rx1.await.expect("first response");
            assert!(r1.approved);
            let _ = ord_tx1.send(1usize).await;
        });

        tokio::spawn(async move {
            let r2 = rx2.await.expect("second response");
            assert!(r2.approved);
            let _ = ord_tx2.send(2usize).await;
        });
        drop(ord_tx);

        let first = ord_rx.recv().await.expect("first completion");
        let second = ord_rx.recv().await.expect("second completion");
        assert_eq!(first, 1, "La segunda respuesta llegó antes que la primera");
        assert_eq!(second, 2, "Orden de respuestas incorrecto");
    }

    #[actix_rt::test]
    /// Prueba que un MsgFinalDecision enviado cuando el surtidor está Idle es ignorado.
    async fn final_decision_ignored_if_idle() {
        let station = make_station();
        let pump_addr = Pump::new(0, station).start();
        // Enviar decisión final sin haber una solicitud en curso
        pump_addr.do_send(MsgFinalDecision {
            approved: true,
            reason: None,
        });
        // Consultar estado
        let status = pump_addr
            .send(GetPumpStatus)
            .await
            .expect("status response");
        assert!(status.idle);
        assert_eq!(status.queue_len, 0);
    }
}
