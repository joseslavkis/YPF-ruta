use crate::utils::types::{CentralCardData, CentralCompanyData};
use actix::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;

///Eventos de dominio que modifican el estado del servidor central.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum DbEvent {
    CompanyCreated {
        id: usize,
        limit: u64,
    },
    CardCreated {
        id: usize,
        company_id: usize,
        limit: u64,
    },
    CompanyLimitUpdated {
        id: usize,
        new_limit: u64,
    },
    CardLimitUpdated {
        id: usize,
        new_limit: u64,
    },
    BalanceUpdated {
        card_id: usize,
        amount: u64,
    },
}

pub struct CentralDatabase {
    server_id: usize,
    file_path: PathBuf,
}

impl CentralDatabase {
    pub fn new(server_id: usize) -> Self {
        Self {
            server_id,
            file_path: PathBuf::from(format!("central_db_{}.jsonl", server_id)),
        }
    }

    fn append_event(&self, event: &DbEvent) {
        if let Ok(json) = serde_json::to_string(event) {
            if let Ok(mut file) = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.file_path)
            {
                let _ = writeln!(file, "{}", json);
            } else {
                eprintln!(
                    "[DB {}] Error abriendo archivo de base de datos.",
                    self.server_id
                );
            }
        }
    }

    fn overwrite_db(
        &self,
        companies: &HashMap<usize, CentralCompanyData>,
        cards: &HashMap<usize, CentralCardData>,
    ) {
        if let Ok(mut file) = fs::File::create(&self.file_path) {
            for (id, comp) in companies {
                let ev = DbEvent::CompanyCreated {
                    id: *id,
                    limit: comp.global_limit_price,
                };
                if let Ok(s) = serde_json::to_string(&ev) {
                    let _ = writeln!(file, "{}", s);
                }
            }
            for (id, card) in cards {
                let ev = DbEvent::CardCreated {
                    id: *id,
                    company_id: card.company_id,
                    limit: card.individual_limit_price,
                };
                if let Ok(s) = serde_json::to_string(&ev) {
                    let _ = writeln!(file, "{}", s);
                }

                if card.current_spent > 0 {
                    let ev_bal = DbEvent::BalanceUpdated {
                        card_id: *id,
                        amount: card.current_spent,
                    };
                    if let Ok(s) = serde_json::to_string(&ev_bal) {
                        let _ = writeln!(file, "{}", s);
                    }
                }
            }
            println!(
                "[DB {}] Base de datos reescrita (Snapshot aplicado).",
                self.server_id
            );
        }
    }

    fn load_state(
        &self,
    ) -> (
        HashMap<usize, CentralCompanyData>,
        HashMap<usize, CentralCardData>,
    ) {
        let mut companies = HashMap::new();
        let mut cards = HashMap::new();

        if let Ok(file) = fs::File::open(&self.file_path) {
            let reader = BufReader::new(file);
            let mut count = 0;
            for line in reader.lines() {
                if let Ok(content) = line {
                    if content.trim().is_empty() {
                        continue;
                    }
                    if let Ok(event) = serde_json::from_str::<DbEvent>(&content) {
                        self.apply_event_in_memory(&mut companies, &mut cards, event);
                        count += 1;
                    }
                }
            }
            println!(
                "[DB {}] Estado restaurado: {} eventos procesados.",
                self.server_id, count
            );
        } else {
            println!(
                "[DB {}] No hay base de datos previa. Iniciando vacío.",
                self.server_id
            );
        }
        (companies, cards)
    }

    fn apply_event_in_memory(
        &self,
        companies: &mut HashMap<usize, CentralCompanyData>,
        cards: &mut HashMap<usize, CentralCardData>,
        event: DbEvent,
    ) {
        match event {
            DbEvent::CompanyCreated { id, limit } => {
                companies.entry(id).or_insert(CentralCompanyData {
                    global_limit_price: limit,
                    current_global_spent: 0,
                    cards_in_company: HashSet::new(),
                });
                println!("[DB {}] Compañía {} creada con límite {}.", self.server_id, id, limit);
            }
            DbEvent::CardCreated {
                id,
                company_id,
                limit,
            } => {
                let hard = limit;
                let soft = (limit as f64 * 0.8) as u64;
                cards.entry(id).or_insert(CentralCardData {
                    company_id,
                    individual_limit_price: limit,
                    current_spent: 0,
                    soft_limit: soft,
                    hard_limit: hard,
                });
                if let Some(c) = companies.get_mut(&company_id) {
                    c.cards_in_company.insert(id);
                }
                println!("[DB {}] Tarjeta {} creada para Compañía {}.", self.server_id, id, company_id);
            }
            DbEvent::CompanyLimitUpdated { id, new_limit } => {
                if let Some(c) = companies.get_mut(&id) {
                    c.global_limit_price = new_limit;
                }
                println!("[DB {}] Límite de Compañía {} actualizado a {}.", self.server_id, id, new_limit);
            }
            DbEvent::CardLimitUpdated { id, new_limit } => {
                if let Some(c) = cards.get_mut(&id) {
                    c.individual_limit_price = new_limit;
                    c.hard_limit = new_limit;
                    c.soft_limit = (new_limit as f64 * 0.8) as u64;
                }
                println!("[DB {}] Límite de Tarjeta {} actualizado a {}.", self.server_id, id, new_limit);
            }
            DbEvent::BalanceUpdated { card_id, amount } => {
                if let Some(c) = cards.get_mut(&card_id) {
                    c.current_spent += amount;
                    if let Some(comp) = companies.get_mut(&c.company_id) {
                        comp.current_global_spent += amount;
                    }
                }
                println!("[DB {}] Saldo de Tarjeta {} actualizado a {}.", self.server_id, card_id, amount);
            }
        }
    }
}

impl Actor for CentralDatabase {
    type Context = Context<Self>;
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgPersistEvent(pub DbEvent);

impl Handler<MsgPersistEvent> for CentralDatabase {
    type Result = ();
    fn handle(&mut self, msg: MsgPersistEvent, _ctx: &mut Context<Self>) {
        self.append_event(&msg.0);
    }
}

#[derive(Message)]
#[rtype(result = "(HashMap<usize, CentralCompanyData>, HashMap<usize, CentralCardData>)")]
pub struct MsgLoadDbState;

impl Handler<MsgLoadDbState> for CentralDatabase {
    type Result = MessageResult<MsgLoadDbState>;
    fn handle(&mut self, _msg: MsgLoadDbState, _ctx: &mut Context<Self>) -> Self::Result {
        MessageResult(self.load_state())
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgOverwriteDb {
    pub companies: HashMap<usize, CentralCompanyData>,
    pub cards: HashMap<usize, CentralCardData>,
}

impl Handler<MsgOverwriteDb> for CentralDatabase {
    type Result = ();
    fn handle(&mut self, msg: MsgOverwriteDb, _ctx: &mut Context<Self>) {
        self.overwrite_db(&msg.companies, &msg.cards);
    }
}
