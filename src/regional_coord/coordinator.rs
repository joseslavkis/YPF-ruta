use actix::prelude::*;
use std::collections::HashMap;
use crate::config::ProcesoInfo;
use crate::utils::messages::{ValidateSaleRequest, SaleResponse};
use crate::utils::types::{CardData, CardId, CompanyData, CompanyId};

pub struct RegionalCoordinator {
    id: usize,
    map: HashMap<usize, ProcesoInfo>,

    cache_all_cards: HashMap<CardId, CardData>,
    cache_all_companies: HashMap<CompanyId, CompanyData>,
    //aca falta buffer para agregar bulks de data al server central
}

impl RegionalCoordinator {
    pub fn new(id: usize, map: HashMap<usize, ProcesoInfo> /*, id_central: usize, todavía nada, más adelante*/) -> Self {
        RegionalCoordinator {
            id,
            map,
            cache_all_cards: HashMap::new(),
            cache_all_companies: HashMap::new(),
        }
    }
    fn check_individual_limit(&self, card_id: &CardId, amount: f64) -> Result<&CardData, String> {
        match self.cache_all_cards.get(card_id) {
            Some(card_data) => {
                let potential_new_card_spent = card_data.individual_spent + amount;
                if potential_new_card_spent <= card_data.individual_limit {
                    Ok(card_data)
                } else {
                    Err(format!("Límite individual ({:.2}) excedido (requiere {:.2}, gastado {:.2})",
                                card_data.individual_limit, potential_new_card_spent, card_data.individual_spent))
                }
            }
            None => Err("Datos de tarjeta no encontrados en caché".to_string()),
        }
    }

    fn check_company_limit(&self, company_id: &CompanyId, amount: f64) -> Result<&CompanyData, String> {
        match self.cache_all_companies.get(company_id) {
            Some(company_data) => {
                let potential_new_company_spent = company_data.global_spent + amount;
                if potential_new_company_spent <= company_data.global_limit {
                    Ok(company_data)
                } else {
                    Err(format!("Límite global ({:.2}) excedido para compañía {}",
                                company_data.global_limit, company_id))
                }
            }
            None => Err(format!("Datos de empresa {} no encontrados en caché", company_id)),
        }
    }

    fn update_spent_limits(&mut self, card_id: &CardId, company_id: &CompanyId, amount: f64) -> (Option<CardData>, Option<CompanyData>) {
        let updated_card = self.cache_all_cards.get_mut(card_id).map(|card| {
            card.individual_spent += amount;
            card.clone()
        });
        let updated_company = self.cache_all_companies.get_mut(company_id).map(|company| {
            company.global_spent += amount;
            company.clone()
        });
        (updated_card, updated_company)
    }
}

impl Actor for RegionalCoordinator {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Coordinador Regional {}]: Iniciado.", self.id);
        //cuando haya central server se podría implementar un volcado inicial de cachés
    }
}

//va acá porque es un msg interno porque va del tcp listener
//del coordinador al mismo coordinador
//tcp listener --> actor
#[derive(Message, Debug)]
#[rtype(result = "SaleResponse")]
pub struct InternalValidateSale(pub ValidateSaleRequest);


//valida ventas usando la caché
impl Handler<InternalValidateSale> for RegionalCoordinator {
    type Result = MessageResult<InternalValidateSale>;

    fn handle(&mut self, msg: InternalValidateSale, _ctx: &mut Self::Context) -> Self::Result {
        let request = msg.0;
        println!("[Coord regional. {}]: Recibida validación: {:?}", self.id, request);

        let validation_result = self.check_individual_limit(&request.card_id, request.amount)
            .and_then(|card_data| {
                self.check_company_limit(&card_data.company_id, request.amount)
                    .map(|_| card_data.company_id)
            });

        let (approved, updated_card, updated_company) = match validation_result {
            Ok(company_id) => {
                println!("[Coord regional. {}]: Venta APROBADA para tarjeta {}", self.id, request.card_id);
                let (uc, uco) = self.update_spent_limits(&request.card_id, &company_id, request.amount);
                // TODO: Add to sales_buffer
                (true, uc, uco)
            }
            Err(reason) => {
                println!("[Coord regional. {}]: Venta RECHAZADA para tarjeta {}: {}", self.id, request.card_id, reason);
                (false, None, None)
            }
        };

        MessageResult(SaleResponse {
            approved,
            updated_card_data: updated_card,
            updated_company_data: updated_company,
        })
    }
}


