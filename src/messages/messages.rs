#[derive(Message)]
#[rtype(result = "()")]
pub struct AskForSale {
    card_id: usize,
    liters: f32,
    fuel: Fuel,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct EndSale;
