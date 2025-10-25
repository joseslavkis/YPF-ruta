
pub struct RegionConnection {
    stream: TcpStream
}

impl RegionConnection {
    pub fn new(stream: TcpStream) -> Self {
        Self { stream }
    }
}

impl Actor for RegionConnection {
    type Context = Context<Self>;
}