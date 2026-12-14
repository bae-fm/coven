// A union named as a facet, at which the compile stops.

pub struct App {
    count: u8,
}

#[derive(Clone, Copy)]
pub union View {
    count: u8,
}

impl App {
    pub fn view(&self) -> View {
        View { count: self.count }
    }
}
