pub mod behaviour;
pub mod broadcast_stream;
pub mod communicator;
pub mod node;
pub mod receiver_funnel;

pub fn add(left: u64, right: u64) -> u64 {
    left + right
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn it_works() {}
}
