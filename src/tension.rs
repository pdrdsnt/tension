use tokio::sync::broadcast::{self, Sender};

use crate::{
    behaviour::Behaviour, broadcast_stream::BroadcastStream, communicator::Communicator,
    receiver_funnel::ReceiverFunnel,
};

pub trait Tension<B: Behaviour>: Communicator {
    fn task(&self) -> B;
    fn start(&self) -> tokio::task::JoinHandle<()> {
        let (funnel, mut tx) = ReceiverFunnel::<Self::In, BroadcastStream<Self::In>>::start();
        let broadcast: Sender<Self::Out> = Sender::new(100);
        let broadcast_clone = broadcast.clone();
        let task = self.task();

        let process_handle = tokio::spawn(async move {
            loop {
                match tx.try_recv() {
                    Ok(received_value) => {
                        let reaction = task.behaviour(received_value);
                        broadcast_clone.send(received_value.behaviour(reaction));
                    }

                    Err(err) => match err {
                        tokio::sync::mpsc::error::TryRecvError::Empty => continue,
                        tokio::sync::mpsc::error::TryRecvError::Disconnected => break,
                    },
                }
            }
        });
        process_handle
    }
}
