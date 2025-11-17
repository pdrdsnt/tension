use std::sync::Arc;

use futures::Stream;
use tokio::{
    sync::{
        Mutex,
        broadcast::{self, Receiver, Sender},
        mpsc::{UnboundedReceiver, UnboundedSender},
    },
    task::JoinHandle,
};

use crate::{
    behaviour::Behaviour, broadcast_stream::BroadcastStream, receiver_funnel::ReceiverFunnel,
};

pub trait Communicator {
    type ID: Eq + Ord;
    type In: Clone + Send + 'static + Unpin + Default + Behaviour<Out = Self::Out>;
    type Out: Clone + Send + 'static + Unpin + Default;

    fn generate_receiver(&self) -> Receiver<Self::Out>;
    fn get_funnel(&self) -> &ReceiverFunnel<Self::In, BroadcastStream<Self::In>>;

    fn send_receiver<C>(&mut self, node: &mut C)
    where
        C: Communicator<In = Self::Out>,
    {
        let c = self.generate_receiver();
        node.add_receiver(c);
    }

    fn add_receiver(&mut self, receiver: Receiver<Self::In>) {
        let man = self.get_funnel();
        let bs = BroadcastStream::new(receiver);
        man.add_subscription(bs);
    }
}
