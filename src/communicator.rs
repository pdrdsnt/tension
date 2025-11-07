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

pub struct Monitor {
    broadcast: Sender<u64>,
    funnel: ReceiverFunnel<u64, BroadcastStream<u64>>,
}

impl Monitor {
    pub fn start() -> Self {
        let (funnel, mut tx) = ReceiverFunnel::<u64, BroadcastStream<u64>>::start();
        let broadcast: Sender<u64> = broadcast::Sender::new(100);
        let b = broadcast.clone();

        let process_handle = tokio::spawn(async move {
            loop {
                match tx.try_recv() {
                    Ok(a) => {
                        b.send(a.behaviour());
                    }

                    Err(err) => match err {
                        tokio::sync::mpsc::error::TryRecvError::Empty => continue,
                        tokio::sync::mpsc::error::TryRecvError::Disconnected => break,
                    },
                }
            }
        });

        Self { broadcast, funnel }
    }
}

impl Communicator for Monitor {
    type ID = u64;
    type In = u64;
    type Out = u64;

    fn generate_receiver(&self) -> Receiver<Self::Out> {
        self.broadcast.subscribe()
    }

    fn get_funnel(&self) -> &ReceiverFunnel<Self::In, BroadcastStream<Self::In>> {
        &self.funnel
    }
}

impl EdgeBehaviour for u64 {
    type Out = u64;
    type Ctx = u64;

    fn behaviour(&self, ctx: u64) -> u64 {
        *self / ctx
    }
}
