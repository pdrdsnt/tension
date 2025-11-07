use futures::stream::Next;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::{RecvError, TryRecvError};
use tokio_stream::{Stream, StreamExt};

pub struct BroadcastStream<T: Unpin> {
    inner: broadcast::Receiver<T>,
}

impl<T: Unpin> BroadcastStream<T> {
    pub fn new(rx: broadcast::Receiver<T>) -> Self {
        Self { inner: rx }
    }
}

impl<T: Unpin + Clone + Send + 'static> Stream for BroadcastStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).try_recv() {
            Ok(item) => Poll::Ready(Some(item)),
            Err(err) => match err {
                TryRecvError::Empty => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                TryRecvError::Closed => Poll::Ready(None),
                TryRecvError::Lagged(_) => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            },
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, None)
    }
}
