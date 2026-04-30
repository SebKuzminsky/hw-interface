/// A PubSubChannel is a one-to-many pub/sub message-passing channel.
///
/// The publisher defines the channel and the message data type.
///
/// Each subscriber registers itself with the channel by supplying
/// a filter lambda describing what messages it's interested in, and
/// receives an mpsc receive endpoint.
///
/// When the publisher calls `send()` on the PubSubChannel, the
/// PubSubChannel sends a clone of the message to every registered
/// subscriber whose filter-function accepts the message.
#[derive(Default)]
pub struct PubSubChannel<MessageType> {
    subscribers: Vec<PubSubChannelSubscriber<MessageType>>,
}

struct PubSubChannelSubscriber<MessageType> {
    filter: Box<dyn Fn(&MessageType) -> bool + Send>,
    tx: tokio::sync::mpsc::Sender<MessageType>,
}

impl<MessageType> PubSubChannel<MessageType>
where
    MessageType: Clone,
{
    pub fn new() -> PubSubChannel<MessageType> {
        PubSubChannel::<MessageType> {
            subscribers: Vec::<PubSubChannelSubscriber<MessageType>>::new(),
        }
    }

    pub fn subscribe(
        &mut self,
        filter: Box<dyn Fn(&MessageType) -> bool + Send>,
    ) -> tokio::sync::mpsc::Receiver<MessageType> {
        let (tx, rx) = tokio::sync::mpsc::channel::<MessageType>(100);
        self.subscribers
            .push(PubSubChannelSubscriber { filter, tx });
        rx
    }
    pub fn send(&self, msg: &MessageType) {
        for subscriber in &self.subscribers {
            if (*subscriber.filter)(msg) {
                let _ = subscriber.tx.try_send((*msg).clone());
            }
        }
    }
}
