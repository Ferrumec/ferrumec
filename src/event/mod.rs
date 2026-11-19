//! Typed events and the streams that carry them.
//!
//! - Define an event by implementing [`EventType`] for a serializable payload.
//! - Wrap it in an [`Event`] (payload plus [`EventMetaData`]) and publish it
//!   with [`Event::publish`], or write it atomically with a database change
//!   through the `Outbox` (feature `local`).
//! - Receive events by implementing [`Subscriber`]. A subscriber only sees
//!   events whose `event_version` equals [`EventType::VERSION`].
//! - Open a [`SessionData`] scope around a request so the `Outbox` stamps
//!   request, session and user ids onto the events pushed inside it.
//! - Choose a transport by picking an [`EventStream`]: `LocalEventStream`
//!   (feature `local`, in-process), or with the `distributed` feature `NatsEventStream`
//!   (at-most-once) and `NatsAloStream` (JetStream, at-least-once).

use async_trait::async_trait;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::pin::Pin;
use std::{future::Future, marker::PhantomData};
mod envelop;
mod session;
pub use envelop::{Event, EventMetaData, Identifier};
pub use session::SessionData;
use std::sync::Arc;
/// Boxed, thread-safe error used throughout the event API.
pub type EventError = Box<dyn std::error::Error + Send + Sync>;
/// A boxed async callback that receives a raw message payload.
pub type EventHandler =
    Box<dyn Fn(Vec<u8>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Low-level message handler registered with [`EventStream::subscribe`].
///
/// Most code implements [`Subscriber`] instead, which decodes the message
/// into an [`Event`] before calling you. The result matters to at-least-once
/// streams: on `Err`, `NatsAloStream` redelivers the message, while the other
/// streams log the error and move on.
#[async_trait]
pub trait Handler: Send + Sync + 'static {
    /// Processes one message. `subject` is the concrete subject it was
    /// published on and `message` is the raw payload bytes.
    async fn handle(&self, subject: String, message: Vec<u8>) -> Result<(), EventError>;
}

/// A pinned, boxed, `Send` future, used to keep [`EventStream`] object-safe.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A transport that moves raw messages between publishers and subscribers.
///
/// This is the seam that lets a service run in-process during development and
/// on NATS in production. Streams are used as `Arc<dyn EventStream>`.
/// Delivery guarantees depend on the implementation; see
/// `LocalEventStream` and the NATS streams.
pub trait EventStream: Send + Sync {
    /// Publishes `payload` on `subject`.
    ///
    /// Typed code usually goes through [`Event::publish`], which serializes
    /// the envelope and picks the subject from [`EventType::SUBJECT`].
    fn publish<'a>(
        &'a self,
        subject: String,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), EventError>>;

    /// Registers `handler` for messages published on `subject`.
    ///
    /// The handler runs on a background task for as long as the stream is
    /// alive. Streams that support wildcards (see `LocalEventStream`)
    /// accept `*` and `>` tokens in `subject`.
    fn subscribe<'a>(
        &'a self,
        subject: String,
        handler: Arc<dyn Handler>,
    ) -> BoxFuture<'a, Result<(), EventError>>;
}
#[cfg(feature = "local")]
mod local;
#[cfg(feature = "local")]
mod outbox;
#[cfg(feature = "local")]
pub use local::LocalEventStream;
#[cfg(feature = "local")]
pub use outbox::Outbox;

#[cfg(feature = "distributed")]
mod nats;
#[cfg(feature = "distributed")]
pub use nats::{NatsAloStream, NatsEventStream};

/// Marks a type as an event payload and assigns it a subject.
///
/// ```ignore
/// #[derive(Serialize, Deserialize)]
/// struct UserRegistered { email: String }
///
/// impl EventType for UserRegistered {
///     const SUBJECT: &'static str = "user.registered";
/// }
/// ```
///
/// With `NatsAloStream`, the subject must start with the stream name,
/// lowercased, followed by a dot (stream `EVENTS` captures `events.>`).
///
/// # Versioning
///
/// [`VERSION`](EventType::VERSION) is the schema version of the payload. It is
/// written to `metadata.event_version` by [`Event::new`] and checked by
/// [`Subscriber`]. When a payload changes incompatibly, bump it (or define a
/// new type) rather than reusing the old one:
///
/// ```ignore
/// impl EventType for UserRegistered {
///     const SUBJECT: &'static str = "user.registered";
///     const VERSION: &'static str = "v2";
/// }
/// ```
pub trait EventType: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// The subject this event type is published on and subscribed to.
    const SUBJECT: &'static str;

    /// Schema version of the payload, recorded as `metadata.event_version`.
    ///
    /// Defaults to `"v1"`, which is what every event carried before this
    /// constant existed, so existing implementations keep working.
    const VERSION: &'static str = "v1";

    /// Publishes the **bare payload** as JSON on [`Self::SUBJECT`], without
    /// an [`Event`] envelope.
    ///
    /// A [`Subscriber`] expects a full `Event<T>`, so it cannot decode this
    /// message and will log an error and drop it. Prefer
    /// [`Event::publish`] (or `Outbox::push`) unless the consumer reads
    /// raw payloads.
    fn publish<'a>(&self, es: Arc<dyn EventStream>) -> BoxFuture<'_, Result<(), EventError>> {
        Box::pin(async move {
            es.publish(
                Self::SUBJECT.to_string(),
                serde_json::to_string(self)?.into(),
            )
            .await
            .into()
        })
    }
}

/// Receives typed events of type `T`.
///
/// Implement [`on_message`](Subscriber::on_message) and call
/// [`subscribe`](Subscriber::subscribe) to attach the subscriber to a stream.
/// Incoming messages are decoded as `Event<T>`; messages that fail to decode
/// are logged and dropped, since redelivery cannot fix them. The envelope is
/// read first: a message whose `event_version` differs from
/// [`T::VERSION`](EventType::VERSION) is logged at `warn` and skipped
/// *without* decoding its payload, so a newer or older producer cannot
/// surface as a confusing decode error. Errors returned
/// from `on_message` are handled by the stream: redelivered on
/// `NatsAloStream`, logged otherwise.
#[async_trait]
pub trait Subscriber<T: EventType>: Send + Sync + Sized + 'static {
    /// Handles one event. `subject` is the concrete subject it arrived on.
    ///
    /// On at-least-once streams the same event can arrive more than once, so
    /// make handling idempotent (dedupe on `event.metadata.event_id`).
    async fn on_message(&self, event: Event<T>, subject: &str) -> Result<(), EventError>;

    /// Subscribes `self` to [`EventType::SUBJECT`] on `es`, consuming it.
    async fn subscribe(self, es: Arc<dyn EventStream>) -> Result<(), EventError> {
        /// An `Event` whose payload is still raw JSON.
        #[derive(Deserialize)]
        struct RawEnvelope<'a> {
            metadata: EventMetaData,
            #[serde(borrow)]
            payload: &'a serde_json::value::RawValue,
        }

        struct MessageHandler<C: Subscriber<T> + Send + Sync + 'static, T: EventType> {
            subscriber: C,
            _marker: PhantomData<T>,
        }

        #[async_trait]
        impl<C: Subscriber<T> + Send + Sync + 'static, T: EventType> Handler for MessageHandler<C, T> {
            async fn handle(&self, subject: String, message: Vec<u8>) -> Result<(), EventError> {
                // Read the envelope first and leave the payload undecoded, so
                // the version can be checked before committing to `T`'s shape.
                // Neither failure can be fixed by redelivery, so both are
                // absorbed (logged and acknowledged).
                let envelope = match serde_json::from_slice::<RawEnvelope>(&message) {
                    Ok(envelope) => envelope,
                    Err(e) => {
                        tracing::error!("Failed to deserialize event on {}: {}", subject, e);
                        return Ok(());
                    }
                };

                if envelope.metadata.event_version != T::VERSION {
                    tracing::warn!(
                        "Skipping event {} on {}: version {} does not match expected {}",
                        envelope.metadata.event_id,
                        subject,
                        envelope.metadata.event_version,
                        T::VERSION,
                    );
                    return Ok(());
                }

                match serde_json::from_str::<T>(envelope.payload.get()) {
                    Ok(payload) => {
                        let event = Event {
                            metadata: envelope.metadata,
                            payload,
                        };
                        self.subscriber.on_message(event, &subject).await
                    }
                    Err(e) => {
                        tracing::error!("Failed to deserialize event on {}: {}", subject, e);
                        Ok(())
                    }
                }
            }
        }

        let handler = Arc::new(MessageHandler::<Self, T> {
            subscriber: self,
            _marker: PhantomData,
        });

        es.subscribe(T::SUBJECT.to_string(), handler).await
    }
}

#[cfg(all(test, feature = "local"))]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

    #[derive(Serialize, Deserialize)]
    struct Ping {
        n: u32,
    }

    impl EventType for Ping {
        const SUBJECT: &'static str = "test.sub.ping";
        const VERSION: &'static str = "v2";
    }

    struct Collect(UnboundedSender<(u32, String)>);

    #[async_trait]
    impl Subscriber<Ping> for Collect {
        async fn on_message(&self, event: Event<Ping>, _subject: &str) -> Result<(), EventError> {
            self.0
                .send((event.payload.n, event.metadata.event_version))
                .unwrap();
            Ok(())
        }
    }

    #[tokio::test]
    async fn subscriber_skips_events_of_another_version() {
        let stream: Arc<dyn EventStream> = Arc::new(LocalEventStream::new(16));
        let (tx, mut rx) = unbounded_channel();
        Collect(tx).subscribe(stream.clone()).await.unwrap();

        let mut stale = Event::new(Ping { n: 1 });
        stale.metadata.event_version = "v1".to_string();
        stale.publish(stream.clone()).await.unwrap();
        Event::new(Ping { n: 2 }).publish(stream).await.unwrap();

        // The v1 event is skipped, so the first delivery is the v2 one.
        let got = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("timed out")
            .expect("channel closed");
        assert_eq!(got, (2, "v2".to_string()));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn subscriber_drops_malformed_messages() {
        let stream: Arc<dyn EventStream> = Arc::new(LocalEventStream::new(16));
        let (tx, mut rx) = unbounded_channel();
        Collect(tx).subscribe(stream.clone()).await.unwrap();

        stream
            .publish(Ping::SUBJECT.to_string(), b"not json".to_vec())
            .await
            .unwrap();
        Event::new(Ping { n: 3 }).publish(stream).await.unwrap();

        let got = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("timed out")
            .expect("channel closed");
        assert_eq!(got.0, 3);
    }
}
