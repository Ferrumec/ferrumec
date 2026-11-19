use serde::{Deserialize, Serialize};
use std::error::Error;
use std::sync::Arc;
use std::time::SystemTime;
use uuid::Uuid;

/// Who an event is addressed to: a specific entity or a free-form group.
///
/// Parsing a string (via [`FromStr`] or `From<&str>`) yields
/// [`Identifier::Uuid`] when it is a valid UUID and [`Identifier::Tag`]
/// otherwise.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Identifier {
    /// A specific entity, such as a user.
    Uuid(Uuid),
    /// A free-form label, such as a role (`"admins"`) or topic.
    Tag(String),
}

impl From<Uuid> for Identifier {
    fn from(value: Uuid) -> Self {
        Identifier::Uuid(value)
    }
}

impl From<&str> for Identifier {
    fn from(value: &str) -> Identifier {
        if let Ok(v) = value.parse() {
            return v;
        }
        Identifier::Tag(value.to_string())
    }
}

use std::str::FromStr;

impl FromStr for Identifier {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        // Try parsing as UUID first
        if let Ok(uuid) = Uuid::parse_str(s) {
            return Ok(Identifier::Uuid(uuid));
        }
        // Otherwise treat as Tag
        Ok(Identifier::Tag(s.to_string()))
    }
}

use super::EventStream;

/// Envelope metadata attached to every [`Event`].
///
/// [`EventMetaData::new`] fills in a fresh `event_id`, version `"v1"` and the
/// current time; the other fields start empty and are set with the `with_*`
/// builders. [`Event::new`] uses [`EventMetaData::for_type`] instead, so the
/// version comes from [`EventType::VERSION`](super::EventType::VERSION).
///
/// When an event goes through the `Outbox`, empty `producer`,
/// `correlation_id`, `session_id` and `user_id` fields are filled from the
/// outbox's producer name and the ambient [`SessionData`](super::SessionData).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventMetaData {
    /// Unique ID of this event. Subscribers can use it to deduplicate
    /// redelivered events.
    pub event_id: Uuid,
    /// Schema version of the payload. Defaults to `"v1"`.
    pub event_version: String,
    /// When the event was created.
    pub occurred_at: SystemTime,
    /// Name of the service that produced the event.
    pub producer: Option<String>,
    /// Links events that belong to the same logical operation.
    pub correlation_id: Option<Uuid>,
    /// Distributed-tracing ID.
    pub trace_id: Option<Uuid>,
    /// The user the event concerns or originated from.
    pub user_id: Option<Uuid>,
    /// Who the event is addressed to.
    pub audience: Vec<Identifier>,
    /// The session the event originated from.
    pub session_id: Option<Uuid>,
}

impl Default for EventMetaData {
    fn default() -> Self {
        Self::new()
    }
}

impl EventMetaData {
    /// Creates metadata with a random `event_id`, version `"v1"` and the
    /// current time.
    pub fn new() -> Self {
        Self {
            event_id: Uuid::new_v4(),
            event_version: "v1".to_string(),
            occurred_at: SystemTime::now(),
            producer: None,
            correlation_id: None,
            trace_id: None,
            user_id: None,
            session_id: None,
            audience: Vec::new(),
        }
    }

    /// Like [`new`](EventMetaData::new), but with `event_version` taken from
    /// [`EventType::VERSION`](super::EventType::VERSION) of `T`.
    pub fn for_type<T: super::EventType>() -> Self {
        let mut metadata = Self::new();
        metadata.event_version = T::VERSION.to_string();
        metadata
    }

    /// Sets the producing service's name.
    pub fn with_producer(mut self, producer: impl Into<String>) -> Self {
        self.producer = Some(producer.into());
        self
    }

    /// Sets the correlation ID.
    pub fn with_correlation_id(mut self, id: Uuid) -> Self {
        self.correlation_id = Some(id);
        self
    }

    /// Sets the trace ID.
    pub fn with_trace_id(mut self, id: Uuid) -> Self {
        self.trace_id = Some(id);
        self
    }

    /// Sets the user ID.
    pub fn with_user_id(mut self, id: Uuid) -> Self {
        self.user_id = Some(id);
        self
    }

    /// Sets the session ID.
    pub fn with_session_id(mut self, id: Uuid) -> Self {
        self.session_id = Some(id);
        self
    }
    /// Replaces the audience.
    pub fn with_audience(mut self, aud: Vec<Identifier>) -> Self {
        self.audience = aud;
        self
    }

    /// Returns a copy with the empty `producer`, `correlation_id`,
    /// `session_id` and `user_id` fields filled in from `producer` and the
    /// ambient [`SessionData`]. Values that are already set are kept.
    #[cfg(any(feature = "pg", feature = "lite"))]
    pub(crate) fn stamped(&self, producer: Option<&str>) -> Self {
        let mut metadata = self.clone();
        if metadata.producer.is_none() {
            metadata.producer = producer.map(str::to_owned);
        }
        if let Some(session) = super::SessionData::current() {
            metadata.correlation_id = metadata.correlation_id.or(session.request_id);
            metadata.session_id = metadata.session_id.or(session.session_id);
            metadata.user_id = metadata.user_id.or(session.user_id);
        }
        metadata
    }
}

/// Borrowed twin of [`Event`], so an event can be serialized with adjusted
/// metadata without cloning the payload. Must keep the same JSON shape.
#[cfg(any(feature = "pg", feature = "lite"))]
#[derive(Serialize)]
struct EnvelopeRef<'a, T> {
    metadata: EventMetaData,
    payload: &'a T,
}

/// A payload together with its [`EventMetaData`]: the unit that is published
/// and delivered.
///
/// Build one with [`Event::new`] (which takes the version from
/// [`EventType::VERSION`](super::EventType::VERSION)), chain the `with_*`
/// builders, then publish it
/// with [`Event::publish`] or hand it to an `Outbox`. On the
/// wire it is the JSON object `{"metadata": ..., "payload": ...}`.
///
/// ```ignore
/// Event::new(UserRegistered { email })
///     .with_producer("auth-service")
///     .with_correlation_id(correlation_id)
///     .add_audience("admins")
///     .publish(events)
///     .await?;
/// ```
#[derive(Serialize, Deserialize)]
pub struct Event<T> {
    /// Envelope metadata.
    pub metadata: EventMetaData,
    /// The event payload.
    pub payload: T,
}

impl<T: super::EventType + Sync> Event<T> {
    /// Wraps `payload` with fresh metadata whose `event_version` is
    /// [`T::VERSION`](super::EventType::VERSION).
    pub fn new(payload: T) -> Self {
        let metadata = EventMetaData::for_type::<T>();
        Self { metadata, payload }
    }

    /// Serializes the event for the outbox: the same JSON as
    /// [`publish`](Event::publish) would send, but with `producer` and the
    /// ambient session data filled into any metadata fields still empty.
    #[cfg(any(feature = "pg", feature = "lite"))]
    pub(crate) fn encode_stamped(
        &self,
        producer: Option<&str>,
    ) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(&EnvelopeRef {
            metadata: self.metadata.stamped(producer),
            payload: &self.payload,
        })
    }
    /// Serializes the event to JSON and publishes it on `T::SUBJECT`.
    ///
    /// This is fire-and-forget with respect to the database: if you need the
    /// event to be published if and only if a transaction commits, use
    /// `Outbox::push` instead.
    pub async fn publish(
        &self,
        es: Arc<dyn EventStream>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let payload = serde_json::to_string(self)?.into_bytes();
        es.publish(T::SUBJECT.to_string(), payload).await
    }

    /// Sets the producing service's name. Chainable; see [`EventMetaData`].
    pub fn with_producer(mut self, producer: impl Into<String>) -> Self {
        self.metadata = self.metadata.with_producer(producer);
        self
    }

    /// Sets the correlation ID. Chainable; see [`EventMetaData`].
    pub fn with_correlation_id(mut self, id: Uuid) -> Self {
        self.metadata = self.metadata.with_correlation_id(id);
        self
    }

    /// Sets the trace ID. Chainable; see [`EventMetaData`].
    pub fn with_trace_id(mut self, id: Uuid) -> Self {
        self.metadata = self.metadata.with_trace_id(id);
        self
    }

    /// Sets the user ID. Chainable; see [`EventMetaData`].
    pub fn with_user_id(mut self, id: Uuid) -> Self {
        self.metadata = self.metadata.with_user_id(id);
        self
    }

    /// Sets the session ID. Chainable; see [`EventMetaData`].
    pub fn with_session_id(mut self, id: Uuid) -> Self {
        self.metadata = self.metadata.with_session_id(id);
        self
    }
    /// Replaces the audience with `aud`; strings that parse as UUIDs become
    /// [`Identifier::Uuid`], anything else a [`Identifier::Tag`]. Chainable.
    pub fn with_audience<U>(mut self, aud: Vec<U>) -> Self
    where
        U: Into<Identifier>,
    {
        self.metadata = self
            .metadata
            .with_audience(aud.into_iter().map(Into::into).collect());
        self
    }
    /// Appends one entry to the audience. Chainable.
    pub fn add_audience<U>(mut self, aud: U) -> Self
    where
        U: Into<Identifier>,
    {
        self.metadata.audience.push(aud.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::EventType;

    #[derive(Serialize, Deserialize, PartialEq, Debug)]
    struct Versioned {
        n: u32,
    }

    impl EventType for Versioned {
        const SUBJECT: &'static str = "test.versioned";
        const VERSION: &'static str = "v3";
    }

    #[derive(Serialize, Deserialize)]
    struct Defaulted;

    impl EventType for Defaulted {
        const SUBJECT: &'static str = "test.defaulted";
    }

    #[test]
    fn event_takes_version_from_its_type() {
        assert_eq!(Event::new(Versioned { n: 1 }).metadata.event_version, "v3");
        assert_eq!(Event::new(Defaulted).metadata.event_version, "v1");
    }

    #[cfg(any(feature = "pg", feature = "lite"))]
    mod stamping {
        use super::*;
        use crate::event::SessionData;

        fn decode(bytes: &[u8]) -> Event<Versioned> {
            serde_json::from_slice(bytes).unwrap()
        }

        #[tokio::test]
        async fn fills_empty_fields_from_producer_and_session() {
            let (req, ses, user) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
            let event = Event::new(Versioned { n: 7 });
            let bytes = SessionData::new()
                .with_request_id(req)
                .with_session_id(ses)
                .with_user_id(user)
                .scope(async { event.encode_stamped(Some("svc")).unwrap() })
                .await;

            let got = decode(&bytes);
            assert_eq!(got.payload, Versioned { n: 7 });
            assert_eq!(got.metadata.event_id, event.metadata.event_id);
            assert_eq!(got.metadata.event_version, "v3");
            assert_eq!(got.metadata.producer.as_deref(), Some("svc"));
            assert_eq!(got.metadata.correlation_id, Some(req));
            assert_eq!(got.metadata.session_id, Some(ses));
            assert_eq!(got.metadata.user_id, Some(user));
            // The original event is untouched.
            assert!(event.metadata.producer.is_none());
        }

        #[tokio::test]
        async fn explicit_values_win() {
            let (mine, ambient) = (Uuid::new_v4(), Uuid::new_v4());
            let event = Event::new(Versioned { n: 1 })
                .with_producer("explicit")
                .with_user_id(mine)
                .with_correlation_id(mine);
            let bytes = SessionData::new()
                .with_request_id(ambient)
                .with_user_id(ambient)
                .scope(async { event.encode_stamped(Some("outbox")).unwrap() })
                .await;

            let got = decode(&bytes).metadata;
            assert_eq!(got.producer.as_deref(), Some("explicit"));
            assert_eq!(got.user_id, Some(mine));
            assert_eq!(got.correlation_id, Some(mine));
        }

        #[tokio::test]
        async fn without_a_scope_only_the_producer_is_applied() {
            let bytes = Event::new(Versioned { n: 1 })
                .encode_stamped(Some("svc"))
                .unwrap();
            let got = decode(&bytes).metadata;
            assert_eq!(got.producer.as_deref(), Some("svc"));
            assert!(got.correlation_id.is_none());
            assert!(got.user_id.is_none());
            assert!(got.session_id.is_none());
        }

        #[test]
        fn envelope_ref_matches_event_shape() {
            let event = Event::new(Versioned { n: 9 });
            let a = serde_json::to_value(&event).unwrap();
            let b = serde_json::to_value(&EnvelopeRef {
                metadata: event.metadata.clone(),
                payload: &event.payload,
            })
            .unwrap();
            assert_eq!(a, b);
        }
    }
}
