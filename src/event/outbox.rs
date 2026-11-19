#[cfg(feature = "pg")]
mod pg {
    //! Transactional outbox.
    //!
    //! `push` stores an event in the same database transaction as the caller's
    //! business writes, so the event exists if and only if that transaction
    //! commits. A background task then publishes unpublished rows to the
    //! `EventStream` and marks them as published.
    //!
    //! Delivery is at-least-once: if the process dies after the stream accepted
    //! an event but before the row was marked, the event is published again on
    //! the next run. Subscribers should be idempotent (dedupe on
    //! `metadata.event_id`).

    use std::sync::Arc;
    use std::time::Duration;

    use sqlx::postgres::PgListener;
    use sqlx::{PgPool, Postgres, Row, Transaction};
    use tokio::task::JoinHandle;

    use crate::event::{Event, EventError, EventStream, EventType};

    const CHANNEL: &str = "outbox_events";
    const BATCH_SIZE: i64 = 100;
    /// Safety net in case a notification is missed (e.g. listener reconnecting).
    const POLL_INTERVAL: Duration = Duration::from_secs(5);
    const RETRY_DELAY: Duration = Duration::from_secs(2);

    /// A transactional outbox: publish an event if, and only if, a database
    /// transaction commits.
    ///
    /// Calling [`EventStream::publish`] right after `COMMIT` can lose the event
    /// if the process dies in between, and publishing before the commit can
    /// announce something that is then rolled back. The outbox avoids both:
    /// [`push`](Outbox::push) writes the event into the `outbox_events` table
    /// inside the caller's transaction, and a background task publishes pending
    /// rows to the [`EventStream`] afterwards.
    ///
    /// ```ignore
    /// let outbox = Outbox::new(infra.database(), infra.event_stream()).await?;
    ///
    /// let mut tx = infra.database().begin().await?;
    /// sqlx::query("INSERT INTO users (id, email) VALUES ($1, $2)")
    ///     .bind(id)
    ///     .bind(&email)
    ///     .execute(&mut *tx)
    ///     .await?;
    /// outbox
    ///     .push(&Event::new(UserRegistered { email }), &mut tx)
    ///     .await?;
    /// tx.commit().await?; // the event is published after this succeeds
    /// ```
    ///
    /// # Guarantees
    ///
    /// - **At-least-once delivery.** If the process dies after the stream
    ///   accepted an event but before the row was marked published, the event is
    ///   sent again. Subscribers should dedupe on `metadata.event_id`.
    /// - **Order.** Events are published in insertion order by one publisher. On
    ///   a failure the batch stops, so a later event never overtakes a failed
    ///   one. With several instances sharing the table, order across instances is
    ///   not guaranteed.
    /// - **Safe to run on many instances.** Pending rows are claimed with
    ///   `FOR UPDATE SKIP LOCKED`.
    ///
    /// # Producer and session data
    ///
    /// Set the service name once with [`Outbox::with_producer`]. On every
    /// [`push`](Outbox::push), fields the event leaves empty are filled in:
    /// `producer` from the outbox, and `correlation_id` (the request id),
    /// `session_id` and `user_id` from the ambient
    /// [`SessionData`](crate::event::SessionData). Values set on the event
    /// itself always win. This happens in `push`, in the caller's task, because
    /// the background publisher cannot see the request's task-local.
    ///
    /// # Storage
    ///
    /// [`Outbox::new`] creates the `outbox_events` table and a partial index on
    /// unpublished rows if they don't exist. Published rows are kept with
    /// `published_at` set; delete old ones periodically.
    ///
    /// Dropping the `Outbox` stops the background publisher. Unpublished events
    /// stay in the table and are sent by the next instance.
    pub struct Outbox {
        worker: JoinHandle<()>,
        producer: Option<Arc<str>>,
    }

    impl Outbox {
        /// Creates the outbox table if needed, then spawns the background
        /// publisher. Events left unpublished by a previous run are published
        /// immediately.
        ///
        /// Must be called inside a Tokio runtime. It opens one dedicated
        /// connection (detached from the pool) to `LISTEN` for new events, in
        /// addition to the pool connections used while publishing. Publishing runs in a database
        /// transaction held open for each batch of up to 100 events, so a slow
        /// stream keeps a pool connection busy for that long.
        ///
        /// Create one `Outbox` per process and share it (for example in an
        /// `Arc`); it is not `Clone`.
        ///
        /// # Errors
        ///
        /// Returns an error if the table cannot be created or the listener
        /// cannot connect. Later publish failures are logged and retried.
        pub async fn new(
            database: PgPool,
            stream: Arc<dyn EventStream>,
        ) -> Result<Self, sqlx::Error> {
            migrate(&database).await?;

            // Listen before the first drain so no notification can slip between
            // the drain and the first wait.
            let mut listener = PgListener::connect_with(&database).await?;
            listener.listen(CHANNEL).await?;

            let worker = tokio::spawn(run(database, stream, listener));
            Ok(Self {
                worker,
                producer: None,
            })
        }

        /// Sets the producer name stamped on events that don't carry one.
        ///
        /// Chain it onto [`Outbox::new`]; it affects only later calls to
        /// [`push`](Outbox::push), and an event's own `producer` always wins.
        pub fn with_producer(mut self, producer: impl Into<String>) -> Self {
            self.producer = Some(Arc::from(producer.into()));
            self
        }

        /// Writes `event` to the outbox using the caller's transaction and wakes
        /// the publisher.
        ///
        /// The wake-up is a `pg_notify` issued inside the transaction, which
        /// Postgres only delivers when the transaction commits. The publisher
        /// therefore never wakes up before the row is visible, and a rollback
        /// wakes nobody.
        ///
        /// The event is stored as JSON together with its `T::SUBJECT`, with the
        /// outbox's producer and the ambient session data filled into any
        /// metadata fields the event left empty. Nothing is
        /// published by this call; the event is sent only after `tx` commits. If
        /// the transaction rolls back, the event is discarded with it.
        ///
        /// # Errors
        ///
        /// Returns an error if serialization or either database statement fails.
        /// The transaction should then be rolled back, as usual. Pushing the
        /// same `event_id` twice fails on the unique constraint.
        ///
        /// The wake-up uses Postgres `LISTEN`/`NOTIFY`, which does not work
        /// through PgBouncer in transaction-pooling mode. In that case events are
        /// still published, but only on the 5 second poll.
        pub async fn push<T: EventType>(
            &self,
            event: &Event<T>,
            tx: &mut Transaction<'_, Postgres>,
        ) -> Result<(), EventError> {
            let payload = event.encode_stamped(self.producer.as_deref())?;

            sqlx::query(
                "INSERT INTO outbox_events (event_id, subject, payload) VALUES ($1, $2, $3)",
            )
            .bind(event.metadata.event_id)
            .bind(T::SUBJECT)
            .bind(payload)
            .execute(&mut **tx)
            .await?;

            sqlx::query("SELECT pg_notify($1, '')")
                .bind(CHANNEL)
                .execute(&mut **tx)
                .await?;

            Ok(())
        }
    }

    impl Drop for Outbox {
        fn drop(&mut self) {
            // Anything in flight stays unpublished and is retried on next start.
            self.worker.abort();
        }
    }

    async fn migrate(pool: &PgPool) -> Result<(), sqlx::Error> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS outbox_events (
            id           BIGSERIAL PRIMARY KEY,
            event_id     UUID        NOT NULL UNIQUE,
            subject      TEXT        NOT NULL,
            payload      BYTEA       NOT NULL,
            created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
            published_at TIMESTAMPTZ
        )",
        )
        .execute(pool)
        .await?;

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS outbox_events_unpublished_idx
         ON outbox_events (id) WHERE published_at IS NULL",
        )
        .execute(pool)
        .await?;

        Ok(())
    }

    async fn run(pool: PgPool, stream: Arc<dyn EventStream>, mut listener: PgListener) {
        loop {
            // Drain everything currently pending.
            loop {
                match publish_batch(&pool, stream.as_ref()).await {
                    Ok(n) if n as i64 == BATCH_SIZE => continue, // probably more
                    Ok(_) => break,
                    Err(e) => {
                        tracing::warn!("outbox publish failed, will retry: {e}");
                        tokio::time::sleep(RETRY_DELAY).await;
                        break;
                    }
                }
            }

            // Sleep until a committed push notifies us, or the poll interval
            // elapses. Notifications that arrive while draining stay queued on
            // the listener, so `recv` returns immediately for them.
            tokio::select! {
                res = listener.recv() => {
                    if let Err(e) = res {
                        tracing::warn!("outbox listener error (sqlx reconnects automatically): {e}");
                        tokio::time::sleep(RETRY_DELAY).await;
                    }
                }
                _ = tokio::time::sleep(POLL_INTERVAL) => {}
            }
        }
    }

    /// Publishes up to `BATCH_SIZE` unpublished events in insertion order and
    /// returns how many were published.
    ///
    /// Rows are locked with `FOR UPDATE SKIP LOCKED`, so several service
    /// instances can run an outbox on the same table without publishing the same
    /// row concurrently. On a publish failure the batch stops there; events
    /// already published in it are still marked, and the error is returned.
    async fn publish_batch(pool: &PgPool, stream: &dyn EventStream) -> Result<usize, EventError> {
        let mut tx = pool.begin().await?;

        let rows = sqlx::query(
            "SELECT id, subject, payload
         FROM outbox_events
         WHERE published_at IS NULL
         ORDER BY id
         LIMIT $1
         FOR UPDATE SKIP LOCKED",
        )
        .bind(BATCH_SIZE)
        .fetch_all(&mut *tx)
        .await?;

        let mut published: Vec<i64> = Vec::with_capacity(rows.len());
        let mut failure: Option<EventError> = None;

        for row in &rows {
            let id: i64 = row.try_get("id")?;
            let subject: String = row.try_get("subject")?;
            let payload: Vec<u8> = row.try_get("payload")?;

            match stream.publish(subject, payload).await {
                Ok(()) => published.push(id),
                Err(e) => {
                    failure = Some(e);
                    break; // keep ordering: don't skip past a failed event
                }
            }
        }

        if !published.is_empty() {
            sqlx::query("UPDATE outbox_events SET published_at = now() WHERE id = ANY($1)")
                .bind(&published)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;

        match failure {
            Some(e) => Err(e),
            None => Ok(published.len()),
        }
    }
}

#[cfg(feature = "lite")]
mod lite {
    //! Transactional outbox (SQLite).
    //!
    //! `push` stores an event in the same database transaction as the caller's
    //! business writes, so the event exists if and only if that transaction
    //! commits. A background task then publishes unpublished rows to the
    //! `EventStream` and marks them as published.
    //!
    //! Delivery is at-least-once: if the process dies after the stream accepted
    //! an event but before the row was marked, the event is published again on
    //! the next run. Subscribers should be idempotent (dedupe on
    //! `metadata.event_id`).

    use std::sync::Arc;
    use std::time::Duration;

    use sqlx::{Row, Sqlite, SqlitePool, Transaction};
    use tokio::sync::Notify;
    use tokio::task::JoinHandle;

    use crate::event::{Event, EventError, EventStream, EventType};

    const BATCH_SIZE: i64 = 100;
    /// Fallback in case `wake` is not called (or another process wrote to the file).
    const POLL_INTERVAL: Duration = Duration::from_secs(1);
    const RETRY_DELAY: Duration = Duration::from_secs(2);

    /// A transactional outbox: publish an event if, and only if, a database
    /// transaction commits.
    ///
    /// Calling [`EventStream::publish`] right after `COMMIT` can lose the event
    /// if the process dies in between, and publishing before the commit can
    /// announce something that is then rolled back. The outbox avoids both:
    /// [`push`](Outbox::push) writes the event into the `outbox_events` table
    /// inside the caller's transaction, and a background task publishes pending
    /// rows to the [`EventStream`] afterwards.
    ///
    /// ```ignore
    /// let outbox = Outbox::new(pool.clone(), stream).await?;
    ///
    /// let mut tx = pool.begin().await?;
    /// sqlx::query("INSERT INTO users (id, email) VALUES ($1, $2)")
    ///     .bind(id)
    ///     .bind(&email)
    ///     .execute(&mut *tx)
    ///     .await?;
    /// outbox
    ///     .push(&Event::new(UserRegistered { email }), &mut tx)
    ///     .await?;
    /// tx.commit().await?;
    /// outbox.wake(); // publish now instead of waiting for the poll
    /// ```
    ///
    /// # Guarantees
    ///
    /// - **At-least-once delivery.** If the process dies after the stream
    ///   accepted an event but before the row was marked published, the event is
    ///   sent again. Subscribers should dedupe on `metadata.event_id`.
    /// - **Order.** Events are published in insertion order by one publisher. On
    ///   a failure the batch stops, so a later event never overtakes a failed
    ///   one.
    /// - **Multiple instances.** SQLite has no row claiming, so several
    ///   publishers on the same database file may publish the same event more
    ///   than once, and order across them is not guaranteed. Prefer a single
    ///   publisher per database.
    ///
    /// # Producer and session data
    ///
    /// Set the service name once with [`Outbox::with_producer`]. On every
    /// [`push`](Outbox::push), fields the event leaves empty are filled in:
    /// `producer` from the outbox, and `correlation_id` (the request id),
    /// `session_id` and `user_id` from the ambient
    /// [`SessionData`](crate::event::SessionData). Values set on the event
    /// itself always win. This happens in `push`, in the caller's task, because
    /// the background publisher cannot see the request's task-local.
    ///
    /// # Storage
    ///
    /// [`Outbox::new`] creates the `outbox_events` table and a partial index on
    /// unpublished rows if they don't exist. Published rows are kept with
    /// `published_at` set; delete old ones periodically.
    ///
    /// For best behavior, open the pool with WAL journal mode and a non-zero
    /// `busy_timeout`, so the publisher and writers don't fail with
    /// `SQLITE_BUSY`.
    ///
    /// Dropping the `Outbox` stops the background publisher. Unpublished events
    /// stay in the table and are sent by the next instance.
    pub struct Outbox {
        worker: JoinHandle<()>,
        notify: Arc<Notify>,
        producer: Option<Arc<str>>,
    }

    impl Outbox {
        /// Creates the outbox table if needed, then spawns the background
        /// publisher. Events left unpublished by a previous run are published
        /// immediately.
        ///
        /// Must be called inside a Tokio runtime. Create one `Outbox` per process
        /// and share it (for example in an `Arc`); it is not `Clone`.
        ///
        /// # Errors
        ///
        /// Returns an error if the table cannot be created. Later publish
        /// failures are logged and retried.
        pub async fn new(
            database: SqlitePool,
            stream: Arc<dyn EventStream>,
        ) -> Result<Self, sqlx::Error> {
            migrate(&database).await?;

            let notify = Arc::new(Notify::new());
            // Stores a permit so the first drain happens right away.
            notify.notify_one();

            let worker = tokio::spawn(run(database, stream, notify.clone()));
            Ok(Self {
                worker,
                notify,
                producer: None,
            })
        }

        /// Sets the producer name stamped on events that don't carry one.
        ///
        /// Chain it onto [`Outbox::new`]; it affects only later calls to
        /// [`push`](Outbox::push), and an event's own `producer` always wins.
        pub fn with_producer(mut self, producer: impl Into<String>) -> Self {
            self.producer = Some(Arc::from(producer.into()));
            self
        }

        /// Writes `event` to the outbox using the caller's transaction.
        ///
        /// The event is stored as JSON together with its `T::SUBJECT`, with the
        /// outbox's producer and the ambient session data filled into any
        /// metadata fields the event left empty. Nothing is
        /// published by this call; the event is sent only after `tx` commits. If
        /// the transaction rolls back, the event is discarded with it.
        ///
        /// SQLite cannot notify at commit time, so call [`wake`](Outbox::wake)
        /// after `tx.commit()` to publish immediately. Without it the event goes
        /// out on the next poll (at most one second later).
        ///
        /// # Errors
        ///
        /// Returns an error if serialization or the database statement fails.
        /// The transaction should then be rolled back, as usual. Pushing the
        /// same `event_id` twice fails on the unique constraint.
        pub async fn push<T: EventType>(
            &self,
            event: &Event<T>,
            tx: &mut Transaction<'_, Sqlite>,
        ) -> Result<(), EventError> {
            let payload = event.encode_stamped(self.producer.as_deref())?;

            sqlx::query(
                "INSERT INTO outbox_events (event_id, subject, payload) VALUES ($1, $2, $3)",
            )
            .bind(event.metadata.event_id)
            .bind(T::SUBJECT)
            .bind(payload)
            .execute(&mut **tx)
            .await?;

            Ok(())
        }

        /// Wakes the publisher. Call this after the transaction that pushed
        /// events has committed. Cheap, non-blocking, and safe to call at any
        /// time; redundant calls are coalesced.
        pub fn wake(&self) {
            self.notify.notify_one();
        }
    }

    impl Drop for Outbox {
        fn drop(&mut self) {
            // Anything in flight stays unpublished and is retried on next start.
            self.worker.abort();
        }
    }

    async fn migrate(pool: &SqlitePool) -> Result<(), sqlx::Error> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS outbox_events (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id     BLOB NOT NULL UNIQUE,
            subject      TEXT NOT NULL,
            payload      BLOB NOT NULL,
            created_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
            published_at TEXT
        )",
        )
        .execute(pool)
        .await?;

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS outbox_events_unpublished_idx
         ON outbox_events (id) WHERE published_at IS NULL",
        )
        .execute(pool)
        .await?;

        Ok(())
    }

    async fn run(pool: SqlitePool, stream: Arc<dyn EventStream>, notify: Arc<Notify>) {
        loop {
            // Sleep until woken or the poll interval elapses. `notify_one` stores
            // a permit, so a wake that arrives while draining is not lost.
            tokio::select! {
                _ = notify.notified() => {}
                _ = tokio::time::sleep(POLL_INTERVAL) => {}
            }

            // Drain everything currently pending.
            loop {
                match publish_batch(&pool, stream.as_ref()).await {
                    Ok(n) if n as i64 == BATCH_SIZE => continue, // probably more
                    Ok(_) => break,
                    Err(e) => {
                        tracing::warn!("outbox publish failed, will retry: {e}");
                        tokio::time::sleep(RETRY_DELAY).await;
                        break;
                    }
                }
            }
        }
    }

    /// Publishes up to `BATCH_SIZE` unpublished events in insertion order and
    /// returns how many were published.
    ///
    /// No transaction is held while publishing, so a slow stream never blocks
    /// writers. On a publish failure the batch stops there; events already
    /// published in it are still marked, and the error is returned.
    async fn publish_batch(
        pool: &SqlitePool,
        stream: &dyn EventStream,
    ) -> Result<usize, EventError> {
        let rows = sqlx::query(
            "SELECT id, subject, payload
         FROM outbox_events
         WHERE published_at IS NULL
         ORDER BY id
         LIMIT $1",
        )
        .bind(BATCH_SIZE)
        .fetch_all(pool)
        .await?;

        let mut published: Vec<i64> = Vec::with_capacity(rows.len());
        let mut failure: Option<EventError> = None;

        for row in &rows {
            let id: i64 = row.try_get("id")?;
            let subject: String = row.try_get("subject")?;
            let payload: Vec<u8> = row.try_get("payload")?;

            match stream.publish(subject, payload).await {
                Ok(()) => published.push(id),
                Err(e) => {
                    failure = Some(e);
                    break; // keep ordering: don't skip past a failed event
                }
            }
        }

        if !published.is_empty() {
            // SQLite has no array binds; mark the rows in one short transaction.
            let mut tx = pool.begin().await?;
            for id in &published {
                sqlx::query(
                    "UPDATE outbox_events
                 SET published_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                 WHERE id = $1",
                )
                .bind(id)
                .execute(&mut *tx)
                .await?;
            }
            tx.commit().await?;
        }

        match failure {
            Some(e) => Err(e),
            None => Ok(published.len()),
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::event::{LocalEventStream, SessionData};
        use serde::{Deserialize, Serialize};
        use sqlx::sqlite::SqlitePoolOptions;
        use uuid::Uuid;

        #[derive(Serialize, Deserialize)]
        struct Ping {
            n: u32,
        }

        impl EventType for Ping {
            const SUBJECT: &'static str = "test.ping";
            const VERSION: &'static str = "v2";
        }

        async fn outbox() -> (Outbox, SqlitePool) {
            // One connection: every connection to `:memory:` is its own database.
            let pool = SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .unwrap();
            let outbox = Outbox::new(pool.clone(), Arc::new(LocalEventStream::new(16)))
                .await
                .unwrap()
                .with_producer("test-service");
            (outbox, pool)
        }

        async fn push(outbox: &Outbox, pool: &SqlitePool, event: Event<Ping>) {
            let mut tx = pool.begin().await.unwrap();
            outbox.push(&event, &mut tx).await.unwrap();
            tx.commit().await.unwrap();
        }

        async fn stored(pool: &SqlitePool) -> Event<Ping> {
            let bytes: Vec<u8> = sqlx::query_scalar("SELECT payload FROM outbox_events")
                .fetch_one(pool)
                .await
                .unwrap();
            serde_json::from_slice(&bytes).unwrap()
        }

        #[tokio::test]
        async fn push_stamps_producer_version_and_session() {
            let (outbox, pool) = outbox().await;
            let (req, ses, user) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());

            SessionData::new()
                .with_request_id(req)
                .with_session_id(ses)
                .scope(async {
                    SessionData::update(|s| s.user_id = Some(user));
                    push(&outbox, &pool, Event::new(Ping { n: 1 })).await;
                })
                .await;

            let got = stored(&pool).await;
            assert_eq!(got.payload.n, 1);
            assert_eq!(got.metadata.event_version, "v2");
            assert_eq!(got.metadata.producer.as_deref(), Some("test-service"));
            assert_eq!(got.metadata.correlation_id, Some(req));
            assert_eq!(got.metadata.session_id, Some(ses));
            assert_eq!(got.metadata.user_id, Some(user));
        }

        #[tokio::test]
        async fn push_outside_a_scope_only_adds_the_producer() {
            let (outbox, pool) = outbox().await;
            push(&outbox, &pool, Event::new(Ping { n: 2 })).await;

            let got = stored(&pool).await.metadata;
            assert_eq!(got.producer.as_deref(), Some("test-service"));
            assert!(got.correlation_id.is_none());
            assert!(got.session_id.is_none());
            assert!(got.user_id.is_none());
        }
    }
}

#[cfg(feature = "lite")]
pub use lite::Outbox;
#[cfg(feature = "pg")]
pub use pg::Outbox;
