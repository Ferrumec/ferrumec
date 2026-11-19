//! Ambient request context for events.
//!
//! [`SessionData`] lives in a Tokio task-local. Whoever owns the entry point
//! of a unit of work (an HTTP middleware, a message consumer) opens a scope
//! with [`SessionData::scope`]; the `Outbox` then copies the values into the
//! metadata of every event pushed inside that scope, so handlers never have
//! to thread ids through by hand.
//!
//! ```ignore
//! SessionData::new()
//!     .with_request_id(request_id)
//!     .scope(async {
//!         // ... authentication fills in the rest:
//!         SessionData::update(|s| s.user_id = Some(user_id));
//!         // ... handler code that calls `outbox.push(..)`
//!     })
//!     .await;
//! ```
//!
//! # Caveats
//!
//! - A task-local is visible only to the task that opened the scope.
//!   `tokio::spawn` starts a new task that sees **nothing**; wrap the spawned
//!   future in [`SessionData::scope`] with a copy of [`SessionData::current`]
//!   if it must keep the context.
//! - The outbox reads the context in `push`, in the caller's task. The
//!   background publisher runs on its own task and never sees it.
//! - Outside any scope (background jobs, tests) every accessor is a no-op
//!   and events are left as they were built.

use std::cell::RefCell;
use std::future::Future;

use uuid::Uuid;

/// Per-request identifiers that are copied into event metadata.
///
/// `request_id` is stored on the event as `correlation_id`. `user_id` and
/// `session_id` map to the fields of the same name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionData {
    /// Identifies the request (or other unit of work) being served.
    pub request_id: Option<Uuid>,
    /// The session the request belongs to.
    pub session_id: Option<Uuid>,
    /// The authenticated user, once known.
    pub user_id: Option<Uuid>,
}

tokio::task_local! {
    // `RefCell` so that data learned after the scope was opened (typically
    // the user, after authentication) can be filled in.
    static SESSION: RefCell<SessionData>;
}

impl SessionData {
    /// Creates empty session data.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the request ID.
    pub fn with_request_id(mut self, id: Uuid) -> Self {
        self.request_id = Some(id);
        self
    }

    /// Sets the session ID.
    pub fn with_session_id(mut self, id: Uuid) -> Self {
        self.session_id = Some(id);
        self
    }

    /// Sets the user ID.
    pub fn with_user_id(mut self, id: Uuid) -> Self {
        self.user_id = Some(id);
        self
    }

    /// Runs `fut` with `self` as the current session data.
    ///
    /// Scopes nest: the innermost one wins while it is active, and the outer
    /// one is restored afterwards.
    pub async fn scope<F: Future>(self, fut: F) -> F::Output {
        SESSION.scope(RefCell::new(self), fut).await
    }

    /// Returns a copy of the current session data, or `None` outside a scope.
    pub fn current() -> Option<SessionData> {
        SESSION.try_with(|s| s.borrow().clone()).ok()
    }

    /// Mutates the current session data in place, for example to record the
    /// user once authentication has succeeded.
    ///
    /// Returns `None` (without calling `f`) outside a scope. `f` must not call
    /// back into `SessionData`.
    pub fn update<R>(f: impl FnOnce(&mut SessionData) -> R) -> Option<R> {
        SESSION.try_with(|s| f(&mut s.borrow_mut())).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn no_scope_means_none() {
        assert_eq!(SessionData::current(), None);
        assert_eq!(
            SessionData::update(|s| s.user_id = Some(Uuid::new_v4())),
            None
        );
    }

    #[tokio::test]
    async fn scope_exposes_and_updates_data() {
        let (req, user) = (Uuid::new_v4(), Uuid::new_v4());
        SessionData::new()
            .with_request_id(req)
            .scope(async {
                assert_eq!(SessionData::current().unwrap().user_id, None);
                assert_eq!(SessionData::update(|s| s.user_id = Some(user)), Some(()));
                let now = SessionData::current().unwrap();
                assert_eq!(now.request_id, Some(req));
                assert_eq!(now.user_id, Some(user));
            })
            .await;
        assert_eq!(SessionData::current(), None);
    }

    #[tokio::test]
    async fn spawned_tasks_do_not_inherit() {
        SessionData::new()
            .with_request_id(Uuid::new_v4())
            .scope(async {
                let seen = tokio::spawn(async { SessionData::current() })
                    .await
                    .unwrap();
                assert_eq!(seen, None);
            })
            .await;
    }

    #[tokio::test]
    async fn inner_scope_wins_then_outer_is_restored() {
        let (outer, inner) = (Uuid::new_v4(), Uuid::new_v4());
        SessionData::new()
            .with_request_id(outer)
            .scope(async {
                SessionData::new()
                    .with_request_id(inner)
                    .scope(async {
                        assert_eq!(SessionData::current().unwrap().request_id, Some(inner));
                    })
                    .await;
                assert_eq!(SessionData::current().unwrap().request_id, Some(outer));
            })
            .await;
    }
}
