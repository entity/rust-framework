//! Events that the session guard dispatches as users log in and out.
//!
//! The events that carry a user are generic over the user type, so a listener names its own:
//!
//! ```
//! # use laravel::auth::Authenticatable;
//! # use laravel::hash::PasswordHash;
//! # #[derive(Clone)] pub struct User { pub email: String }
//! # impl Authenticatable for User {
//! #     type Id = u64;
//! #     fn auth_id(&self) -> u64 { 1 }
//! #     fn auth_password(&self) -> Option<&PasswordHash> { None }
//! #     fn remember_token(&self) -> Option<&str> { None }
//! # }
//! use laravel::Application;
//! use laravel::auth::events::{Failed, Login};
//! use laravel::event::Event;
//!
//! Application::configure().with_events(|events, _| {
//!     events.listen(|event: Event<Login<User>>| async move {
//!         tracing::info!(email = %event.user.email, remember = event.remember, "A user logged in");
//!     });
//!     events.listen(|event: Event<Failed<User>>| async move {
//!         tracing::warn!(login = %event.login, "A login failed");
//!     });
//! });
//! ```
//!
//! A user that a [`RequestGuard`](super::RequestGuard) authenticates, or that
//! [`TestRequest::acting_as`](crate::testing::TestRequest::acting_as) sets, doesn't dispatch these
//! events. When a listener fails, the error handler reports the error, and the login or logout
//! goes on. Inside a database transaction, the listeners run after it commits, as the
//! [events guide](https://github.com/laravel/rust-framework/blob/0.x/docs/events.md#database-transactions)
//! describes.

/// Dispatched when [`Auth::attempt`](super::Auth::attempt) starts, before it checks the
/// credentials.
#[derive(Clone, Debug)]
pub struct Attempting {
    /// The login the user entered, such as their email address. The event doesn't hold the
    /// password.
    pub login: String,
    /// Whether the attempt remembers the user with a cookie.
    pub remember: bool,
}

/// Dispatched when [`Auth::attempt`](super::Auth::attempt) or [`Auth::validate`](super::Auth::validate)
/// finds that the credentials are valid, before the user is logged in.
#[derive(Clone, Debug)]
pub struct Validated<U> {
    /// The user whose credentials are valid.
    pub user: U,
}

/// Dispatched when [`Auth::attempt`](super::Auth::attempt) fails because the credentials are
/// wrong.
///
/// A listener that does slow work only when `user` is `Some` makes failed logins for existing
/// accounts take longer, which tells an attacker which logins have accounts.
#[derive(Clone, Debug)]
pub struct Failed<U> {
    /// The user that the login belongs to, or `None` when no user has it.
    pub user: Option<U>,
    /// The login the user entered, such as their email address. The event doesn't hold the
    /// password.
    pub login: String,
}

/// Dispatched when a user logs in through [`Auth::login`](super::Auth::login) or
/// [`Auth::attempt`](super::Auth::attempt), or when a remember cookie logs them back in.
#[derive(Clone, Debug)]
pub struct Login<U> {
    /// The user who logged in.
    pub user: U,
    /// Whether the user is remembered with a cookie. A login through a remember cookie is `true`.
    pub remember: bool,
}

/// Dispatched when a request loads its user from the session, and after
/// [`Auth::login`](super::Auth::login) or [`Auth::attempt`](super::Auth::attempt) logs a user in.
///
/// The [`Authenticated`](super::Authenticated) extractor has the same name, so refer to the event
/// as `events::Authenticated`.
#[derive(Clone, Debug)]
pub struct Authenticated<U> {
    /// The logged-in user.
    pub user: U,
}

/// Dispatched when [`Auth::logout`](super::Auth::logout) logs a user out.
#[derive(Clone, Debug)]
pub struct Logout<U> {
    /// The user who logged out.
    pub user: U,
}

/// Dispatched when [`Auth::logout_current_device`](super::Auth::logout_current_device) logs a
/// user out of the current device, or when a session's user changed their password elsewhere, so
/// the session no longer logs them in.
#[derive(Clone, Debug)]
pub struct CurrentDeviceLogout<U> {
    /// The user who logged out.
    pub user: U,
}

/// Dispatched when [`Auth::update_password`](super::Auth::update_password) logs a user out of
/// their other devices.
#[derive(Clone, Debug)]
pub struct OtherDeviceLogout<U> {
    /// The user, with their new password hash.
    pub user: U,
}
