//! How the crates below the event dispatcher dispatch events to it.
//!
//! Models, the queue worker, and the session guard dispatch events, and the dispatcher builds
//! after the crates they live in, since a queued listener is a job. The application gives its
//! context the dispatcher's entry point as a [`Dispatch`], and [`dispatch`] calls it.

use std::any::{Any, TypeId, type_name};
use std::future::Future;
use std::panic::Location;
use std::sync::Arc;

use futures_util::future::BoxFuture;

use crate::Result;
use crate::context::{Context, Internals};

/// An event with its type erased.
pub type Payload = Arc<dyn Any + Send + Sync>;

/// The dispatcher's entry point: it takes the event's type ID and type name, the event, and where
/// it was dispatched from.
#[derive(Debug, Clone, Copy)]
pub struct Dispatch(
    pub fn(TypeId, &'static str, Payload, &'static Location<'static>) -> BoxFuture<'static, Result<()>>,
);

/// Dispatch an event to the application's listeners, as `laravel::event::dispatch` does.
///
/// # Panics
///
/// The returned future panics when it's polled outside an application's context.
#[track_caller]
pub fn dispatch<E: Send + Sync + 'static>(event: E) -> impl Future<Output = Result<()>> + Send + 'static {
    let caller = Location::caller();

    async move {
        let dispatch = Context::expect_for("laravel::event::dispatch()", caller)
            .part::<Dispatch>()
            .0;

        dispatch(TypeId::of::<E>(), type_name::<E>(), Arc::new(event), caller).await
    }
}
