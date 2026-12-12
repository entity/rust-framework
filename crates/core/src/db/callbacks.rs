use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};

use futures_util::FutureExt;
use futures_util::future::BoxFuture;

use crate::context::{Context, Internals};
use crate::errors::panic;
use crate::{Error, Result};

pub type Callback = Box<dyn FnOnce() -> BoxFuture<'static, Result<()>> + Send>;

tokio::task_local! {
    static CURRENT: Option<Scope>;
    static COMMITS: Arc<Commits>;
}

/// Root commits begun while a future runs, so work that must follow them, such as releasing a cache
/// lock after its caller stops waiting, can wait for them. A commit runs in a task of its own, so it
/// can outlive the future that began it.
#[derive(Debug)]
pub struct Commits {
    running: tokio::sync::watch::Sender<usize>,
    parent: Option<Arc<Commits>>,
}

impl Commits {
    /// Track the root commits that `future` begins, including in nested tracking.
    pub fn track<F: Future>(future: F) -> (Arc<Self>, impl Future<Output = F::Output>) {
        let commits = Arc::new(Self {
            running: tokio::sync::watch::Sender::new(0),
            parent: COMMITS.try_with(Arc::clone).ok(),
        });
        (Arc::clone(&commits), COMMITS.scope(commits, future))
    }

    /// Wait until every tracked commit and its after-commit work has finished.
    pub async fn finished(&self) {
        let _ = self.running.subscribe().wait_for(|running| *running == 0).await;
    }

    fn start(self: &Arc<Self>) -> Running {
        for tracked in self.enclosing() {
            tracked.running.send_modify(|running| *running += 1);
        }
        Running(Arc::clone(self))
    }

    /// This tracking and every tracking it's nested in, innermost first.
    fn enclosing(&self) -> impl Iterator<Item = &Self> {
        std::iter::successors(Some(self), |commits| commits.parent.as_deref())
    }
}

/// A root commit in progress, counted by every enclosing [`Commits`] until it drops.
#[derive(Debug)]
pub struct Running(Arc<Commits>);

impl Drop for Running {
    fn drop(&mut self) {
        for tracked in self.0.enclosing() {
            tracked.running.send_modify(|running| *running -= 1);
        }
    }
}

/// Count a root commit beginning in the current task, for as long as the returned value lives.
pub fn commit_started() -> Option<Running> {
    COMMITS.try_with(Commits::start).ok()
}

/// A transaction frame installed for a task, and the task that runs the transaction's closure.
/// Only that task's queries join the transaction. A context restored in a spawned task keeps the
/// original task, so its queries don't join.
#[derive(Debug, Clone)]
pub struct Scope {
    frame: Arc<Frame>,
    task: Option<tokio::task::Id>,
}

/// The innermost scoped frame, or the savepoint begun in it with `begin` when one is open. Each
/// frame has at most one pending child, the last one begun, because a savepoint commits before its
/// parent.
pub fn current() -> Option<Arc<Frame>> {
    captured().map(|scope| scope.frame)
}

/// The current frame with the task that runs its transaction, for a context to restore elsewhere.
pub fn captured() -> Option<Scope> {
    let Scope { frame, task } = CURRENT.try_with(Clone::clone).ok().flatten()?;
    Some(Scope {
        frame: frame.innermost(),
        task,
    })
}

/// Run `future` in `frame`'s transaction context, as the task whose queries join it.
///
/// While the future is alive, code outside it no longer follows the frame from its parent, so a
/// sibling `join!` branch keeps its own level instead of running its queries in this one.
pub fn scope<F: Future>(frame: Arc<Frame>, future: F) -> impl Future<Output = F::Output> {
    let entered = Entered::new(Arc::clone(&frame));
    let scope = Scope {
        frame,
        task: tokio::task::try_id(),
    };
    async move {
        let _entered = entered;
        CURRENT.scope(Some(scope), future).await
    }
}

/// Counts a frame's live scopes for as long as it's held.
struct Entered(Arc<Frame>);

impl Entered {
    fn new(frame: Arc<Frame>) -> Self {
        frame.scopes.fetch_add(1, Ordering::AcqRel);
        Self(frame)
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        self.0.scopes.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Restore a captured transaction context, keeping the task that joins it.
pub fn restore<F: Future>(scope: Option<Scope>, future: F) -> impl Future<Output = F::Output> {
    CURRENT.scope(scope, future)
}

pub fn sync_restore<T>(scope: Option<Scope>, function: impl FnOnce() -> T) -> T {
    if scope.is_none() && !CURRENT.try_with(Option::is_some).unwrap_or(false) {
        return function();
    }
    CURRENT.sync_scope(scope, function)
}

#[derive(Clone, Copy)]
enum Status {
    Pending,
    Released,
    Committed,
    Aborted,
}

struct State {
    status: Status,
    callbacks: Vec<Callback>,
    children: Vec<Arc<Frame>>,
}

pub struct Frame {
    connection: u64,
    /// The transaction's shared connection, which queries joining it use.
    handle: Box<dyn Any + Send + Sync>,
    parent: Option<Weak<Self>>,
    enclosing: Option<Weak<Self>>,
    state: Mutex<State>,
    /// Live closures running in this frame, with [`scope`].
    scopes: AtomicUsize,
}

impl std::fmt::Debug for Frame {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Frame").finish_non_exhaustive()
    }
}

impl Frame {
    /// A level's frame. A savepoint joins its parent's children once the database has begun it.
    pub fn new(connection: u64, handle: Box<dyn Any + Send + Sync>, parent: Option<&Arc<Self>>) -> Arc<Self> {
        let enclosing = match parent {
            Some(_) => None,
            None => current().as_ref().map(Arc::downgrade),
        };
        Arc::new(Self {
            connection,
            handle,
            parent: parent.map(Arc::downgrade),
            enclosing,
            state: Mutex::new(State {
                status: Status::Pending,
                callbacks: Vec::new(),
                children: Vec::new(),
            }),
            scopes: AtomicUsize::new(0),
        })
    }

    /// Record a savepoint the database has begun inside this frame's level.
    pub fn nest(&self, child: Arc<Self>) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .children
            .push(child);
    }

    pub fn handle<T: 'static>(&self) -> Option<&T> {
        self.handle.downcast_ref()
    }

    fn is_pending(&self) -> bool {
        matches!(
            self.state.lock().unwrap_or_else(PoisonError::into_inner).status,
            Status::Pending
        )
    }

    /// This frame, or the savepoint that code in its scope runs in, followed through nested savepoints.
    fn innermost(self: Arc<Self>) -> Arc<Self> {
        let mut frame = self;
        while let Some(child) = frame.open_child() {
            frame = child;
        }
        frame
    }

    /// The savepoint that code in this frame's scope runs in: one begun with `begin` and used inline.
    /// A savepoint whose closure runs in its own scope belongs to other code, such as another `join!`
    /// branch.
    fn open_child(&self) -> Option<Arc<Self>> {
        let child = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .children
            .last()
            .cloned()?;
        (child.scopes.load(Ordering::Acquire) == 0 && child.is_pending()).then_some(child)
    }

    fn register(&self, callback: Callback) -> Result<Option<Callback>> {
        let status = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if matches!(state.status, Status::Pending) {
                state.callbacks.push(callback);
                return Ok(None);
            }
            state.status
        };
        match status {
            Status::Released => self
                .parent
                .as_ref()
                .and_then(Weak::upgrade)
                .ok_or_else(|| crate::error::fail("transaction parent is no longer available"))?
                .register(callback),
            Status::Committed => Ok(Some(callback)),
            Status::Aborted => Err(crate::error::fail(
                "can't register after-commit work in a rolled-back transaction context",
            )),
            Status::Pending => unreachable!(),
        }
    }

    /// Commit this frame's level. A savepoint's callbacks wait for its parent's outcome, and a root's
    /// are returned to run.
    pub fn commit(&self) -> Vec<Callback> {
        if self.parent.is_none() {
            return self.finish(true);
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(state.status, Status::Pending) {
            state.status = Status::Released;
        }
        Vec::new()
    }

    /// Discard this frame's callbacks and its savepoints', because its level rolled back.
    pub fn abort(&self) {
        self.finish(false);
    }

    fn finish(&self, committed: bool) -> Vec<Callback> {
        let (commit, callbacks, children) = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if matches!(state.status, Status::Aborted | Status::Committed) {
                return Vec::new();
            }
            let commit = committed && (self.parent.is_none() || matches!(state.status, Status::Released));
            state.status = if commit { Status::Committed } else { Status::Aborted };
            (
                commit,
                std::mem::take(&mut state.callbacks),
                std::mem::take(&mut state.children),
            )
        };
        let mut ready = Vec::new();
        for child in children {
            ready.extend(child.finish(committed));
        }
        if commit {
            ready.extend(callbacks);
        }
        ready
    }
}

/// Run callbacks in the root commit's task, outside the committing application's context.
/// Each callback restores its registration context. The shutdown deadline stops unfinished work.
pub fn run_committed(
    callbacks: Vec<Callback>,
    cut_off: Option<impl Future<Output = ()> + Send + 'static>,
) -> BoxFuture<'static, Result<()>> {
    let run = panic::catch(async move {
        for callback in callbacks {
            callback().await?;
        }
        Ok::<_, Error>(())
    });

    Box::pin(async move {
        let result = match cut_off {
            Some(cut_off) => tokio::select! {
                biased;
                () = cut_off => Err(crate::error::fail("the application shut down before after-commit work finished")),
                result = run => result,
            },
            None => run.await,
        };
        result.map_err(|source| AfterCommitError { source: source.into() }.into())
    })
}

/// Where the current task stands relative to a pending transaction on `connection`.
#[derive(Debug)]
pub enum Enclosing {
    Outside,
    /// The task runs the innermost pending transaction level on the connection.
    Joins(Arc<Frame>),
    /// The transaction is pending, but another task runs it, such as the task that spawned this one.
    OtherTask,
}

pub fn enclosing(connection: u64) -> Enclosing {
    let Some(Scope { mut frame, task }) = captured() else {
        return Enclosing::Outside;
    };
    loop {
        if frame.connection == connection && frame.is_pending() {
            return if task == tokio::task::try_id() {
                Enclosing::Joins(frame)
            } else {
                Enclosing::OtherTask
            };
        }
        // A savepoint's parent is the level it nests in. An enclosing transaction on another connection is...
        // entered at its innermost open savepoint, where this task's queries on that connection run...
        let outer = match &frame.parent {
            Some(parent) => parent.upgrade(),
            None => frame.enclosing.as_ref().and_then(Weak::upgrade).map(Frame::innermost),
        };
        match outer {
            Some(outer) => frame = outer,
            None => return Enclosing::Outside,
        }
    }
}

/// The error a transaction returns when it committed, but work registered with [`after_commit`]
/// failed afterward.
///
/// The data is committed, so don't run the transaction again. The error's
/// [`source`](std::error::Error::source) is the work's own error.
///
/// ```no_run
/// # fn example(error: laravel::Error) {
/// if error.is::<laravel::db::AfterCommitError>() {
///     tracing::error!("The order committed, but its confirmation email failed");
/// }
/// # }
/// ```
#[derive(Debug, thiserror::Error)]
#[error("database transaction committed, but an after-commit callback failed")]
pub struct AfterCommitError {
    #[source]
    source: Box<dyn std::error::Error + Send + Sync>,
}

/// Runs `callback` once the current transaction commits, or right away when no transaction is open.
///
/// The current transaction is the innermost one whose closure or
/// [`scope`](super::Transaction::scope) this task is running, on any connection. Inside a
/// savepoint, the work waits for the outermost transaction to commit. A rollback, or a failed
/// attempt of [`transaction_with_attempts`](super::transaction_with_attempts), discards the work.
/// Work started with `task::background` never belongs to a transaction, so it runs right away.
///
/// After the commit, the work runs in a task of its own, so it finishes even if the caller stops
/// waiting, and graceful shutdown waits for it. A transaction's work runs in the order it was
/// registered, after the work of the transactions nested in it. If one callback fails or panics,
/// the callbacks after it don't run, and the transaction returns an [`AfterCommitError`].
///
/// The work lives in memory, so it's lost if the process exits before it runs. For work that must
/// not be lost, dispatch a job instead.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// use laravel::db;
///
/// let user_id = 42_i64;
///
/// db::after_commit(move || async move {
///     tracing::info!(user_id, "Order placed");
///
///     Ok(())
/// })
/// .await?;
/// # Ok(()) }
/// ```
///
/// # Errors
///
/// Returns `callback`'s error when the callback runs right away, and returns an error when the
/// current transaction has already rolled back.
pub async fn after_commit<F, Fut>(callback: F) -> Result<()>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    register(current(), callback).await
}

pub async fn register<F, Fut>(frame: Option<Arc<Frame>>, callback: F) -> Result<()>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    if let Some(callback) = defer(frame, callback)? {
        callback().await?;
    }
    Ok(())
}

/// Run synchronous work when `frame` commits, or now if it already has.
pub fn defer_sync(frame: Arc<Frame>, work: impl FnOnce() -> Result<()> + Send + 'static) -> Result<()> {
    match defer(Some(frame), move || std::future::ready(work()))? {
        Some(callback) => callback()
            .now_or_never()
            .unwrap_or_else(|| unreachable!("synchronous work completes on its first poll")),
        None => Ok(()),
    }
}

fn defer<F, Fut>(frame: Option<Arc<Frame>>, callback: F) -> Result<Option<Callback>>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    let context = Context::current().map(Context::without_database_transaction);
    let callback: Callback = Box::new(move || {
        Box::pin(async move {
            match context {
                Some(context) => context.scope(async move { callback().await }).await,
                None => callback().await,
            }
        })
    });
    match frame {
        Some(frame) => frame.register(callback),
        None => Ok(Some(callback)),
    }
}
