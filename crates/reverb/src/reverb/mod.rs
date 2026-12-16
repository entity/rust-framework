//! A Reverb server for local development, which speaks the Pusher protocol that Laravel Echo
//! and `pusher-js` connect with.
//!
//! The server keeps its connections and channels in memory, in one process. Browsers connect to
//! `/app/{key}`, and applications publish events through the signed HTTP API under
//! `/apps/{id}`, as they do with any Reverb server. Several servers may share their events
//! over Redis, so an event reaches the connections of each of them, and the HTTP API describes
//! the channels and connections of all of them. They then keep their presence members, cached
//! events, and connection counts together in Redis too.

mod api;
mod app;
mod channel;
mod cluster;
mod commands;
mod connection;
mod drain;
mod frame;
mod message;
mod metrics;
mod scaling;
mod shards;
mod state;
#[cfg(test)]
mod tests;
mod tls;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::StatusCode;
use axum::http::header::{CONTENT_LENGTH, UPGRADE};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use axum::routing::{get, post};
use axum::serve::ListenerExt as _;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, timeout_at};

use self::app::App;
use self::channel::{Kind, Node, SocketId};
pub use self::commands::register;
use self::connection::Writers;
use self::drain::Drain;
use self::frame::PusherError;
use self::metrics::Metrics;
use self::scaling::{Finished, Restart};
use crate::config::reverb::Reverb;

const TARGET: &str = crate::foundation::telemetry::REVERB_TARGET;

/// How many activity lines may wait to be printed before the server drops new ones.
const LOG_CAPACITY: usize = 1024;

/// State that every request and connection shares.
struct Shared {
    apps: Vec<Arc<App>>,
    /// Whether the server has been told to stop, from when its health check fails.
    stopping: AtomicBool,
    /// Set once the server begins to stop, which tells each connection when to close. Only
    /// connections subscribe to it, so it's closed once every connection has closed.
    drain: watch::Sender<Option<Drain>>,
    /// Becomes `true` once the server's connections have closed, or have run out of time to,
    /// which stops the server's tasks.
    shutdown: watch::Sender<bool>,
    /// The turns connections take to write while a broadcast reaches many of them.
    writers: Arc<Writers>,
    log: Log,
    /// Whether the server is subscribed to the scaling channel. `None` when scaling is off.
    #[cfg(feature = "redis")]
    subscribed: watch::Sender<Option<bool>>,
    /// The server's number, which marks the messages it publishes for its cluster.
    #[cfg(feature = "redis")]
    node: Arc<Node>,
    /// The request to restart that the server's cluster sent it, if it has.
    #[cfg(feature = "redis")]
    restart: watch::Sender<Option<Restart>>,
}

/// The server's [`Writers`]. Connections take turns once nearly every CPU is busy writing, which
/// leaves the CPUs that aren't writing to reading connections and publishing.
fn writers() -> Writers {
    let cpus = std::thread::available_parallelism().map_or(4, usize::from);

    Writers::new((cpus / 2).max(2), (cpus * 3 / 4).max(2))
}

impl Shared {
    #[cfg_attr(
        not(feature = "redis"),
        expect(unused_variables, reason = "only a server that scales marks its messages")
    )]
    fn new(apps: Vec<Arc<App>>, writers: Writers, log: Log, node: Arc<Node>) -> Self {
        Self {
            apps,
            stopping: AtomicBool::new(false),
            drain: watch::Sender::new(None),
            shutdown: watch::Sender::new(false),
            writers: Arc::new(writers),
            log,
            #[cfg(feature = "redis")]
            subscribed: watch::Sender::new(None),
            #[cfg(feature = "redis")]
            node,
            #[cfg(feature = "redis")]
            restart: watch::Sender::new(None),
        }
    }

    fn app_by_key(&self, key: &str) -> Option<Arc<App>> {
        self.apps.iter().find(|app| app.settings.key == key).cloned()
    }

    fn app_by_id(&self, id: &str) -> Option<Arc<App>> {
        self.apps.iter().find(|app| app.settings.id == id).cloned()
    }

    /// How many connections are open, across the server's applications.
    fn open_connections(&self) -> usize {
        self.apps.iter().map(|app| app.open_connections()).sum()
    }

    /// Asks the server to restart, unless it has been asked already.
    #[cfg(feature = "redis")]
    fn restart(&self, restart: Restart) {
        self.restart.send_if_modified(|asked| {
            let first = asked.is_none();
            if first {
                *asked = Some(restart);
            }

            first
        });
    }

    /// Waits until the server's cluster asks it to restart, which a server that doesn't scale is
    /// never asked.
    async fn restart_asked(&self) -> Restart {
        #[cfg(feature = "redis")]
        if let Ok(asked) = self.restart.subscribe().wait_for(Option::is_some).await
            && let Some(restart) = *asked
        {
            return restart;
        }

        std::future::pending().await
    }

    /// Begins to stop the server: tells each connection when to close, within `window`.
    fn drain(&self, window: Duration) -> Drain {
        let drain = Drain::new(window, self.open_connections());
        self.drain.send_replace(Some(drain.clone()));
        if let Some(metrics) = &self.log.metrics {
            metrics.draining();
        }
        tracing::info!(
            target: TARGET,
            connections = drain.connections(),
            timeout = window.as_secs(),
            "Reverb is stopping, and telling its connections to connect again"
        );

        drain
    }
}

/// What stops the server.
struct Stop<S, R> {
    /// Completes when the server is told to stop.
    signal: S,
    /// Completes when the server is told to restart other than by its cluster, which
    /// [asks](Shared::restart) a server that scales.
    restart: R,
    /// Completes when the server is told to stop once more, by someone who won't wait for its
    /// [delay](Server::delay).
    again: futures_util::future::BoxFuture<'static, ()>,
}

impl<S> Stop<S, std::future::Pending<Restart>> {
    /// A server that only `signal` stops.
    #[cfg_attr(not(test), expect(dead_code, reason = "`reverb:start` also watches the cache"))]
    fn on(signal: S) -> Self {
        Self {
            signal,
            restart: std::future::pending(),
            again: Box::pin(std::future::pending()),
        }
    }
}

impl<S: Future<Output = ()>, R: Future<Output = Restart>> Stop<S, R> {
    /// Waits until the server has to stop. A server that's told to restart first waits for as
    /// long as the request has it wait, unless it's told to stop meanwhile. Returns what
    /// completes when the server is told to stop once more.
    async fn wait(self, shared: &Shared) -> futures_util::future::BoxFuture<'static, ()> {
        let mut signal = std::pin::pin!(self.signal);
        let restart = tokio::select! {
            () = &mut signal => return self.again,
            restart = self.restart => restart,
            restart = shared.restart_asked() => restart,
        };

        let delay = restart.delay();
        if let Some(metrics) = &shared.log.metrics {
            metrics.restarted();
        }
        tracing::info!(
            target: TARGET,
            delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
            "Reverb was told to restart"
        );
        tokio::select! {
            () = &mut signal => {}
            () = tokio::time::sleep(delay) => {}
        }

        self.again
    }
}

/// Serves `settings`' applications on `listener`, over TLS when `tls` is set, and the server's
/// metrics on `metrics`, until `stop` says to stop, then [stops](Server::run) within the
/// settings' shutdown timeout. With `scaling`, the server shares its events with the other servers
/// of its cluster.
async fn serve<S, R>(
    listener: TcpListener,
    settings: &Reverb,
    tls: Option<Arc<rustls::ServerConfig>>,
    metrics: Option<TcpListener>,
    scaling: Option<scaling::Redis>,
    log: Log,
    stop: Stop<S, R>,
) -> std::io::Result<()>
where
    S: Future<Output = ()> + Send + 'static,
    R: Future<Output = Restart> + Send + 'static,
{
    let log = if metrics.is_some() { log.measured() } else { log };

    Server::new(settings, scaling, log, writers())
        .run(listener, tls, metrics, stop)
        .await
}

/// A server that's ready to serve.
struct Server {
    shared: Arc<Shared>,
    router: Router,
    /// The tasks that share the server's events and state with its cluster, when it scales.
    cluster: Option<scaling::Running>,
    /// How long the server may take to stop.
    window: Duration,
    /// How long the server keeps serving once it's told to stop, before it begins to.
    delay: Duration,
}

impl Server {
    fn new(settings: &Reverb, scaling: Option<scaling::Redis>, log: Log, writers: Writers) -> Self {
        let scaling = scaling.map(|redis| {
            let relay = scaling::Relay::new(redis.timeout());
            (redis, relay)
        });
        let relay = scaling.as_ref().map(|(_, (relay, _))| relay.clone());
        let node = Arc::new(Node::new());
        let apps = settings
            .apps
            .iter()
            .map(|app| Arc::new(App::new(app.clone(), Arc::clone(&node), log.clone()).relayed(relay.clone())))
            .collect();
        let shared = Arc::new(Shared::new(apps, writers, log, node));
        let cluster = scaling.map(|(redis, (_, queued))| redis.start(&shared, queued));

        Self {
            router: router(Arc::clone(&shared), settings),
            shared,
            cluster,
            window: *settings.shutdown_timeout,
            delay: *settings.shutdown_delay,
        }
    }

    /// Serves on `listener` until `stop` says to stop. From then on its health check fails, and
    /// after the server's delay it stops within its window:
    ///
    /// 1. The server stops accepting connections and requests, and finishes the requests in
    ///    progress.
    /// 2. It tells its connections to connect again, [one after another](Drain), and waits for
    ///    them to close.
    /// 3. A server that scales gives the browsers a moment to reach another server, publishes
    ///    what it still has queued, and takes itself out of its cluster.
    ///
    /// The metrics are served until the server has stopped.
    async fn run<S, R>(
        self,
        listener: TcpListener,
        tls: Option<Arc<rustls::ServerConfig>>,
        metrics: Option<TcpListener>,
        stop: Stop<S, R>,
    ) -> std::io::Result<()>
    where
        S: Future<Output = ()> + Send + 'static,
        R: Future<Output = Restart> + Send + 'static,
    {
        let Self {
            shared,
            router,
            cluster,
            window,
            delay,
        } = self;
        let address = listener.local_addr()?;
        let (close, closed) = oneshot::channel::<()>();
        let closed = async move {
            let _ = closed.await;
        };

        // The metrics are served for as long as the server takes to stop, and never stop it themselves...
        let metrics = async {
            if let (Some(listener), Some(metrics)) = (metrics, &shared.log.metrics) {
                let _ = axum::serve(listener, metrics::router(Arc::clone(metrics))).await;
            }
            std::future::pending::<()>().await;
        };
        // Once `closed`, the listener closes, and the server finishes the requests in progress...
        let server = async {
            match tls {
                None => {
                    // Send each message as soon as it's written, rather than wait to fill a packet...
                    let listener = listener.tap_io(|stream| {
                        let _ = stream.set_nodelay(true);
                    });
                    axum::serve(listener, router).with_graceful_shutdown(closed).await
                }
                Some(config) => {
                    let listener = tls::TlsListener::new(listener, config)?;
                    axum::serve(listener, router).with_graceful_shutdown(closed).await
                }
            }
        };
        let serving = async {
            let mut server = std::pin::pin!(server);
            let again = tokio::select! {
                served = &mut server => return served,
                again = stop.wait(&shared) => again,
            };
            // The health check fails from now on. A load balancer needs a few checks to notice, so the server...
            // serves as before for as long as it's given to, and refuses nothing a balancer still sends it...
            shared.stopping.store(true, Ordering::Relaxed);
            if !delay.is_zero() {
                tracing::info!(
                    target: TARGET,
                    delay = delay.as_secs(),
                    "Reverb was told to stop, and fails its health check until it does"
                );
                // Whoever tells the server to stop a second time doesn't want to wait for the delay...
                tokio::select! {
                    served = &mut server => return served,
                    () = tokio::time::sleep(delay) => {}
                    () = again => {}
                }
            }

            // A member who connects to another server while this one stops shouldn't leave in between...
            if let Some(cluster) = &cluster {
                cluster.leave();
            }
            let drain = shared.drain(window);
            let _ = close.send(());
            // Upgraded connections outlive the HTTP server, so wait for them to send their close frames...
            let closing = async { tokio::join!(&mut server, shared.drain.closed()).0 };
            let served = timeout_at(drain.closed_by(cluster.is_some()), closing).await;
            let remaining = shared.open_connections();
            let drained = drain.connections().saturating_sub(remaining);
            if cluster.is_some() && drained > 0 {
                let reconnected = (Instant::now() + drain::RECONNECT).min(drain.closed_by(true));
                tokio::time::sleep_until(reconnected).await;
            }
            shared.shutdown.send_replace(true);
            match cluster {
                Some(cluster) => {
                    let Finished { flushed, deregistered } = cluster.finish(&shared, drain.deadline()).await;
                    tracing::info!(
                        target: TARGET,
                        drained,
                        remaining,
                        flushed,
                        deregistered,
                        "Reverb closed its connections and left its cluster"
                    );
                }
                None => tracing::info!(target: TARGET, drained, remaining, "Reverb closed its connections"),
            }

            served.unwrap_or(Ok(()))
        };

        tracing::debug!(target: TARGET, %address, "Reverb server started");
        tokio::select! {
            served = serving => served?,
            () = metrics => {}
        }
        tracing::debug!(target: TARGET, "Reverb server stopped");

        Ok(())
    }
}

fn router(shared: Arc<Shared>, settings: &Reverb) -> Router {
    let log = shared.log.clone();
    let routes = Router::new()
        .route("/app/{key}", get(connection::upgrade))
        .route("/apps/{app}/events", post(api::events))
        .route("/apps/{app}/batch_events", post(api::batch_events))
        .route("/apps/{app}/connections", get(api::connections))
        .route("/apps/{app}/channels", get(api::channels))
        .route("/apps/{app}/channels/{channel}", get(api::channel))
        .route("/apps/{app}/channels/{channel}/users", get(api::channel_users))
        .route(
            "/apps/{app}/users/{user}/terminate_connections",
            post(api::terminate_user),
        )
        .route("/up", get(api::health))
        .with_state(shared);
    let routes = match settings.path.trim_matches('/') {
        "" => routes,
        path => Router::new().nest(&format!("/{path}"), routes),
    };

    routes
        .fallback(async || (StatusCode::NOT_FOUND, "Not found."))
        .method_not_allowed_fallback(async || (StatusCode::METHOD_NOT_ALLOWED, "Method not allowed."))
        .layer(axum::middleware::from_fn_with_state(
            Limit {
                max: settings.max_request_size,
                log,
            },
            limit_request_size,
        ))
}

/// The largest request the server accepts, and where it reports the ones it refuses.
#[derive(Clone)]
struct Limit {
    max: usize,
    log: Log,
}

/// Refuses a request that's larger than `max` bytes with a `413` response, and has the handlers
/// that read a body read no more than what the request's head leaves of `max`.
///
/// The request's line and headers count along with its body, as in PHP Reverb, so the limit
/// covers the request that opens a WebSocket too.
///
/// A browser whose cookies and other headers put its request over the limit can't connect, and
/// keeps trying, so the server reports each request it refuses here: what kind it was and how
/// large, and nothing of what it carried.
async fn limit_request_size(State(limit): State<Limit>, mut request: Request, next: Next) -> Response {
    let declared = request
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|length| length.to_str().ok()?.parse::<usize>().ok())
        .unwrap_or(0);
    let head = head_size(&request);
    match limit.max.checked_sub(head) {
        Some(remaining) if declared <= remaining => {
            DefaultBodyLimit::max(remaining).apply(&mut request);
            next.run(request).await
        }
        _ => {
            let upgrade = request.headers().get(UPGRADE).and_then(|upgrade| upgrade.to_str().ok());
            let kind = match upgrade {
                Some(upgrade) if upgrade.eq_ignore_ascii_case("websocket") => Oversized::WebSocket,
                _ => Oversized::Api,
            };
            limit.log.too_large(kind, Some((head, declared, limit.max)));

            payload_too_large()
        }
    }
}

/// What kind of request the server refused as too large.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Oversized {
    /// A request to open a WebSocket, whose headers alone are over the limit.
    WebSocket,
    /// Any other request, which is the HTTP API's unless it's for no route at all.
    Api,
}

impl Oversized {
    const ALL: [Self; 2] = [Self::WebSocket, Self::Api];

    fn as_str(self) -> &'static str {
        match self {
            Self::WebSocket => "websocket",
            Self::Api => "api",
        }
    }
}

/// How many bytes the request's line and headers took on the wire, give or take the spaces a
/// client may put around a header's value.
fn head_size(request: &Request) -> usize {
    // `GET /path HTTP/1.1`, a line for each header, and the empty line that ends them...
    let target = request.uri().path_and_query().map_or(0, |target| target.as_str().len());
    let line = request.method().as_str().len() + " ".len() + target + " HTTP/1.1\r\n".len();
    let headers: usize = request
        .headers()
        .iter()
        .map(|(name, value)| name.as_str().len() + value.len() + ": \r\n".len())
        .sum();

    line + headers + "\r\n".len()
}

fn payload_too_large() -> Response {
    (StatusCode::PAYLOAD_TOO_LARGE, "Payload too large.").into_response()
}

/// Where the server reports what happens on its connections: to the application's log, to the
/// server's metrics when it serves them, and to the console when `--debug` asks for it.
#[derive(Clone, Default)]
struct Log {
    metrics: Option<Arc<Metrics>>,
    /// The application whose connections and channels the log reports on, which its lines and
    /// metrics name. `None` for what happens before a connection has an application.
    app: Option<Arc<str>>,
    /// The application's counters, when the server serves metrics.
    counters: Option<Arc<metrics::Counters>>,
    console: Option<mpsc::Sender<Line>>,
}

/// An activity as `--debug` prints it.
struct Line {
    text: String,
    failure: bool,
}

impl Log {
    fn new() -> (Self, mpsc::Receiver<Line>) {
        let (sender, receiver) = mpsc::channel(LOG_CAPACITY);
        let log = Self {
            console: Some(sender),
            ..Self::default()
        };

        (log, receiver)
    }

    /// A log that also counts what happens, for the server to report as metrics.
    fn measured(mut self) -> Self {
        self.metrics = Some(Arc::default());

        self
    }

    /// The log of the application with the ID `id`.
    fn of(mut self, id: &str) -> Self {
        self.app = Some(id.into());
        self.counters = self.metrics.as_ref().map(|metrics| metrics.app(id));

        self
    }

    fn record(&self, activity: Activity<'_>) {
        match (&self.counters, &self.metrics) {
            (Some(counters), _) => counters.count(&activity),
            // Only a connection whose key the server doesn't know is refused before it has an application...
            (None, Some(metrics)) if matches!(activity, Activity::Refused { .. }) => metrics.unknown_application(),
            _ => {}
        }
        activity.log(self.app.as_deref());
        if let Some(console) = &self.console {
            let _ = console.try_send(Line {
                text: activity.to_string(),
                failure: activity.is_failure(),
            });
        }
    }

    /// Counts what `count` does on the server's scaling metrics, when the server serves metrics.
    fn scaling(&self, count: impl FnOnce(&metrics::Scaling)) {
        if let Some(metrics) = &self.metrics {
            count(&metrics.scaling);
        }
    }

    /// Records a message from the connection `socket`, without its contents.
    fn received(&self, socket: &SocketId) {
        if let Some(counters) = &self.counters {
            counters.received();
        }
        tracing::trace!(target: TARGET, app = self.app.as_deref(), %socket, "Message received");
    }

    /// Records `messages` the server wrote to a connection.
    fn sent(&self, messages: u64) {
        if let Some(counters) = &self.counters {
            counters.sent(messages);
        }
    }

    /// Records a request the server refused as too large: its `kind`, and in `sizes`, when the
    /// request said how long its body is, the size of its line and headers, of that body, and
    /// the largest request the server accepts. The log says nothing of what the request held.
    /// It's refused before the server looks at which application it's for.
    fn too_large(&self, kind: Oversized, sizes: Option<(usize, usize, usize)>) {
        if let Some(metrics) = &self.metrics {
            metrics.too_large(kind);
        }
        tracing::debug!(
            target: TARGET,
            kind = kind.as_str(),
            head = sizes.map(|(head, _, _)| head),
            body = sizes.map(|(_, body, _)| body),
            limit = sizes.map(|(_, _, limit)| limit),
            "Request refused as too large"
        );
    }
}

/// Why a connection closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reason {
    /// The browser closed the connection, or its socket failed.
    Client,
    /// The server stopped before the connection had closed.
    Stopped,
    /// The server was stopping, and told the connection to connect again.
    Drained,
    /// The application terminated the user's connections.
    Terminated,
    /// The connection wasn't reading its messages, so too many were waiting for it.
    Slow,
    /// The connection went over a rate limit that closes the connections that do.
    RateLimited,
    /// The connection didn't answer the server's ping.
    Pruned,
    /// A write to the connection took too long.
    WriteTimeout,
}

impl Reason {
    const ALL: [Self; 8] = [
        Self::Client,
        Self::Stopped,
        Self::Drained,
        Self::Terminated,
        Self::Slow,
        Self::RateLimited,
        Self::Pruned,
        Self::WriteTimeout,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Stopped => "stopped",
            Self::Drained => "drained",
            Self::Terminated => "terminated",
            Self::Slow => "slow",
            Self::RateLimited => "rate_limited",
            Self::Pruned => "pruned",
            Self::WriteTimeout => "write_timeout",
        }
    }

    /// Whether the server closes the connection, rather than finding it gone.
    fn by_server(self) -> bool {
        !matches!(self, Self::Client | Self::WriteTimeout)
    }

    /// The error whose code closes the connection, for the reasons that have the browser connect
    /// again right away. Pusher clients decide whether and when to connect again from the code
    /// the connection closes with, not from the `pusher:error` message before it, and wait a
    /// second when there's none.
    fn error(self) -> Option<PusherError> {
        match self {
            Self::Drained => Some(PusherError::Stopping),
            Self::Pruned => Some(PusherError::PongNotReceived),
            _ => None,
        }
    }
}

/// Something that happened on the server.
#[derive(Clone, Copy, Debug)]
enum Activity<'a> {
    Opened {
        socket: &'a SocketId,
    },
    Closed {
        socket: &'a SocketId,
        reason: Reason,
    },
    /// The server refused a connection before giving it a socket ID.
    Refused {
        error: PusherError,
    },
    /// A channel got its first subscriber.
    Created {
        channel: &'a str,
        kind: Kind,
    },
    /// A channel lost its last subscriber.
    Removed {
        channel: &'a str,
        kind: Kind,
    },
    Subscribed {
        socket: &'a SocketId,
        channel: &'a str,
    },
    Unsubscribed {
        socket: &'a SocketId,
        channel: &'a str,
    },
    Whispered {
        socket: &'a SocketId,
        event: &'a str,
        channel: &'a str,
        recipients: usize,
    },
    Published {
        event: &'a str,
        channel: &'a str,
        recipients: usize,
    },
    Failed {
        socket: &'a SocketId,
        error: PusherError,
    },
}

impl Activity<'_> {
    fn is_failure(&self) -> bool {
        matches!(self, Self::Refused { .. } | Self::Failed { .. })
    }

    /// Writes the activity to the application's log, with the ID of the Reverb application `app`
    /// it happened on, if it has one. A line names connections, channels, and events, and never
    /// carries an event's data, a member's details, or a signature.
    fn log(&self, app: Option<&str>) {
        match *self {
            Self::Opened { socket } => tracing::debug!(target: TARGET, app, %socket, "Connection opened"),
            Self::Closed { socket, reason } => {
                tracing::debug!(target: TARGET, app, %socket, reason = reason.as_str(), "Connection closed");
            }
            Self::Refused { error: refused } => tracing::debug!(
                target: TARGET,
                app,
                code = refused.code(),
                reason = refused.message(),
                "Connection refused"
            ),
            Self::Created { channel, .. } => tracing::debug!(target: TARGET, app, channel, "Channel created"),
            Self::Removed { channel, .. } => tracing::debug!(target: TARGET, app, channel, "Channel removed"),
            Self::Subscribed { socket, channel } => {
                tracing::debug!(target: TARGET, app, %socket, channel, "Connection subscribed");
            }
            Self::Unsubscribed { socket, channel } => {
                tracing::debug!(target: TARGET, app, %socket, channel, "Connection unsubscribed");
            }
            Self::Whispered {
                socket,
                event,
                channel,
                recipients,
            } => tracing::debug!(target: TARGET, app, %socket, event, channel, recipients, "Client event sent"),
            Self::Published {
                event,
                channel,
                recipients,
            } => tracing::debug!(target: TARGET, app, event, channel, recipients, "Event published"),
            Self::Failed { socket, error: failed } => tracing::debug!(
                target: TARGET,
                app,
                %socket,
                code = failed.code(),
                reason = failed.message(),
                "Connection received an error"
            ),
        }
    }
}

impl std::fmt::Display for Activity<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let connections = |count: usize| match count {
            1 => "1 connection".to_owned(),
            count => format!("{count} connections"),
        };

        match self {
            Self::Opened { socket } => write!(f, "Connection `{socket}` opened."),
            Self::Closed { socket, .. } => write!(f, "Connection `{socket}` closed."),
            Self::Refused { error } => write!(f, "Connection refused with error {}: {}", error.code(), error.message()),
            Self::Created { channel, .. } => write!(f, "Channel `{channel}` created."),
            Self::Removed { channel, .. } => write!(f, "Channel `{channel}` removed."),
            Self::Subscribed { socket, channel } => write!(f, "Connection `{socket}` subscribed to `{channel}`."),
            Self::Unsubscribed { socket, channel } => {
                write!(f, "Connection `{socket}` unsubscribed from `{channel}`.")
            }
            Self::Whispered {
                socket,
                event,
                channel,
                recipients,
            } => write!(
                f,
                "Connection `{socket}` sent `{event}` on `{channel}` to {}.",
                connections(*recipients)
            ),
            Self::Published {
                event,
                channel,
                recipients,
            } => write!(
                f,
                "Event `{event}` published on `{channel}` to {}.",
                connections(*recipients)
            ),
            Self::Failed { socket, error } => write!(
                f,
                "Connection `{socket}` received error {}: {}",
                error.code(),
                error.message()
            ),
        }
    }
}
