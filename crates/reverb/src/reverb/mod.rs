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
use std::time::Duration;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use axum::serve::ListenerExt as _;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

use self::app::App;
use self::channel::{Kind, Node, SocketId};
pub use self::commands::register;
use self::connection::Writers;
use self::frame::PusherError;
use self::metrics::Metrics;
use crate::config::reverb::Reverb;

/// How long connections may take to close once the server stops.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

const TARGET: &str = crate::foundation::telemetry::REVERB_TARGET;

/// How many activity lines may wait to be printed before the server drops new ones.
const LOG_CAPACITY: usize = 1024;

/// State that every request and connection shares.
struct Shared {
    apps: Vec<Arc<App>>,
    /// Becomes `true` when the server stops, which closes every connection.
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
}

/// The server's [`Writers`]. Connections take turns once nearly every CPU is busy writing, which
/// leaves the CPUs that aren't writing to reading connections and publishing.
fn writers() -> Writers {
    let cpus = std::thread::available_parallelism().map_or(4, usize::from);

    Writers::new((cpus / 2).max(2), (cpus * 3 / 4).max(2))
}

impl Shared {
    fn app_by_key(&self, key: &str) -> Option<Arc<App>> {
        self.apps.iter().find(|app| app.settings.key == key).cloned()
    }

    fn app_by_id(&self, id: &str) -> Option<Arc<App>> {
        self.apps.iter().find(|app| app.settings.id == id).cloned()
    }
}

/// Serves `settings`' applications on `listener`, over TLS when `tls` is set, and the server's
/// metrics on `metrics`, until `stop` completes, then closes every connection. With `scaling`, the
/// server shares its events with the other servers of its cluster.
async fn serve(
    listener: TcpListener,
    settings: &Reverb,
    tls: Option<Arc<rustls::ServerConfig>>,
    metrics: Option<TcpListener>,
    scaling: Option<scaling::Redis>,
    log: Log,
    stop: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let address = listener.local_addr()?;
    let log = if metrics.is_some() { log.measured() } else { log };
    let scaling = scaling.map(|redis| {
        let relay = scaling::Relay::new(redis.timeout());
        (redis, relay)
    });
    let relay = scaling.as_ref().map(|(_, (relay, _))| relay.clone());
    let node = Arc::new(Node::new());
    let shared = Arc::new(Shared {
        apps: settings
            .apps
            .iter()
            .map(|app| Arc::new(App::new(app.clone(), Arc::clone(&node), log.clone()).relayed(relay.clone())))
            .collect(),
        shutdown: watch::Sender::new(false),
        writers: Arc::new(writers()),
        log,
        #[cfg(feature = "redis")]
        subscribed: watch::Sender::new(None),
        #[cfg(feature = "redis")]
        node,
    });
    if let Some((redis, (_, queued))) = scaling {
        redis.start(&shared, queued);
    }
    let closing = Arc::clone(&shared);
    let router = router(Arc::clone(&shared), settings);
    let stopped = async move {
        stop.await;
        closing.shutdown.send_replace(true);
    };

    // The metrics are served for as long as the server takes to stop, and never stop it themselves...
    let metrics = async {
        if let (Some(listener), Some(metrics)) = (metrics, &shared.log.metrics) {
            let _ = axum::serve(listener, metrics::router(Arc::clone(metrics))).await;
        }
        std::future::pending::<()>().await;
    };
    let server = async {
        match tls {
            None => {
                // Send each message as soon as it's written, rather than wait to fill a packet...
                let listener = listener.tap_io(|stream| {
                    let _ = stream.set_nodelay(true);
                });
                axum::serve(listener, router).with_graceful_shutdown(stopped).await
            }
            Some(config) => {
                let listener = tls::TlsListener::new(listener, config)?;
                axum::serve(listener, router).with_graceful_shutdown(stopped).await
            }
        }
    };

    tracing::debug!(target: TARGET, %address, "Reverb server started");
    tokio::select! {
        served = server => served?,
        () = metrics => {}
    }

    // Upgraded connections outlive the HTTP server, so wait for them to send their close frames...
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, shared.shutdown.closed()).await;
    tracing::debug!(target: TARGET, "Reverb server stopped");

    Ok(())
}

fn router(shared: Arc<Shared>, settings: &Reverb) -> Router {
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
        .layer(DefaultBodyLimit::max(settings.max_request_size))
        .with_state(shared);

    match settings.path.trim_matches('/') {
        "" => routes,
        path => Router::new().nest(&format!("/{path}"), routes),
    }
}

/// Where the server reports what happens on its connections: to the application's log, to the
/// server's metrics when it serves them, and to the console when `--debug` asks for it.
#[derive(Clone, Default)]
struct Log {
    metrics: Option<Arc<Metrics>>,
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
            metrics: None,
            console: Some(sender),
        };

        (log, receiver)
    }

    /// A log that also counts what happens, for the server to report as metrics.
    fn measured(mut self) -> Self {
        self.metrics = Some(Arc::default());

        self
    }

    fn record(&self, activity: Activity<'_>) {
        if let Some(metrics) = &self.metrics {
            metrics.count(&activity);
        }
        activity.log();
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
        if let Some(metrics) = &self.metrics {
            metrics.received();
        }
        tracing::trace!(target: TARGET, %socket, "Message received");
    }

    /// Records `messages` the server wrote to a connection.
    fn sent(&self, messages: u64) {
        if let Some(metrics) = &self.metrics {
            metrics.sent(messages);
        }
    }
}

/// Why a connection closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reason {
    /// The browser closed the connection, or its socket failed.
    Client,
    /// The server stopped.
    Stopped,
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
    /// The connection missed a presence member who joined or left, so it has to connect again.
    OutOfSync,
}

impl Reason {
    const ALL: [Self; 8] = [
        Self::Client,
        Self::Stopped,
        Self::Terminated,
        Self::Slow,
        Self::RateLimited,
        Self::Pruned,
        Self::WriteTimeout,
        Self::OutOfSync,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Stopped => "stopped",
            Self::Terminated => "terminated",
            Self::Slow => "slow",
            Self::RateLimited => "rate_limited",
            Self::Pruned => "pruned",
            Self::WriteTimeout => "write_timeout",
            Self::OutOfSync => "out_of_sync",
        }
    }

    /// Whether the server closes the connection, rather than finding it gone.
    fn by_server(self) -> bool {
        !matches!(self, Self::Client | Self::WriteTimeout)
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

    /// Writes the activity to the application's log. A line names connections, channels, and
    /// events, and never carries an event's data, a member's details, or a signature.
    fn log(&self) {
        match *self {
            Self::Opened { socket } => tracing::debug!(target: TARGET, %socket, "Connection opened"),
            Self::Closed { socket, reason } => {
                tracing::debug!(target: TARGET, %socket, reason = reason.as_str(), "Connection closed");
            }
            Self::Refused { error: refused } => tracing::debug!(
                target: TARGET,
                code = refused.code(),
                reason = refused.message(),
                "Connection refused"
            ),
            Self::Created { channel, .. } => tracing::debug!(target: TARGET, channel, "Channel created"),
            Self::Removed { channel, .. } => tracing::debug!(target: TARGET, channel, "Channel removed"),
            Self::Subscribed { socket, channel } => {
                tracing::debug!(target: TARGET, %socket, channel, "Connection subscribed");
            }
            Self::Unsubscribed { socket, channel } => {
                tracing::debug!(target: TARGET, %socket, channel, "Connection unsubscribed");
            }
            Self::Whispered {
                socket,
                event,
                channel,
                recipients,
            } => tracing::debug!(target: TARGET, %socket, event, channel, recipients, "Client event sent"),
            Self::Published {
                event,
                channel,
                recipients,
            } => tracing::debug!(target: TARGET, event, channel, recipients, "Event published"),
            Self::Failed { socket, error: failed } => tracing::debug!(
                target: TARGET,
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
