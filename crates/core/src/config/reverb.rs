//! The `reverb` configuration section, which holds the address the `reverb:start` server listens on
//! and the applications it accepts connections for.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use super::{Env, Section};
use crate::time::ExactDuration;

/// The Reverb server that `reverb:start` runs: the address it listens on and the applications it
/// serves.
///
/// [`Reverb::from_env`] reads one application from the same `REVERB_APP_ID`, `REVERB_APP_KEY`,
/// and `REVERB_APP_SECRET` variables that the `reverb` [broadcast connection](super::broadcasting)
/// publishes with, so the two agree without more configuration. The server listens on
/// `REVERB_SERVER_HOST` and `REVERB_SERVER_PORT`, which are separate from `REVERB_HOST` and
/// `REVERB_PORT`, the address the application and browsers connect to.
#[derive(Clone, Debug, Section)]
pub struct Reverb {
    /// The address to listen on, read from `REVERB_SERVER_HOST`.
    #[env("REVERB_SERVER_HOST", default = "0.0.0.0")]
    pub host: String,
    /// The port to listen on, read from `REVERB_SERVER_PORT`.
    #[env("REVERB_SERVER_PORT", default = 8080)]
    pub port: u16,
    /// A path that prefixes every route, such as `/reverb`, read from `REVERB_SERVER_PATH`. The
    /// default is no prefix.
    #[env("REVERB_SERVER_PATH")]
    pub path: String,
    /// The largest HTTP request body the server accepts, in bytes, read from
    /// `REVERB_MAX_REQUEST_SIZE`. A larger request fails with a `413` response.
    #[env("REVERB_MAX_REQUEST_SIZE", default = 10_000)]
    pub max_request_size: usize,
    /// How long the server may take to stop once it's told to, read from
    /// `REVERB_SERVER_SHUTDOWN_TIMEOUT` in seconds. The default is 4 seconds. In that time the
    /// server tells its connections to connect again elsewhere, a few at a time, and a server that
    /// [scales](Scaling) publishes what it still has queued and leaves its cluster. Keep it under
    /// the time your platform gives a process to stop, such as Fly.io's 5-second `kill_timeout` or
    /// Kubernetes' 30-second grace period. `0` closes every connection at once.
    #[env("REVERB_SERVER_SHUTDOWN_TIMEOUT", seconds, default = 4)]
    pub shutdown_timeout: ExactDuration,
    /// The certificate to serve `wss://` and `https://` with, read from `REVERB_SERVER_TLS_CERT`
    /// and `REVERB_SERVER_TLS_KEY`. `None`, the default, serves plain `ws://` and `http://`.
    #[env(with = tls_from_env)]
    pub tls: Option<Tls>,
    /// The address to report the server's metrics on, read from `REVERB_METRICS_ENABLED`,
    /// `REVERB_METRICS_HOST`, and `REVERB_METRICS_PORT`. `None`, the default, reports no metrics.
    #[env(with = metrics_from_env)]
    pub metrics: Option<Metrics>,
    /// How the server shares events with the other servers of a cluster, read from
    /// `REVERB_SCALING_ENABLED`, `REVERB_SCALING_CONNECTION`, and `REVERB_SCALING_CHANNEL`. `None`,
    /// the default, runs one server on its own.
    #[env(with = scaling_from_env)]
    pub scaling: Option<Scaling>,
    /// The applications the server accepts connections and events for. `from_env` reads one
    /// application when `REVERB_APP_ID` is set, and none otherwise.
    #[env(with = apps_from_env)]
    pub apps: Vec<App>,
}

fn tls_from_env(env: &Env) -> Option<Tls> {
    Some(Tls {
        certificate: env.get("REVERB_SERVER_TLS_CERT")?,
        key: env.get("REVERB_SERVER_TLS_KEY"),
    })
}

/// The certificate the Reverb server proves its identity with. A relative path resolves against
/// the application's [base path](super::app::App::base_path).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tls {
    /// The PEM file holding the certificate, followed by any intermediate certificates.
    pub certificate: PathBuf,
    /// The PEM file holding the certificate's private key. `None` reads the key from the
    /// certificate's file.
    pub key: Option<PathBuf>,
}

fn metrics_from_env(env: &Env) -> Option<Metrics> {
    env.get::<bool>("REVERB_METRICS_ENABLED")
        .unwrap_or(false)
        .then(|| Metrics {
            host: env.get("REVERB_METRICS_HOST").unwrap_or_else(|| "127.0.0.1".into()),
            port: env.get("REVERB_METRICS_PORT").unwrap_or(9464),
        })
}

/// The address the Reverb server reports its metrics on, at `/metrics`. It's separate from the
/// address browsers connect to, so the metrics stay private while the server is public.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metrics {
    /// The address to listen on, read from `REVERB_METRICS_HOST`. The default is `127.0.0.1`.
    pub host: String,
    /// The port to listen on, read from `REVERB_METRICS_PORT`. The default is 9464.
    pub port: u16,
}

fn scaling_from_env(env: &Env) -> Option<Scaling> {
    env.get::<bool>("REVERB_SCALING_ENABLED")
        .unwrap_or(false)
        .then(|| Scaling {
            connection: env.get("REVERB_SCALING_CONNECTION").unwrap_or_else(|| "default".into()),
            channel: env.get("REVERB_SCALING_CHANNEL").unwrap_or_else(|| "reverb".into()),
            timeout: env
                .get::<super::__Seconds>("REVERB_SCALING_TIMEOUT")
                .map_or_else(|| Duration::from_secs(2).into(), |seconds| seconds.0.into()),
        })
}

/// How the Reverb servers of a cluster share events: each server publishes its events on one Redis
/// channel, and delivers the events it receives there to its own connections. The servers also
/// keep their presence members, the latest event of each cache channel, and their connection
/// counts in Redis. Scaling needs the `redis` feature.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scaling {
    /// The name of the [Redis connection](super::redis) to publish and subscribe on, read from
    /// `REVERB_SCALING_CONNECTION`. The default is `default`. A cluster connection can't subscribe,
    /// so it can't be used.
    pub connection: String,
    /// The Redis channel the servers share, read from `REVERB_SCALING_CHANNEL`. The default is
    /// `reverb`. Servers that share a channel must serve the same applications. The keys the
    /// servers keep in Redis start with this name.
    pub channel: String,
    /// How long a server waits for the others to answer what the HTTP API asks about the cluster's
    /// channels and connections, read from `REVERB_SCALING_TIMEOUT` in seconds. The default is 2
    /// seconds. The API then reports what the servers that answered know.
    pub timeout: ExactDuration,
}

fn apps_from_env(env: &Env) -> Option<Vec<App>> {
    env.get::<String>("REVERB_APP_ID")
        .is_some()
        .then(|| vec![App::from_env(env)])
}

/// An application that connects to the Reverb server: its credentials and the limits on its
/// connections.
///
/// The `Debug` output never includes the secret.
#[derive(Clone)]
#[non_exhaustive]
pub struct App {
    /// The ID the application publishes events with.
    pub id: String,
    /// The key browsers connect with.
    pub key: String,
    /// The secret that signs published events and channel authorizations.
    pub secret: String,
    /// The hosts browsers may connect from, matched against the host of each connection's
    /// `Origin` header. `*` matches any part of a host, as in `*.example.com`, and `["*"]`, the
    /// default, allows every origin.
    pub allowed_origins: Vec<String>,
    /// How long a connection may stay silent before the server pings it. A connection that stays
    /// silent for as long again after the ping is closed. The default is 60 seconds.
    pub ping_interval: ExactDuration,
    /// How long browsers wait without hearing from the server before they ping it. The default
    /// is 30 seconds.
    pub activity_timeout: ExactDuration,
    /// The largest message a browser may send, in bytes. The default is 10,000.
    pub max_message_size: usize,
    /// How many connections the application may hold open at once. `None`, the default, sets no
    /// limit. Servers that [scale](Scaling) count the connections of all of them, as each last
    /// reported them.
    pub max_connections: Option<usize>,
    /// How many channels one connection may subscribe to. The default is 1,000.
    pub max_channels_per_connection: usize,
    /// Which browsers may send client events, such as whispers.
    pub client_events: ClientEvents,
    /// How many messages each connection may send, if limited. The default is no limit.
    pub rate_limit: Option<RateLimit>,
}

impl App {
    /// Returns an application with the given credentials and the default limits.
    ///
    /// ```
    /// use laravel::config::reverb::{App, ClientEvents};
    ///
    /// let mut app = App::new("my-app", "my-key", "my-secret");
    /// app.client_events = ClientEvents::None;
    /// ```
    pub fn new(id: impl Into<String>, key: impl Into<String>, secret: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            key: key.into(),
            secret: secret.into(),
            allowed_origins: vec!["*".into()],
            ping_interval: Duration::from_secs(60).into(),
            activity_timeout: Duration::from_secs(30).into(),
            max_message_size: 10_000,
            max_connections: None,
            max_channels_per_connection: 1000,
            client_events: ClientEvents::Members,
            rate_limit: None,
        }
    }

    /// Reads the application from the environment:
    ///
    /// | Variable | Field | Default |
    /// | --- | --- | --- |
    /// | `REVERB_APP_ID`, `REVERB_APP_KEY`, `REVERB_APP_SECRET` | `id`, `key`, `secret` | Empty |
    /// | `REVERB_APP_ALLOWED_ORIGINS` | `allowed_origins`, separated by commas | `*` |
    /// | `REVERB_APP_PING_INTERVAL` | `ping_interval`, in seconds | `60` |
    /// | `REVERB_APP_ACTIVITY_TIMEOUT` | `activity_timeout`, in seconds | `30` |
    /// | `REVERB_APP_MAX_MESSAGE_SIZE` | `max_message_size` | `10000` |
    /// | `REVERB_APP_MAX_CONNECTIONS` | `max_connections` | No limit |
    /// | `REVERB_APP_MAX_CHANNELS_PER_CONNECTION` | `max_channels_per_connection` | `1000` |
    /// | `REVERB_APP_ACCEPT_CLIENT_EVENTS_FROM` | `client_events`: `all`, `members`, or `none` | `members` |
    /// | `REVERB_APP_RATE_LIMITING_ENABLED` | Whether `rate_limit` is set | `false` |
    /// | `REVERB_APP_RATE_LIMIT_MAX_ATTEMPTS` | `rate_limit.max_attempts` | `60` |
    /// | `REVERB_APP_RATE_LIMIT_DECAY_SECONDS` | `rate_limit.decay`, in seconds | `60` |
    /// | `REVERB_APP_RATE_LIMIT_TERMINATE` | `rate_limit.terminate` | `false` |
    pub fn from_env(env: &Env) -> Self {
        let defaults = Self::new(
            env.get::<String>("REVERB_APP_ID").unwrap_or_default(),
            env.get::<String>("REVERB_APP_KEY").unwrap_or_default(),
            env.get::<String>("REVERB_APP_SECRET").unwrap_or_default(),
        );
        let seconds = |key: &str| env.get::<super::__Seconds>(key).map(|seconds| seconds.0.into());
        let rate_limit = env
            .get::<bool>("REVERB_APP_RATE_LIMITING_ENABLED")
            .unwrap_or(false)
            .then(|| RateLimit {
                max_attempts: env.get("REVERB_APP_RATE_LIMIT_MAX_ATTEMPTS").unwrap_or(60),
                decay: seconds("REVERB_APP_RATE_LIMIT_DECAY_SECONDS").unwrap_or_else(|| Duration::from_secs(60).into()),
                terminate: env.get("REVERB_APP_RATE_LIMIT_TERMINATE").unwrap_or(false),
            });

        Self {
            allowed_origins: env
                .get::<String>("REVERB_APP_ALLOWED_ORIGINS")
                .map_or(defaults.allowed_origins, |origins| super::__split(&origins, ",")),
            ping_interval: seconds("REVERB_APP_PING_INTERVAL").unwrap_or(defaults.ping_interval),
            activity_timeout: seconds("REVERB_APP_ACTIVITY_TIMEOUT").unwrap_or(defaults.activity_timeout),
            max_message_size: env
                .get("REVERB_APP_MAX_MESSAGE_SIZE")
                .unwrap_or(defaults.max_message_size),
            max_connections: env.get("REVERB_APP_MAX_CONNECTIONS"),
            max_channels_per_connection: env
                .get("REVERB_APP_MAX_CHANNELS_PER_CONNECTION")
                .unwrap_or(defaults.max_channels_per_connection),
            client_events: env
                .get("REVERB_APP_ACCEPT_CLIENT_EVENTS_FROM")
                .unwrap_or(defaults.client_events),
            rate_limit,
            ..defaults
        }
    }
}

impl fmt::Debug for App {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("App")
            .field("id", &self.id)
            .field("key", &self.key)
            .field("secret", &"[redacted]")
            .field("allowed_origins", &self.allowed_origins)
            .field("ping_interval", &self.ping_interval)
            .field("activity_timeout", &self.activity_timeout)
            .field("max_message_size", &self.max_message_size)
            .field("max_connections", &self.max_connections)
            .field("max_channels_per_connection", &self.max_channels_per_connection)
            .field("client_events", &self.client_events)
            .field("rate_limit", &self.rate_limit)
            .finish()
    }
}

/// Which browsers may send client events, the `client-` events that Echo's `whisper` sends to the
/// other subscribers of a channel.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClientEvents {
    /// Any connection, even one that isn't subscribed to the channel.
    All,
    /// Connections subscribed to the channel. The server adds the sender's presence `user_id` to
    /// the event, when it has one.
    #[default]
    Members,
    /// No connection. The server answers each client event with an error.
    None,
}

impl FromStr for ClientEvents {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "all" => Ok(Self::All),
            "members" => Ok(Self::Members),
            "none" => Ok(Self::None),
            _ => Err("expected `all`, `members`, or `none`".into()),
        }
    }
}

/// How many messages a connection may send in each window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RateLimit {
    /// How many messages a connection may send in one window.
    pub max_attempts: u32,
    /// How long each window lasts, starting from the window's first message.
    pub decay: ExactDuration,
    /// Whether to close a connection that goes over the limit, instead of answering each extra
    /// message with an error.
    pub terminate: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_server_and_one_application_from_the_environment() {
        let env = Env::from_iter([
            ("REVERB_SERVER_HOST", "127.0.0.1"),
            ("REVERB_SERVER_PORT", "9090"),
            ("REVERB_SERVER_PATH", "/ws"),
            ("REVERB_SERVER_SHUTDOWN_TIMEOUT", "25"),
            ("REVERB_APP_ID", "app-1"),
            ("REVERB_APP_KEY", "key"),
            ("REVERB_APP_SECRET", "secret"),
            ("REVERB_APP_ALLOWED_ORIGINS", "localhost, *.test"),
            ("REVERB_APP_PING_INTERVAL", "15"),
            ("REVERB_APP_MAX_CONNECTIONS", "100"),
            ("REVERB_APP_ACCEPT_CLIENT_EVENTS_FROM", "all"),
            ("REVERB_APP_RATE_LIMITING_ENABLED", "true"),
            ("REVERB_APP_RATE_LIMIT_MAX_ATTEMPTS", "5"),
        ]);
        let reverb = Reverb::from_env(&env);
        let app = &reverb.apps[0];

        assert!(env.validate().is_ok());
        assert_eq!(
            (reverb.host.as_str(), reverb.port, reverb.path.as_str()),
            ("127.0.0.1", 9090, "/ws")
        );
        assert_eq!(*reverb.shutdown_timeout, Duration::from_secs(25));
        assert_eq!(*Reverb::default().shutdown_timeout, Duration::from_secs(4));
        assert_eq!(
            (app.id.as_str(), app.key.as_str(), app.secret.as_str()),
            ("app-1", "key", "secret")
        );
        assert_eq!(app.allowed_origins, ["localhost", "*.test"]);
        assert_eq!(*app.ping_interval, Duration::from_secs(15));
        assert_eq!(*app.activity_timeout, Duration::from_secs(30));
        assert_eq!(app.max_connections, Some(100));
        assert_eq!(app.client_events, ClientEvents::All);
        assert_eq!(
            app.rate_limit,
            Some(RateLimit {
                max_attempts: 5,
                decay: Duration::from_secs(60).into(),
                terminate: false
            })
        );
    }

    #[test]
    fn reads_the_certificate_and_its_key_from_the_environment() {
        assert_eq!(
            Reverb::from_env(&Env::from_iter([("REVERB_SERVER_TLS_KEY", "key.pem")])).tls,
            None
        );
        assert_eq!(
            Reverb::from_env(&Env::from_iter([("REVERB_SERVER_TLS_CERT", "localhost.pem")])).tls,
            Some(Tls {
                certificate: "localhost.pem".into(),
                key: None,
            })
        );
        assert_eq!(
            Reverb::from_env(&Env::from_iter([
                ("REVERB_SERVER_TLS_CERT", "certs/localhost.pem"),
                ("REVERB_SERVER_TLS_KEY", "certs/localhost-key.pem"),
            ]))
            .tls,
            Some(Tls {
                certificate: "certs/localhost.pem".into(),
                key: Some("certs/localhost-key.pem".into()),
            })
        );
    }

    #[test]
    fn reads_the_metrics_address_from_the_environment_when_enabled() {
        assert_eq!(
            Reverb::from_env(&Env::from_iter([("REVERB_METRICS_PORT", "9000")])).metrics,
            None
        );
        assert_eq!(
            Reverb::from_env(&Env::from_iter([("REVERB_METRICS_ENABLED", "true")])).metrics,
            Some(Metrics {
                host: "127.0.0.1".into(),
                port: 9464,
            })
        );
        assert_eq!(
            Reverb::from_env(&Env::from_iter([
                ("REVERB_METRICS_ENABLED", "true"),
                ("REVERB_METRICS_HOST", "0.0.0.0"),
                ("REVERB_METRICS_PORT", "9000"),
            ]))
            .metrics,
            Some(Metrics {
                host: "0.0.0.0".into(),
                port: 9000,
            })
        );
    }

    #[test]
    fn reads_scaling_from_the_environment_when_enabled() {
        assert_eq!(
            Reverb::from_env(&Env::from_iter([("REVERB_SCALING_CHANNEL", "realtime")])).scaling,
            None
        );
        assert_eq!(
            Reverb::from_env(&Env::from_iter([("REVERB_SCALING_ENABLED", "true")])).scaling,
            Some(Scaling {
                connection: "default".into(),
                channel: "reverb".into(),
                timeout: Duration::from_secs(2).into(),
            })
        );
        assert_eq!(
            Reverb::from_env(&Env::from_iter([
                ("REVERB_SCALING_ENABLED", "true"),
                ("REVERB_SCALING_CONNECTION", "realtime"),
                ("REVERB_SCALING_CHANNEL", "reverb:production"),
                ("REVERB_SCALING_TIMEOUT", "5"),
            ]))
            .scaling,
            Some(Scaling {
                connection: "realtime".into(),
                channel: "reverb:production".into(),
                timeout: Duration::from_secs(5).into(),
            })
        );
    }

    #[test]
    fn reads_no_application_without_an_id_and_reports_invalid_values() {
        let env = Env::from_iter([("REVERB_APP_KEY", "key")]);
        assert!(Reverb::from_env(&env).apps.is_empty());

        let env = Env::from_iter([
            ("REVERB_APP_ID", "app"),
            ("REVERB_APP_ACCEPT_CLIENT_EVENTS_FROM", "everyone"),
        ]);
        assert_eq!(Reverb::from_env(&env).apps[0].client_events, ClientEvents::Members);
        assert!(env.validate().is_err());
    }

    #[test]
    fn debug_redacts_the_secret() {
        let debug = format!("{:?}", App::new("app", "key", "unique-secret"));

        assert!(!debug.contains("unique-secret"));
    }
}
