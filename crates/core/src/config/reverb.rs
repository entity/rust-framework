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
/// publishes with, so the two agree without more configuration. A configuration file adds more
/// applications to [`apps`](Self::apps), each read with [`App::from_env_prefixed`] or built with
/// [`App::new`]. The server listens on `REVERB_SERVER_HOST` and `REVERB_SERVER_PORT`, which are
/// separate from `REVERB_HOST` and `REVERB_PORT`, the address the application and browsers
/// connect to.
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
    /// The hostname browsers reach the server by, read from `REVERB_HOST`, which the `reverb`
    /// [broadcast connection](super::broadcasting) also reads. `reverb:start` shows it, and warns
    /// when the server's [certificate](Tls) doesn't cover it. `None`, the default, names none.
    #[env("REVERB_HOST")]
    pub hostname: Option<String>,
    /// The largest HTTP request the server accepts, in bytes, read from `REVERB_MAX_REQUEST_SIZE`.
    /// The request's line, headers, and body all count, for the HTTP API and for the request that
    /// opens a WebSocket. A larger request fails with a `413` response.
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
    /// How long the server keeps serving after it's told to stop, before it begins to, read from
    /// `REVERB_SERVER_SHUTDOWN_DELAY` in seconds. The default is no delay. Meanwhile `GET /up`
    /// answers `503`, so a load balancer that checks it sends the server no more connections or
    /// requests by the time the server refuses them. The delay comes before the
    /// [shutdown timeout](Self::shutdown_timeout), so your platform has to give a process the
    /// two together to stop.
    #[env("REVERB_SERVER_SHUTDOWN_DELAY", seconds, default = 0)]
    pub shutdown_delay: ExactDuration,
    /// The certificate to serve `wss://` and `https://` with, read from `REVERB_SERVER_TLS_CERT`,
    /// `REVERB_SERVER_TLS_KEY`, `REVERB_SERVER_TLS_MIN_VERSION`, and `REVERB_SERVER_TLS_CLIENT_CA`.
    /// `None`, the default, serves plain `ws://` and `http://`.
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
    /// The applications the server accepts connections and events for, each with an ID and a key
    /// of its own. `from_env` reads one application when `REVERB_APP_ID` is set, and none
    /// otherwise.
    #[env(with = apps_from_env)]
    pub apps: Vec<App>,
}

fn tls_from_env(env: &Env) -> Option<Tls> {
    Some(Tls {
        certificate: env.get("REVERB_SERVER_TLS_CERT")?,
        key: env.get("REVERB_SERVER_TLS_KEY"),
        min_version: env.get("REVERB_SERVER_TLS_MIN_VERSION").unwrap_or_default(),
        client_ca: env.get("REVERB_SERVER_TLS_CLIENT_CA"),
    })
}

/// The certificate the Reverb server proves its identity with. A relative path resolves against
/// the application's [base path](super::app::App::base_path).
///
/// Build one with [`Tls::new`] and set the fields you need, since later releases may add more.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Tls {
    /// The PEM file holding the certificate, followed by any intermediate certificates.
    pub certificate: PathBuf,
    /// The PEM file holding the certificate's private key. `None` reads the key from the
    /// certificate's file.
    pub key: Option<PathBuf>,
    /// The oldest TLS version the server accepts, read from `REVERB_SERVER_TLS_MIN_VERSION`. The
    /// default is TLS 1.2.
    pub min_version: TlsVersion,
    /// A PEM file of certificate authorities, read from `REVERB_SERVER_TLS_CLIENT_CA`. When set,
    /// the server only accepts connections that present a certificate one of them signed. `None`,
    /// the default, asks connections for no certificate.
    pub client_ca: Option<PathBuf>,
}

impl Tls {
    /// Returns the settings that serve `certificate`, whose file also holds its private key,
    /// to any connection over TLS 1.2 or later.
    pub fn new(certificate: impl Into<PathBuf>) -> Self {
        Self {
            certificate: certificate.into(),
            key: None,
            min_version: TlsVersion::default(),
            client_ca: None,
        }
    }
}

/// A version of TLS the Reverb server can require of its connections.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TlsVersion {
    /// TLS 1.2, written `1.2`.
    #[default]
    V1_2,
    /// TLS 1.3, written `1.3`.
    V1_3,
}

impl FromStr for TlsVersion {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "1.2" => Ok(Self::V1_2),
            "1.3" => Ok(Self::V1_3),
            _ => Err("expected `1.2` or `1.3`".into()),
        }
    }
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
    /// Whether browsers may send client events on public channels, which anyone may subscribe to
    /// without the application's approval. `false`, the default, answers them with an error, as
    /// Pusher does. PHP Reverb relays them.
    pub public_client_events: bool,
    /// How many members of a presence channel the server lists for a new subscriber. A larger
    /// channel still accepts subscribers, tells them of the members who join and leave, and
    /// reports how many members it has. `None`, the default, lists every member on a server that
    /// runs on its own, and 10,000 members on servers that [scale](Scaling).
    pub max_listed_members: Option<usize>,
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
            public_client_events: false,
            max_listed_members: None,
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
    /// | `REVERB_APP_MAX_LISTED_MEMBERS` | `max_listed_members` | Unset |
    /// | `REVERB_APP_ACCEPT_CLIENT_EVENTS_FROM` | `client_events`: `all`, `members`, or `none` | `members` |
    /// | `REVERB_APP_PUBLIC_CLIENT_EVENTS` | `public_client_events` | `false` |
    /// | `REVERB_APP_RATE_LIMITING_ENABLED` | Whether `rate_limit` is set | `false` |
    /// | `REVERB_APP_RATE_LIMIT_MAX_ATTEMPTS` | `rate_limit.max_attempts` | `60` |
    /// | `REVERB_APP_RATE_LIMIT_DECAY_SECONDS` | `rate_limit.decay`, in seconds | `60` |
    /// | `REVERB_APP_RATE_LIMIT_TERMINATE` | `rate_limit.terminate` | `false` |
    pub fn from_env(env: &Env) -> Self {
        Self::from_env_prefixed(env, "REVERB_APP")
    }

    /// Reads another application from the variables [`from_env`](Self::from_env) reads, with
    /// `prefix` in place of `REVERB_APP`. A server that serves several applications reads each
    /// of them this way, in a `reverb` configuration file:
    ///
    /// ```
    /// use laravel::config::Env;
    /// use laravel::config::reverb::App;
    ///
    /// let env = Env::from_iter([
    ///     ("ADMIN_REVERB_APP_ID", "admin"),
    ///     ("ADMIN_REVERB_APP_KEY", "admin-key"),
    ///     ("ADMIN_REVERB_APP_SECRET", "admin-secret"),
    ///     ("ADMIN_REVERB_APP_MAX_CONNECTIONS", "100"),
    /// ]);
    /// let admin = App::from_env_prefixed(&env, "ADMIN_REVERB_APP");
    ///
    /// assert_eq!(admin.id, "admin");
    /// assert_eq!(admin.max_connections, Some(100));
    /// ```
    pub fn from_env_prefixed(env: &Env, prefix: &str) -> Self {
        let key = |name: &str| format!("{prefix}_{name}");
        let defaults = Self::new(
            env.get::<String>(&key("ID")).unwrap_or_default(),
            env.get::<String>(&key("KEY")).unwrap_or_default(),
            env.get::<String>(&key("SECRET")).unwrap_or_default(),
        );
        let seconds = |name: &str| env.get::<super::__Seconds>(&key(name)).map(|seconds| seconds.0.into());
        let rate_limit = env
            .get::<bool>(&key("RATE_LIMITING_ENABLED"))
            .unwrap_or(false)
            .then(|| RateLimit {
                max_attempts: env.get(&key("RATE_LIMIT_MAX_ATTEMPTS")).unwrap_or(60),
                decay: seconds("RATE_LIMIT_DECAY_SECONDS").unwrap_or_else(|| Duration::from_secs(60).into()),
                terminate: env.get(&key("RATE_LIMIT_TERMINATE")).unwrap_or(false),
            });

        Self {
            allowed_origins: env
                .get::<String>(&key("ALLOWED_ORIGINS"))
                .map_or(defaults.allowed_origins, |origins| super::__split(&origins, ",")),
            ping_interval: seconds("PING_INTERVAL").unwrap_or(defaults.ping_interval),
            activity_timeout: seconds("ACTIVITY_TIMEOUT").unwrap_or(defaults.activity_timeout),
            max_message_size: env.get(&key("MAX_MESSAGE_SIZE")).unwrap_or(defaults.max_message_size),
            max_connections: env.get(&key("MAX_CONNECTIONS")),
            max_channels_per_connection: env
                .get(&key("MAX_CHANNELS_PER_CONNECTION"))
                .unwrap_or(defaults.max_channels_per_connection),
            max_listed_members: env.get(&key("MAX_LISTED_MEMBERS")),
            client_events: env
                .get(&key("ACCEPT_CLIENT_EVENTS_FROM"))
                .unwrap_or(defaults.client_events),
            public_client_events: env
                .get(&key("PUBLIC_CLIENT_EVENTS"))
                .unwrap_or(defaults.public_client_events),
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
            .field("public_client_events", &self.public_client_events)
            .field("max_listed_members", &self.max_listed_members)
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
        assert_eq!(*Reverb::default().shutdown_delay, Duration::ZERO);
        let delayed = Reverb::from_env(&Env::from_iter([("REVERB_SERVER_SHUTDOWN_DELAY", "15")]));
        assert_eq!(*delayed.shutdown_delay, Duration::from_secs(15));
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
            Some(Tls::new("localhost.pem"))
        );
        assert_eq!(
            Reverb::from_env(&Env::from_iter([
                ("REVERB_SERVER_TLS_CERT", "certs/localhost.pem"),
                ("REVERB_SERVER_TLS_KEY", "certs/localhost-key.pem"),
                ("REVERB_SERVER_TLS_MIN_VERSION", "1.3"),
                ("REVERB_SERVER_TLS_CLIENT_CA", "certs/clients.pem"),
            ]))
            .tls,
            Some(Tls {
                certificate: "certs/localhost.pem".into(),
                key: Some("certs/localhost-key.pem".into()),
                min_version: TlsVersion::V1_3,
                client_ca: Some("certs/clients.pem".into()),
            })
        );

        let env = Env::from_iter([
            ("REVERB_SERVER_TLS_CERT", "localhost.pem"),
            ("REVERB_SERVER_TLS_MIN_VERSION", "1.1"),
        ]);
        assert_eq!(Reverb::from_env(&env).tls, Some(Tls::new("localhost.pem")));
        assert!(env.validate().is_err());
    }

    #[test]
    fn reads_another_application_from_variables_with_its_own_prefix() {
        let env = Env::from_iter([
            ("REVERB_HOST", "ws.example.com"),
            ("REVERB_APP_ID", "app-1"),
            ("REVERB_APP_MAX_CONNECTIONS", "100"),
            ("ADMIN_REVERB_APP_ID", "admin"),
            ("ADMIN_REVERB_APP_KEY", "admin-key"),
            ("ADMIN_REVERB_APP_SECRET", "admin-secret"),
            ("ADMIN_REVERB_APP_ALLOWED_ORIGINS", "admin.example.com"),
            ("ADMIN_REVERB_APP_ACTIVITY_TIMEOUT", "10"),
            ("ADMIN_REVERB_APP_MAX_LISTED_MEMBERS", "100"),
            ("ADMIN_REVERB_APP_ACCEPT_CLIENT_EVENTS_FROM", "none"),
            ("ADMIN_REVERB_APP_PUBLIC_CLIENT_EVENTS", "true"),
            ("ADMIN_REVERB_APP_RATE_LIMITING_ENABLED", "true"),
            ("ADMIN_REVERB_APP_RATE_LIMIT_DECAY_SECONDS", "5"),
            ("ADMIN_REVERB_APP_RATE_LIMIT_TERMINATE", "true"),
        ]);
        let mut reverb = Reverb::from_env(&env);
        reverb.apps.push(App::from_env_prefixed(&env, "ADMIN_REVERB_APP"));
        let [app, admin] = reverb.apps.as_slice() else {
            panic!("two applications");
        };

        assert!(env.validate().is_ok());
        assert_eq!(reverb.hostname.as_deref(), Some("ws.example.com"));
        assert_eq!(Reverb::default().hostname, None);
        assert_eq!(
            (app.max_connections, app.max_listed_members, app.public_client_events),
            (Some(100), None, false)
        );
        assert!(app.rate_limit.is_none());
        assert_eq!(
            (admin.id.as_str(), admin.key.as_str(), admin.secret.as_str()),
            ("admin", "admin-key", "admin-secret")
        );
        assert_eq!(admin.allowed_origins, ["admin.example.com"]);
        assert_eq!(*admin.activity_timeout, Duration::from_secs(10));
        assert_eq!(
            (
                admin.max_connections,
                admin.max_listed_members,
                admin.public_client_events
            ),
            (None, Some(100), true)
        );
        assert_eq!(admin.client_events, ClientEvents::None);
        assert_eq!(
            admin.rate_limit,
            Some(RateLimit {
                max_attempts: 60,
                decay: Duration::from_secs(5).into(),
                terminate: true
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
