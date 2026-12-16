use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use tracing::Instrument as _;

use crate::console::ConsoleInternals as _;

use super::scaling::{MAX_SPREAD, Restart as Request, Restarts};
use super::{Log, Stop, TARGET, serve};
use crate::cache::Repository;
use crate::config::cache::StoreConfig;
use crate::console::{Commands, Console, Signal, clap};

pub fn register(commands: &mut Commands) {
    commands.add::<Start>().add::<Restart>();
}

/// The cache key that holds the latest request to restart, for the servers that don't scale. PHP
/// Reverb keeps its own under the same name, as a timestamp rather than this request, so servers
/// of the two that share a cache store don't act on each other's.
const RESTART: &str = "laravel:reverb:restart";

/// How often a server that doesn't scale reads the cache for a request to restart.
const RESTART_POLL: Duration = Duration::from_secs(5);

const KEPT_FOR: Duration = Duration::from_secs(10 * 365 * 24 * 60 * 60);

/// Start the Reverb server.
#[derive(clap::Parser)]
#[command(name = "reverb:start")]
struct Start {
    /// The address to listen on, instead of the Reverb configuration's.
    #[arg(long, value_name = "ADDRESS")]
    host: Option<String>,
    /// The port to listen on, instead of the Reverb configuration's.
    #[arg(long, value_name = "PORT")]
    port: Option<u16>,
    /// A path to prefix every route with, instead of the Reverb configuration's.
    #[arg(long, value_name = "PATH")]
    path: Option<String>,
    /// The hostname browsers reach the server by, instead of the Reverb configuration's.
    #[arg(long, value_name = "HOSTNAME")]
    hostname: Option<String>,
    /// Show each connection, subscription, and message.
    #[arg(long)]
    debug: bool,
}

#[crate::console::command(long_running)]
impl Start {
    async fn handle(self, console: &mut Console) -> crate::Result<u8> {
        use crate::ErrorContext as _;

        if console.is_captured() {
            console.error("the `reverb:start` command requires the application's binary");
            return Ok(1);
        }

        let mut settings = crate::config().reverb.clone();
        settings.host = self.host.unwrap_or(settings.host);
        settings.port = self.port.unwrap_or(settings.port);
        settings.path = self.path.unwrap_or(settings.path);
        settings.hostname = self.hostname.or(settings.hostname);
        if let Some(problem) = misconfigured(&settings.apps) {
            console.error(problem);
            return Ok(1);
        }

        let tls = settings
            .tls
            .as_ref()
            .map(|tls| super::tls::config(tls, &crate::config().app.base_path))
            .transpose()?;
        if let (Some(tls), Some(hostname)) = (&tls, &settings.hostname)
            && !tls.covers(hostname)
        {
            console.warn(format!(
                "The TLS certificate doesn't cover `{hostname}`, so clients that connect by that name will refuse it."
            ));
        }
        let tls = tls.map(|tls| tls.config);
        #[cfg(feature = "redis")]
        let scaling = match &settings.scaling {
            Some(scaling) => Some(super::scaling::Redis::new(
                &crate::redis::manager(),
                &crate::config().redis,
                scaling,
            )?),
            None => None,
        };
        #[cfg(not(feature = "redis"))]
        let scaling = if settings.scaling.is_some() {
            console.error("scaling the Reverb server needs the `redis` feature");
            return Ok(1);
        } else {
            None
        };
        #[cfg(unix)]
        raise_open_file_limit();
        let mut stop = trap_stop(console)?;
        // The servers of a cluster hear of a restart from each other, and a server on its own reads the cache...
        let restart: Pin<Box<dyn Future<Output = Request> + Send>> = if scaling.is_some() {
            Box::pin(std::future::pending())
        } else {
            let read = async || crate::cache::get::<Request>(RESTART).await;
            Box::pin(restarted(read, RESTART_POLL, now(), now).instrument(crate::foundation::telemetry::untraced()))
        };
        let address = (settings.host.as_str(), settings.port);
        let listener = tokio::net::TcpListener::bind(address)
            .await
            .with_context(|| format!("failed to listen on `{}:{}`", settings.host, settings.port))?;
        let local = listener.local_addr()?;
        let metrics = match &settings.metrics {
            Some(metrics) => Some(
                tokio::net::TcpListener::bind((metrics.host.as_str(), metrics.port))
                    .await
                    .with_context(|| format!("failed to listen on `{}:{}`", metrics.host, metrics.port))?,
            ),
            None => None,
        };
        let (log, mut activities) = if self.debug {
            let (log, activities) = Log::new();
            (log, Some(activities))
        } else {
            (Log::default(), None)
        };
        let path = match settings.path.trim_matches('/') {
            "" => String::new(),
            path => format!("/{path}"),
        };

        let scheme = if tls.is_some() { "wss" } else { "ws" };
        let reached = match &settings.hostname {
            Some(hostname) if *hostname != settings.host => format!(", reached as `{hostname}`"),
            _ => String::new(),
        };
        console.info(format!(
            "Reverb running at `{scheme}://{local}{path}`{reached}. Press Ctrl+C to stop."
        ));

        if let Some(metrics) = &metrics {
            console.info(format!("Metrics at `http://{}/metrics`.", metrics.local_addr()?));
        }
        if let Some(scaling) = &settings.scaling {
            console.info(format!(
                "Scaling over the Redis connection `{}`, on the channel `{}`.",
                scaling.connection, scaling.channel
            ));
        }

        let mut again = stop.clone();
        let stop = Stop {
            signal: async move {
                let _ = stop.wait_for(|signals| *signals >= 1).await;
            },
            restart,
            again: Box::pin(async move {
                if again.wait_for(|signals| *signals >= 2).await.is_err() {
                    std::future::pending::<()>().await;
                }
            }),
        };
        let server = serve(listener, &settings, tls, metrics, scaling, log, stop);
        let mut server = std::pin::pin!(server);
        loop {
            tokio::select! {
                result = &mut server => {
                    result?;
                    break;
                }
                Some(activity) = async { activities.as_mut()?.recv().await } => {
                    if activity.failure {
                        console.warn(activity.text);
                    } else {
                        console.info(activity.text);
                    }
                }
            }
        }

        Ok(0)
    }
}

/// What keeps the server from serving `apps`, if anything: connections name their application by
/// its key and the HTTP API by its ID, so each needs its own.
fn misconfigured(apps: &[crate::config::reverb::App]) -> Option<String> {
    if apps.is_empty() {
        return Some(
            "no Reverb application is configured; set `REVERB_APP_ID`, `REVERB_APP_KEY`, and `REVERB_APP_SECRET`"
                .into(),
        );
    }
    if apps
        .iter()
        .any(|app| app.id.is_empty() || app.key.is_empty() || app.secret.is_empty())
    {
        return Some("each Reverb application needs an ID, a key, and a secret".into());
    }
    for (place, app) in apps.iter().enumerate() {
        for earlier in &apps[..place] {
            if earlier.id == app.id {
                return Some(format!("two Reverb applications have the ID `{}`", app.id));
            }
            if earlier.key == app.key {
                return Some(format!(
                    "the Reverb applications `{}` and `{}` have the same key",
                    earlier.id, app.id
                ));
            }
        }
    }

    None
}

/// Traps the signals that stop the server: Ctrl+C and, on Unix, `SIGTERM` and `SIGTSTP`. A
/// suspended server would keep its connections open without serving them, so the server stops on
/// Ctrl+Z as well, as PHP Reverb does.
///
/// Returns how many of them the server has received. The first tells it to stop, and a second one
/// that it shouldn't wait for its shutdown delay first.
fn trap_stop(console: &Console) -> std::io::Result<tokio::sync::watch::Receiver<u32>> {
    let mut signals = vec![Signal::Interrupt];
    #[cfg(unix)]
    signals.extend([Signal::Terminate, Signal::Unix(libc::SIGTSTP)]);

    let (stop, stopping) = tokio::sync::watch::channel(0);
    console.trap(signals, move |_| {
        stop.send_modify(|signals| *signals += 1);
    })?;

    Ok(stopping)
}

/// Completes with the first request to restart that `read` returns and the server has to
/// [act on](Restarts), reading `every` so often. `started` is when the server started on
/// `clock`, which says the time in milliseconds since the Unix epoch. A request that can't be
/// read is one the server hasn't seen yet.
async fn restarted(
    read: impl AsyncFn() -> crate::Result<Option<Request>>,
    every: Duration,
    started: u64,
    clock: impl Fn() -> u64,
) -> Request {
    let mut restarts = Restarts::default();
    // Whether the outage that's going on has logged why the server can't read the cache...
    let mut explained = false;

    loop {
        match read().await {
            Ok(request) => {
                explained = false;
                if let Some(request) = restarts.read(request, started, clock()) {
                    return request;
                }
            }
            Err(error) => {
                if !std::mem::replace(&mut explained, true) {
                    crate::foundation::telemetry::logging(&error, || {
                        tracing::warn!(
                            target: TARGET,
                            %error,
                            "Reverb couldn't read the restart signal from the cache, so it keeps trying"
                        );
                    });
                }
            }
        }
        tokio::time::sleep(every).await;
    }
}

/// Restart the Reverb servers.
#[derive(clap::Parser)]
#[command(name = "reverb:restart")]
struct Restart {
    /// Have each server wait a random time of up to this many seconds first, so they don't all restart at once.
    #[arg(long, value_name = "SECONDS", default_value_t = 0, value_parser = clap::value_parser!(u64).range(..=MAX_SPREAD))]
    spread: u64,
}

#[crate::console::command]
impl Restart {
    async fn handle(self, console: &mut Console) -> crate::Result<u8> {
        match &crate::config().reverb.scaling {
            #[cfg(feature = "redis")]
            Some(scaling) => {
                let servers = super::scaling::Redis::new(&crate::redis::manager(), &crate::config().redis, scaling)?
                    .restart(self.spread)
                    .await?;
                match servers {
                    0 => console.warn(format!(
                        "No server is subscribed to the scaling channel `{}`. A server that's reconnecting to Redis \
                         restarts once it reads the request.",
                        scaling.channel
                    )),
                    1 => console.success("Restart signal sent to 1 server."),
                    servers => console.success(format!("Restart signal sent to {servers} servers.")),
                }

                return Ok(0);
            }
            #[cfg(not(feature = "redis"))]
            Some(_) => {
                console.error("scaling the Reverb server needs the `redis` feature");
                return Ok(1);
            }
            None => {
                let request = Request {
                    at: now(),
                    spread: self.spread,
                };
                shared_store(console)?.put(RESTART, request, KEPT_FOR).await?;
            }
        }

        console.success("Restart signal sent.");
        Ok(0)
    }
}

/// The time on this machine's clock, in milliseconds since the Unix epoch, which times the
/// requests to restart that go through the cache, and tells a server which of them came after it
/// started.
fn now() -> u64 {
    std::time::SystemTime::UNIX_EPOCH
        .elapsed()
        .map_or(0, |elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
}

/// The default cache store, which carries the restart signal to the servers that don't scale.
fn shared_store(console: &mut Console) -> crate::Result<Repository> {
    let cache = &crate::config().cache;
    match cache.stores.get(&cache.default) {
        Some(StoreConfig::Discard) => {
            return Err(crate::error::fail(format!(
                "the default cache store `{}` keeps nothing, so no server would see this; set `CACHE_STORE` to a \
                 shared store, such as `database` or `redis`",
                cache.default
            )));
        }
        Some(StoreConfig::Memory) => console.warn(format!(
            "Cache store `{}` only reaches this process. Set `CACHE_STORE` to a shared store, such as `database`.",
            cache.default
        )),
        _ => {}
    }

    crate::cache::manager().default_store()
}

/// Raises the process's limit on open files as far as the system allows, since every connection
/// holds one. Systems often start processes with a limit of 1024 or fewer.
#[cfg(unix)]
fn raise_open_file_limit() {
    // SAFETY: both calls only read and write the limit on this stack...
    unsafe {
        let mut limit: libc::rlimit = std::mem::zeroed();
        if libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) != 0 {
            return;
        }
        // macOS refuses a limit above `OPEN_MAX`, whatever the hard limit...
        let most = if cfg!(target_os = "macos") {
            limit.rlim_max.min(10_240)
        } else {
            limit.rlim_max
        };
        if limit.rlim_cur < most {
            limit.rlim_cur = most;
            libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::VecDeque;

    use super::*;
    use crate::config::reverb::App;

    #[test]
    fn serves_only_applications_with_credentials_of_their_own() {
        let app = |id: &str, key: &str| App::new(id, key, "secret");
        let problem = |apps: &[App]| misconfigured(apps).unwrap_or_default();

        assert_eq!(misconfigured(&[app("storefront", "a"), app("admin", "b")]), None);
        assert!(problem(&[]).contains("no Reverb application is configured"));
        assert!(problem(&[app("storefront", "a"), app("admin", "")]).contains("needs an ID, a key, and a secret"));
        assert_eq!(
            problem(&[app("storefront", "a"), app("storefront", "b")]),
            "two Reverb applications have the ID `storefront`"
        );
        assert_eq!(
            problem(&[app("storefront", "a"), app("admin", "a")]),
            "the Reverb applications `storefront` and `admin` have the same key"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn restarts_on_the_first_request_made_since_the_server_started() {
        let request = |at| Request { at, spread: 0 };
        let every = Duration::from_secs(5);
        let watch = async |reads: Vec<crate::Result<Option<Request>>>| {
            let reads = RefCell::new(VecDeque::from(reads));
            let started = tokio::time::Instant::now();
            let read = async || {
                reads
                    .borrow_mut()
                    .pop_front()
                    .expect("a request before the reads run out")
            };

            // The server started at the sixth millisecond of its clock, which says it's the eighth by now...
            (restarted(read, every, 6, || 8).await, started.elapsed())
        };

        // The request the cache held when the server started isn't for this server, and one that has expired or
        // can't be read is no request...
        let unreadable = || Err(crate::error::fail("the cache is down"));
        let reads = vec![
            Ok(Some(request(5))),
            Ok(Some(request(5))),
            Ok(None),
            unreadable(),
            Ok(Some(request(5))),
            Ok(Some(request(9))),
        ];
        assert_eq!(watch(reads).await, (request(9), every * 5));

        // A cache that held none, or that couldn't be read at first, has the server restart on the first one...
        assert_eq!(watch(vec![Ok(None), Ok(Some(request(3)))]).await, (request(3), every));
        let reads = vec![unreadable(), Ok(Some(request(3))), Ok(Some(request(4)))];
        assert_eq!(watch(reads).await, (request(4), every * 2));

        // A request that was made after the server started is for this server, however late the server first
        // reads it...
        assert_eq!(watch(vec![Ok(Some(request(7)))]).await, (request(7), Duration::ZERO));
        assert_eq!(
            watch(vec![unreadable(), Ok(Some(request(7)))]).await,
            (request(7), every)
        );
        assert_eq!(
            watch(vec![Ok(Some(request(6))), Ok(Some(request(6))), Ok(Some(request(8)))]).await,
            (request(8), every * 2)
        );

        // The machine that asked may have a clock that's ahead of the server's. Its request looks as if it was
        // made after any server started, so each server it restarted would restart again. A request from the
        // future is one the server takes for seen, and acts on the next one...
        assert_eq!(
            watch(vec![Ok(Some(request(9))), Ok(Some(request(9))), Ok(Some(request(12)))]).await,
            (request(12), every * 2)
        );
        // A clock that's behind makes a request look older than the server, which the server ignores when it
        // reads it first, as it does the one that had it start...
        assert_eq!(
            watch(vec![Ok(Some(request(2))), Ok(Some(request(3)))]).await,
            (request(3), every)
        );
    }
}
