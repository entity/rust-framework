//! The server's counters, which `GET /metrics` reports in the Prometheus text format on the
//! address the `metrics` configuration names.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};

use axum::Router;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::routing::get;
use tokio::sync::watch;

use super::channel::Kind;
use super::frame::PusherError;
use super::scaling::Dropped;
use super::{Activity, Oversized, Reason};

/// What has happened on the server since it started.
#[derive(Default)]
pub(super) struct Metrics {
    /// What has happened on each application's connections and channels, by the application's ID.
    apps: RwLock<Vec<(String, Arc<Counters>)>>,
    /// The connections the server refused because it serves no application with their key.
    unknown: AtomicU64,
    /// Whether the server is stopping, and telling its connections to connect elsewhere.
    draining: AtomicU64,
    /// The times the server was told to restart.
    restarts: AtomicU64,
    /// The requests the server refused as too large, of each [`Oversized`] kind.
    too_large: [AtomicU64; Oversized::ALL.len()],
    pub(super) scaling: Scaling,
}

/// What has happened on one application's connections and channels, which the metrics report
/// under the application's ID.
#[derive(Default)]
pub(super) struct Counters {
    received: Busy,
    sent: Busy,
    opened: AtomicU64,
    /// The connections closed for each [`Reason`].
    closed: [AtomicU64; Reason::ALL.len()],
    /// The channels with subscribers, of each [`Kind`].
    channels: [AtomicU64; Kind::ALL.len()],
    published: AtomicU64,
    whispered: AtomicU64,
    /// The errors reported to connections, for each [`PusherError`].
    errors: [AtomicU64; PusherError::ALL.len()],
}

/// What a server that [scales](super::scaling) has shared with the other servers of its cluster.
#[derive(Default)]
pub(super) struct Scaling {
    published: AtomicU64,
    failed: AtomicU64,
    received: AtomicU64,
    /// The received messages the server ignored, for each [`Dropped`] reason.
    dropped: [AtomicU64; Dropped::ALL.len()],
    reconnects: AtomicU64,
    /// The received messages that wait to be delivered.
    backlog: AtomicU64,
    /// The times the subscription's connection stopped answering.
    timeouts: AtomicU64,
    /// The questions the HTTP API asked the cluster, and those answered without every server.
    questions: AtomicU64,
    partial: AtomicU64,
    /// Whether the server is subscribed to the scaling channel. `None` when scaling is off.
    pub(super) connected: watch::Sender<Option<bool>>,
    /// Whether the server shares its presence members, cached events, and connection count with
    /// its cluster. `None` when scaling is off.
    pub(super) sharing: watch::Sender<Option<bool>>,
    /// The times the server stopped sharing and kept its own state.
    fallbacks: AtomicU64,
    /// The connections the other servers of the cluster had open when they last said.
    elsewhere: AtomicU64,
    /// The stopped servers whose presence members this server removed.
    reaped: AtomicU64,
    /// The times the server sent a presence channel's subscribers its member list again.
    refreshed: AtomicU64,
    /// The messages the server published from its queue as it stopped.
    flushed: AtomicU64,
    /// Whether the server took itself out of the cluster as it stopped.
    deregistered: AtomicU64,
}

impl Scaling {
    /// Counts `messages` that reached this server's connections only, since they couldn't be
    /// published.
    pub(super) fn failed(&self, messages: usize) {
        self.failed.fetch_add(messages as u64, Ordering::Relaxed);
    }

    /// Counts a question the HTTP API asked the cluster, and whether every server answered it.
    pub(super) fn asked(&self, complete: bool) {
        self.questions.fetch_add(1, Ordering::Relaxed);
        if !complete {
            self.partial.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[cfg(feature = "redis")]
impl Scaling {
    /// Counts `messages` the server published for the cluster.
    pub(super) fn published(&self, messages: usize) {
        self.published.fetch_add(messages as u64, Ordering::Relaxed);
    }

    /// Counts a message the server received from the cluster.
    pub(super) fn received(&self) {
        self.received.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a received message that waits to be delivered, until it's [`delivered`](Self::delivered).
    pub(super) fn waiting(&self) {
        self.backlog.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn delivered(&self) {
        self.backlog.fetch_sub(1, Ordering::Relaxed);
    }

    pub(super) fn dropped(&self, reason: Dropped) {
        self.dropped[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a subscription that replaces one the server lost.
    pub(super) fn reconnected(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a subscription whose connection stopped answering.
    pub(super) fn timed_out(&self) {
        self.timeouts.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn connected(&self, connected: bool) {
        self.connected.send_replace(Some(connected));
    }

    /// Records whether the server shares its state, and counts each time it stops.
    pub(super) fn sharing(&self, sharing: bool) {
        if self.sharing.send_replace(Some(sharing)) == Some(true) && !sharing {
            self.fallbacks.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn elsewhere(&self, connections: usize) {
        self.elsewhere.store(connections as u64, Ordering::Relaxed);
    }

    /// Counts a stopped server whose presence members this server removed.
    pub(super) fn reaped(&self) {
        self.reaped.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a presence channel whose subscribers the server sent its member list again.
    pub(super) fn refreshed(&self) {
        self.refreshed.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts `messages` the server published from its queue as it stopped.
    pub(super) fn flushed(&self, messages: usize) {
        self.flushed.fetch_add(messages as u64, Ordering::Relaxed);
    }

    /// Records that the server took itself out of the cluster as it stopped.
    pub(super) fn deregistered(&self) {
        self.deregistered.store(1, Ordering::Relaxed);
    }
}

/// A counter that every connection's task adds to, on a cache line of its own so the CPUs adding
/// to it don't slow those reading the counters beside it.
#[derive(Default)]
#[repr(align(128))]
struct Busy(AtomicU64);

impl Counters {
    pub(super) fn count(&self, activity: &Activity<'_>) {
        let counter = match *activity {
            Activity::Opened { .. } => &self.opened,
            Activity::Closed { reason, .. } => &self.closed[reason as usize],
            Activity::Created { kind, .. } => &self.channels[kind as usize],
            Activity::Removed { kind, .. } => {
                self.channels[kind as usize].fetch_sub(1, Ordering::Relaxed);
                return;
            }
            Activity::Published { .. } => &self.published,
            Activity::Whispered { .. } => &self.whispered,
            Activity::Refused { error } | Activity::Failed { error, .. } => &self.errors[error as usize],
            Activity::Subscribed { .. } | Activity::Unsubscribed { .. } => return,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a message a browser sent.
    pub(super) fn received(&self) {
        self.received.0.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts `messages` the server wrote to a connection.
    pub(super) fn sent(&self, messages: u64) {
        self.sent.0.fetch_add(messages, Ordering::Relaxed);
    }
}

impl Metrics {
    /// The counters of the application with the ID `id`.
    pub(super) fn app(&self, id: &str) -> Arc<Counters> {
        let mut apps = self.apps.write().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, counters)) = apps.iter().find(|(app, _)| app == id) {
            return Arc::clone(counters);
        }
        let counters = Arc::<Counters>::default();
        apps.push((id.to_owned(), Arc::clone(&counters)));

        counters
    }

    /// Counts a connection the server refused because it serves no application with its key.
    pub(super) fn unknown_application(&self) {
        self.unknown.fetch_add(1, Ordering::Relaxed);
    }

    /// Records that the server is stopping, and telling its connections to connect elsewhere.
    pub(super) fn draining(&self) {
        self.draining.store(1, Ordering::Relaxed);
    }

    /// Counts a request for the server to restart.
    pub(super) fn restarted(&self) {
        self.restarts.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a request the server refused as too large.
    pub(super) fn too_large(&self, kind: Oversized) {
        self.too_large[kind as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// The metrics in the Prometheus text format. What happens on an application's connections
    /// and channels carries the application's ID as its `app` label.
    pub(super) fn render(&self) -> String {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let apps = self.apps.read().unwrap_or_else(PoisonError::into_inner);
        let apps: Vec<(String, &Counters)> = apps
            .iter()
            .map(|(id, counters)| (format!("app=\"{}\"", escape(id)), &**counters))
            .collect();
        // One sample for each application, of the counter `of` picks...
        let each = |of: fn(&Counters) -> &AtomicU64| {
            apps.iter()
                .map(move |(app, counters)| (format!("{{{app}}}"), load(of(counters))))
        };
        let mut text = String::new();

        family(
            &mut text,
            "reverb_connections",
            "gauge",
            "The connections that are open.",
            apps.iter().map(|(app, counters)| {
                let closed: u64 = counters.closed.iter().map(load).sum();

                (format!("{{{app}}}"), load(&counters.opened).saturating_sub(closed))
            }),
        );
        family(
            &mut text,
            "reverb_channels",
            "gauge",
            "The channels that have subscribers.",
            apps.iter().flat_map(|(app, counters)| {
                Kind::ALL
                    .iter()
                    .zip(&counters.channels)
                    .map(move |(kind, channels)| (format!("{{{app},type=\"{}\"}}", kind.as_str()), load(channels)))
            }),
        );
        family(
            &mut text,
            "reverb_connections_opened_total",
            "counter",
            "The connections the server has opened.",
            each(|counters| &counters.opened),
        );
        family(
            &mut text,
            "reverb_connections_closed_total",
            "counter",
            "The connections that have closed, by the reason they closed.",
            apps.iter().flat_map(|(app, counters)| {
                Reason::ALL
                    .iter()
                    .zip(&counters.closed)
                    .map(move |(reason, closed)| (format!("{{{app},reason=\"{}\"}}", reason.as_str()), load(closed)))
            }),
        );
        family(
            &mut text,
            "reverb_messages_received_total",
            "counter",
            "The messages connections have sent the server.",
            each(|counters| &counters.received.0),
        );
        family(
            &mut text,
            "reverb_messages_sent_total",
            "counter",
            "The messages the server has written to connections.",
            each(|counters| &counters.sent.0),
        );
        family(
            &mut text,
            "reverb_events_published_total",
            "counter",
            "The events applications have published to channels that had subscribers.",
            each(|counters| &counters.published),
        );
        family(
            &mut text,
            "reverb_client_events_total",
            "counter",
            "The client events the server has relayed.",
            each(|counters| &counters.whispered),
        );
        // A connection that names a key the server doesn't know has no application to count under...
        let unknown = PusherError::UnknownApplication;
        let refused = [(format!("{{code=\"{}\"}}", unknown.code()), load(&self.unknown))];
        family(
            &mut text,
            "reverb_errors_total",
            "counter",
            "The errors the server has reported to connections, by their Pusher code.",
            refused.into_iter().chain(apps.iter().flat_map(|(app, counters)| {
                let mut errors = BTreeMap::<u16, u64>::new();
                for (error, count) in PusherError::ALL.iter().zip(&counters.errors) {
                    if *error != unknown {
                        *errors.entry(error.code()).or_default() += load(count);
                    }
                }

                errors
                    .into_iter()
                    .map(move |(code, errors)| (format!("{{{app},code=\"{code}\"}}"), errors))
            })),
        );
        family(
            &mut text,
            "reverb_rate_limited_total",
            "counter",
            "The messages the server has refused from connections over their rate limit.",
            each(|counters| &counters.errors[PusherError::RateLimited as usize]),
        );
        family(
            &mut text,
            "reverb_draining",
            "gauge",
            "Whether the server is stopping, and telling its connections to connect elsewhere.",
            [(String::new(), load(&self.draining))],
        );
        family(
            &mut text,
            "reverb_restart_signals_total",
            "counter",
            "The times the server was told to restart.",
            [(String::new(), load(&self.restarts))],
        );
        family(
            &mut text,
            "reverb_requests_too_large_total",
            "counter",
            "The requests the server refused as larger than it accepts, by their kind.",
            Oversized::ALL
                .iter()
                .zip(&self.too_large)
                .map(|(kind, refused)| (format!("{{kind=\"{}\"}}", kind.as_str()), load(refused))),
        );
        if let Some(connected) = *self.scaling.connected.borrow() {
            self.scaling.render(&mut text, connected);
        }

        text
    }
}

/// `value` as a label's value, which escapes the characters that would end it.
fn escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

impl Scaling {
    fn render(&self, text: &mut String, connected: bool) {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);

        family(
            text,
            "reverb_scaling_connected",
            "gauge",
            "Whether the server is subscribed to the scaling channel.",
            [(String::new(), u64::from(connected))],
        );
        family(
            text,
            "reverb_scaling_published_total",
            "counter",
            "The messages the server has published on the scaling channel.",
            [(String::new(), load(&self.published))],
        );
        family(
            text,
            "reverb_scaling_publish_failures_total",
            "counter",
            "The messages the server couldn't publish, which reached its own connections only.",
            [(String::new(), load(&self.failed))],
        );
        family(
            text,
            "reverb_scaling_received_total",
            "counter",
            "The messages the server has received on the scaling channel.",
            [(String::new(), load(&self.received))],
        );
        family(
            text,
            "reverb_scaling_backlog",
            "gauge",
            "The received messages that wait to be delivered to the server's connections.",
            [(String::new(), load(&self.backlog))],
        );
        family(
            text,
            "reverb_scaling_dropped_total",
            "counter",
            "The received messages the server ignored, by the reason it ignored them.",
            Dropped::ALL
                .iter()
                .zip(&self.dropped)
                .map(|(reason, dropped)| (format!("{{reason=\"{}\"}}", reason.as_str()), load(dropped))),
        );
        family(
            text,
            "reverb_scaling_reconnects_total",
            "counter",
            "The times the server has subscribed to the scaling channel again after losing its subscription.",
            [(String::new(), load(&self.reconnects))],
        );
        family(
            text,
            "reverb_scaling_subscription_timeouts_total",
            "counter",
            "The times the server's subscription to the scaling channel stopped answering.",
            [(String::new(), load(&self.timeouts))],
        );
        family(
            text,
            "reverb_scaling_questions_total",
            "counter",
            "The questions the HTTP API has asked the cluster about its connections and channels.",
            [(String::new(), load(&self.questions))],
        );
        family(
            text,
            "reverb_scaling_partial_answers_total",
            "counter",
            "The questions answered without every server of the cluster.",
            [(String::new(), load(&self.partial))],
        );
        family(
            text,
            "reverb_scaling_state_shared",
            "gauge",
            "Whether the server shares its presence members, cache channels, and connection count with the cluster.",
            [(String::new(), u64::from(*self.sharing.borrow() == Some(true)))],
        );
        family(
            text,
            "reverb_scaling_state_fallbacks_total",
            "counter",
            "The times the server stopped sharing its state with the cluster and kept its own.",
            [(String::new(), load(&self.fallbacks))],
        );
        family(
            text,
            "reverb_scaling_connections_elsewhere",
            "gauge",
            "The connections the other servers of the cluster had open when they last reported them.",
            [(String::new(), load(&self.elsewhere))],
        );
        family(
            text,
            "reverb_scaling_servers_reaped_total",
            "counter",
            "The stopped servers whose presence members this server removed.",
            [(String::new(), load(&self.reaped))],
        );
        family(
            text,
            "reverb_scaling_members_resent_total",
            "counter",
            "The times the server sent a presence channel's subscribers its member list again, after it dropped a member who joined or left.",
            [(String::new(), load(&self.refreshed))],
        );
        family(
            text,
            "reverb_scaling_flushed_total",
            "counter",
            "The messages the server published from its queue as it stopped.",
            [(String::new(), load(&self.flushed))],
        );
        family(
            text,
            "reverb_scaling_deregistered",
            "gauge",
            "Whether the server took itself out of the cluster as it stopped.",
            [(String::new(), load(&self.deregistered))],
        );
    }
}

/// Writes one metric: its description, then a line for each of its `samples`' labels and value.
fn family(text: &mut String, name: &str, kind: &str, help: &str, samples: impl IntoIterator<Item = (String, u64)>) {
    let _ = writeln!(text, "# HELP {name} {help}\n# TYPE {name} {kind}");
    for (labels, value) in samples {
        let _ = writeln!(text, "{name}{labels} {value}");
    }
}

pub(super) fn router(metrics: Arc<Metrics>) -> Router {
    Router::new().route("/metrics", get(report)).with_state(metrics)
}

/// `GET /metrics`: the server's metrics, for Prometheus to scrape.
async fn report(State(metrics): State<Arc<Metrics>>) -> impl IntoResponse {
    (
        [(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        metrics.render(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reverb::channel::Node;

    #[test]
    fn each_counted_value_is_counted_at_its_own_place() {
        for (place, reason) in Reason::ALL.into_iter().enumerate() {
            assert_eq!(reason as usize, place, "{reason:?}");
        }
        for (place, kind) in Kind::ALL.into_iter().enumerate() {
            assert_eq!(kind as usize, place, "{kind:?}");
        }
        for (place, error) in PusherError::ALL.into_iter().enumerate() {
            assert_eq!(error as usize, place, "{error:?}");
        }
        for (place, kind) in Oversized::ALL.into_iter().enumerate() {
            assert_eq!(kind as usize, place, "{kind:?}");
        }
    }

    #[test]
    fn counts_every_error_by_its_code() {
        let metrics = Metrics::default();
        let app = metrics.app("app");
        let socket = Node::new().socket_id();
        for error in PusherError::ALL {
            app.count(&Activity::Failed { socket: &socket, error });
            app.count(&Activity::Refused { error });
        }
        metrics.unknown_application();

        let rendered = metrics.render();
        for (code, errors) in [(4004, 2), (4009, 6), (4200, 4), (4201, 2), (4301, 6)] {
            let line = format!("reverb_errors_total{{app=\"app\",code=\"{code}\"}} {errors}\n");
            assert!(rendered.contains(&line), "{rendered}");
        }
        // A connection is refused for its unknown key before it belongs to an application...
        assert!(
            rendered.contains("reverb_errors_total{code=\"4001\"} 1\n"),
            "{rendered}"
        );
        assert!(!rendered.contains("app=\"app\",code=\"4001\""), "{rendered}");
        assert!(
            rendered.contains("reverb_rate_limited_total{app=\"app\"} 2\n"),
            "{rendered}"
        );
    }

    #[test]
    fn counts_every_close_by_its_reason() {
        let metrics = Metrics::default();
        let app = metrics.app("app");
        let socket = Node::new().socket_id();
        for reason in Reason::ALL {
            app.count(&Activity::Opened { socket: &socket });
            app.count(&Activity::Closed {
                socket: &socket,
                reason,
            });
        }

        let rendered = metrics.render();
        for reason in Reason::ALL {
            let line = format!(
                "reverb_connections_closed_total{{app=\"app\",reason=\"{}\"}} 1\n",
                reason.as_str()
            );
            assert!(rendered.contains(&line), "{rendered}");
        }
        assert!(rendered.contains("reverb_connections{app=\"app\"} 0\n"), "{rendered}");
    }

    #[test]
    fn counts_each_application_under_its_own_id() {
        let metrics = Metrics::default();
        let socket = Node::new().socket_id();
        metrics.app("storefront").count(&Activity::Opened { socket: &socket });
        metrics.app("storefront").count(&Activity::Opened { socket: &socket });
        metrics.app("ad\"min\\").count(&Activity::Opened { socket: &socket });
        metrics.app("ad\"min\\").received();

        let rendered = metrics.render();
        for line in [
            "reverb_connections{app=\"storefront\"} 2\n",
            "reverb_connections{app=\"ad\\\"min\\\\\"} 1\n",
            "reverb_messages_received_total{app=\"storefront\"} 0\n",
            "reverb_messages_received_total{app=\"ad\\\"min\\\\\"} 1\n",
            "reverb_channels{app=\"storefront\",type=\"presence\"} 0\n",
        ] {
            assert!(rendered.contains(line), "{line} in {rendered}");
        }
    }
}
