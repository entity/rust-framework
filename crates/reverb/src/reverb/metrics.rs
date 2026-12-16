//! The server's counters, which `GET /metrics` reports in the Prometheus text format on the
//! address the `metrics` configuration names.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::routing::get;
use tokio::sync::watch;

use super::channel::Kind;
use super::frame::PusherError;
use super::scaling::Dropped;
use super::{Activity, Reason};

/// What has happened on the server since it started, across its applications.
#[derive(Default)]
pub(super) struct Metrics {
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
    /// Whether the server is stopping, and telling its connections to connect elsewhere.
    draining: AtomicU64,
    /// The times the server was told to restart.
    restarts: AtomicU64,
    pub(super) scaling: Scaling,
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

impl Metrics {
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

    /// Records that the server is stopping, and telling its connections to connect elsewhere.
    pub(super) fn draining(&self) {
        self.draining.store(1, Ordering::Relaxed);
    }

    /// Counts a request for the server to restart.
    pub(super) fn restarted(&self) {
        self.restarts.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a message a browser sent.
    pub(super) fn received(&self) {
        self.received.0.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts `messages` the server wrote to a connection.
    pub(super) fn sent(&self, messages: u64) {
        self.sent.0.fetch_add(messages, Ordering::Relaxed);
    }

    /// The metrics in the Prometheus text format.
    pub(super) fn render(&self) -> String {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let closed = || Reason::ALL.iter().zip(&self.closed);
        let mut errors = BTreeMap::<u16, u64>::new();
        for (error, count) in PusherError::ALL.iter().zip(&self.errors) {
            *errors.entry(error.code()).or_default() += load(count);
        }
        let mut text = String::new();

        family(
            &mut text,
            "reverb_connections",
            "gauge",
            "The connections that are open.",
            [(
                String::new(),
                load(&self.opened).saturating_sub(closed().map(|(_, closed)| load(closed)).sum()),
            )],
        );
        family(
            &mut text,
            "reverb_channels",
            "gauge",
            "The channels that have subscribers.",
            Kind::ALL
                .iter()
                .zip(&self.channels)
                .map(|(kind, channels)| (format!("{{type=\"{}\"}}", kind.as_str()), load(channels))),
        );
        family(
            &mut text,
            "reverb_connections_opened_total",
            "counter",
            "The connections the server has opened.",
            [(String::new(), load(&self.opened))],
        );
        family(
            &mut text,
            "reverb_connections_closed_total",
            "counter",
            "The connections that have closed, by the reason they closed.",
            closed().map(|(reason, closed)| (format!("{{reason=\"{}\"}}", reason.as_str()), load(closed))),
        );
        family(
            &mut text,
            "reverb_messages_received_total",
            "counter",
            "The messages connections have sent the server.",
            [(String::new(), load(&self.received.0))],
        );
        family(
            &mut text,
            "reverb_messages_sent_total",
            "counter",
            "The messages the server has written to connections.",
            [(String::new(), load(&self.sent.0))],
        );
        family(
            &mut text,
            "reverb_events_published_total",
            "counter",
            "The events applications have published to channels that had subscribers.",
            [(String::new(), load(&self.published))],
        );
        family(
            &mut text,
            "reverb_client_events_total",
            "counter",
            "The client events the server has relayed.",
            [(String::new(), load(&self.whispered))],
        );
        family(
            &mut text,
            "reverb_errors_total",
            "counter",
            "The errors the server has reported to connections, by their Pusher code.",
            errors
                .into_iter()
                .map(|(code, errors)| (format!("{{code=\"{code}\"}}"), errors)),
        );
        family(
            &mut text,
            "reverb_rate_limited_total",
            "counter",
            "The messages the server has refused from connections over their rate limit.",
            [(String::new(), load(&self.errors[PusherError::RateLimited as usize]))],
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
        if let Some(connected) = *self.scaling.connected.borrow() {
            self.scaling.render(&mut text, connected);
        }

        text
    }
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
    }

    #[test]
    fn counts_every_error_by_its_code() {
        let metrics = Metrics::default();
        let socket = Node::new().socket_id();
        for error in PusherError::ALL {
            metrics.count(&Activity::Failed { socket: &socket, error });
            metrics.count(&Activity::Refused { error });
        }

        let rendered = metrics.render();
        for (code, errors) in [(4001, 2), (4004, 2), (4009, 6), (4200, 4), (4201, 2), (4301, 6)] {
            let line = format!("reverb_errors_total{{code=\"{code}\"}} {errors}\n");
            assert!(rendered.contains(&line), "{rendered}");
        }
        assert!(rendered.contains("reverb_rate_limited_total 2\n"), "{rendered}");
    }

    #[test]
    fn counts_every_close_by_its_reason() {
        let metrics = Metrics::default();
        let socket = Node::new().socket_id();
        for reason in Reason::ALL {
            metrics.count(&Activity::Opened { socket: &socket });
            metrics.count(&Activity::Closed {
                socket: &socket,
                reason,
            });
        }

        let rendered = metrics.render();
        for reason in Reason::ALL {
            let line = format!("reverb_connections_closed_total{{reason=\"{}\"}} 1\n", reason.as_str());
            assert!(rendered.contains(&line), "{rendered}");
        }
        assert!(rendered.contains("reverb_connections 0\n"), "{rendered}");
    }
}
