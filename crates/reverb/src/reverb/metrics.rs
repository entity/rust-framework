//! The server's counters, which `GET /metrics` reports in the Prometheus text format on the
//! address the `metrics` configuration names.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::routing::get;

use super::channel::Kind;
use super::frame::PusherError;
use super::{Activity, Reason};

/// The codes of the errors the server reports to connections, which the errors are counted by.
const CODES: [u16; 6] = [4001, 4004, 4009, 4200, 4201, 4301];

/// What has happened on the server since it started, across its applications.
#[derive(Default)]
pub(super) struct Metrics {
    opened: AtomicU64,
    /// The connections closed for each [`Reason`].
    closed: [AtomicU64; Reason::ALL.len()],
    /// The channels with subscribers, of each [`Kind`].
    channels: [AtomicU64; Kind::ALL.len()],
    received: AtomicU64,
    sent: AtomicU64,
    published: AtomicU64,
    whispered: AtomicU64,
    /// The errors reported to connections, by the code at the same place in [`CODES`].
    errors: [AtomicU64; CODES.len()],
    rate_limited: AtomicU64,
}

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
            Activity::Refused { error } | Activity::Failed { error, .. } => {
                if error == PusherError::RateLimited {
                    self.rate_limited.fetch_add(1, Ordering::Relaxed);
                }
                let Some(code) = CODES.iter().position(|code| *code == error.code()) else {
                    return;
                };
                &self.errors[code]
            }
            Activity::Subscribed { .. } | Activity::Unsubscribed { .. } => return,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a message a browser sent.
    pub(super) fn received(&self) {
        self.received.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts `messages` the server wrote to a connection.
    pub(super) fn sent(&self, messages: u64) {
        self.sent.fetch_add(messages, Ordering::Relaxed);
    }

    /// The metrics in the Prometheus text format.
    fn render(&self) -> String {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let closed = || Reason::ALL.iter().zip(&self.closed);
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
            [(String::new(), load(&self.received))],
        );
        family(
            &mut text,
            "reverb_messages_sent_total",
            "counter",
            "The messages the server has written to connections.",
            [(String::new(), load(&self.sent))],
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
            CODES
                .iter()
                .zip(&self.errors)
                .map(|(code, errors)| (format!("{{code=\"{code}\"}}"), load(errors))),
        );
        family(
            &mut text,
            "reverb_rate_limited_total",
            "counter",
            "The messages the server has refused from connections over their rate limit.",
            [(String::new(), load(&self.rate_limited))],
        );

        text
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
