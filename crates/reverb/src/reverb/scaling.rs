//! Shares events between the Reverb servers of a cluster, over one Redis channel.
//!
//! With scaling on, a server publishes on the channel what it would otherwise send its own
//! connections: the events applications publish, client events, the members that join and leave
//! presence channels, and requests to close a user's connections. Every server subscribes to the
//! channel, so each one, the publisher included, delivers what it receives there to its own
//! connections. An event so reaches each connection once.
//!
//! The messages a server publishes for one channel reach that channel's subscribers in the order
//! the server queued them: one task publishes them, and each server delivers a channel's messages
//! on one task. Messages for different channels are delivered on several tasks, in no particular
//! order. A message the server can't queue or publish skips ahead of the ones still waiting, since
//! it goes straight to the server's own connections.
//!
//! A server that receives messages faster than it delivers them drops the ones it has no room
//! for, as it would during an outage, instead of keeping them all in memory. It never drops a
//! request to close a user's connections, which it handles as it receives it. When it has to drop
//! a presence channel's `member_added` or `member_removed`, it sends the channel's subscribers the
//! member list again, rather than leave them with one that's wrong.
//!
//! The servers also ask each other what the HTTP API reports about the [cluster](super::cluster):
//! a server publishes a question, and every server publishes its answer.
//!
//! A server marks each message it publishes with its own number and the message's place among
//! them. When a publish fails, the server can't tell whether Redis received it, so it delivers
//! the messages to its own connections itself, and recognises the ones that come back from Redis
//! all the same, before or after, so its connections receive each of them once.
//!
//! The servers also keep [state](super::state) together in Redis: the members of presence
//! channels, whose `member_added` and `member_removed` Redis publishes on the channel itself, the
//! latest event of cache channels, and how many connections each server holds.
//!
//! A server that stops publishes what it still has queued before it [leaves](Running::finish) its
//! cluster, and [`reverb:restart`](Redis::restart) asks every server to do so.
//!
//! A message names its application by ID, and never carries the application's secret. A server
//! ignores a message whose `type` it doesn't know, so a later release may add its own while
//! servers of this one are still running.

use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::mpsc;

use super::app::App;
use super::cluster::{Answer, Inquiries, Question, Resolved};
use super::state::{Pending, State};
use super::{TARGET, frame};

/// How many messages may wait to be published. A server that can't publish for a while delivers
/// further messages to its own connections only.
pub(super) const QUEUE_CAPACITY: usize = 8192;

/// How many questions may wait to be published. Past that, the HTTP API reports what the server
/// itself knows.
const QUESTION_CAPACITY: usize = 256;

/// How many client events may wait to be published. They wait apart from the events applications
/// publish and the members who join and leave, so a connection that floods a channel with client
/// events never takes those messages' room. Past that, a client event reaches this server's
/// connections only.
pub(super) const WHISPER_CAPACITY: usize = 1024;

/// A message the servers of a cluster send each other, as JSON such as
/// `{"type":"message","app_id":"my-app","channels":["orders"],"payload":{"event":"OrderShipped","data":"{}"}}`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Envelope {
    /// An event for the subscribers of each of `channels`, other than the connection `socket_id`.
    /// The `payload` is the event as browsers receive it, without its `channel`.
    Message {
        app_id: String,
        channels: Vec<String>,
        payload: Map<String, Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        socket_id: Option<String>,
    },
    /// A client event for the other subscribers of `channel`, from the connection `socket_id`. The
    /// `payload` is the whole message they receive, which nothing in it can send elsewhere.
    Whisper {
        app_id: String,
        channel: String,
        payload: Map<String, Value>,
        socket_id: String,
    },
    /// A request to close a user's connections.
    Terminate { app_id: String, payload: Terminate },
    /// A question about the application, which every server answers with a `metrics_retrieved`
    /// message that carries the same `key`.
    Metrics {
        app_id: String,
        key: String,
        payload: Question,
    },
    /// One server's answer to the question `key`.
    MetricsRetrieved {
        app_id: String,
        key: String,
        payload: Answer,
    },
    /// A request for every server to stop, for its process manager to start it again.
    Restart { payload: Restart },
    /// The mark of a member list that a server read for its own subscribers: Redis publishes it in
    /// the same step, so the messages before it are older than the list, and the ones after it
    /// newer. Only the server that's reading the list `key` names does anything with it.
    MembersRead {
        app_id: String,
        channel: String,
        key: String,
    },
    /// A message from a later release, which this server ignores.
    #[serde(other)]
    Unsupported,
}

/// A request for a server to restart, as `reverb:restart` sends it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Restart {
    /// When the restart was asked for, in milliseconds since the Unix epoch, which tells one
    /// request from the next.
    pub(super) at: u64,
    /// At most how many seconds a server waits before it stops. Each server waits a time of its
    /// own choosing up to that long, so the servers of a cluster don't all stop at once.
    #[serde(default)]
    pub(super) spread: u64,
}

/// The longest a request to restart may have its servers wait, in seconds. `reverb:restart`
/// accepts no more, and a server waits no longer whatever a request says.
pub(super) const MAX_SPREAD: u64 = 3600;

impl Restart {
    /// How long this server waits before it stops: a random time, up to the request's `spread`.
    pub(super) fn delay(&self) -> Duration {
        let spread = self.spread.min(MAX_SPREAD) * 1000;
        let random = getrandom::u64().unwrap_or(0);

        Duration::from_millis(random % (spread + 1))
    }
}

/// Which requests to restart a server acts on, of the ones it reads from where they're kept.
///
/// A request stays where it's kept, so a server that starts reads the one that had it start. It
/// acts on a request it reads for the first time only when the request was made since the server
/// started, which the request's time says, and from then on whenever it reads another one.
///
/// A request's time and the server's may come from the clocks of two machines. A request from a
/// clock that's ahead looks as if it was made after any server started, and would have each
/// server that it restarts restart again. So the first request a server reads also has to be from
/// before now, on the server's clock: a request from the future is taken for one it has seen.
#[derive(Debug, Default)]
pub(super) struct Restarts {
    /// When the latest request the server has read was made, `0` when there was none.
    seen: Option<u64>,
}

impl Restarts {
    /// Whether the server has yet to read a request, or that there's none.
    #[cfg_attr(
        not(feature = "redis"),
        expect(dead_code, reason = "only a server that scales asks Redis when it started")
    )]
    pub(super) fn is_first(&self) -> bool {
        self.seen.is_none()
    }

    /// The request to act on, if the server has to act on what it just read. `started` is when
    /// the server started and `now` the time it is, both in milliseconds since the Unix epoch,
    /// on the clock the server compares the request's time with.
    pub(super) fn read(&mut self, request: Option<Restart>, started: u64, now: u64) -> Option<Restart> {
        match (self.seen, request) {
            (None, request) => {
                self.seen = Some(request.map_or(0, |request| request.at));
                request.filter(|request| started < request.at && request.at <= now)
            }
            (Some(seen), Some(request)) if request.at != seen => {
                self.seen = Some(request.at);
                Some(request)
            }
            _ => None,
        }
    }
}

/// What a server did for its cluster as it stopped.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Finished {
    /// How many queued messages the server published.
    pub(super) flushed: usize,
    /// Whether the server took itself out of the cluster.
    pub(super) deregistered: bool,
}

/// A message as a server publishes it, such as
/// `{"type":"terminate","app_id":"my-app","payload":{"user_id":"7"},"node":11400714819323198485,"sequence":42}`.
#[derive(Debug, Serialize)]
struct Stamped<'a> {
    #[serde(flatten)]
    envelope: &'a Envelope,
    /// The number of the server that publishes the message.
    node: u64,
    /// The message's place among those the server queued. A question has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    sequence: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Terminate {
    user_id: String,
}

/// A message that names no event.
#[derive(Debug)]
pub(super) struct Malformed;

impl Envelope {
    /// An event for the subscribers of `channels`, whose `data` is already encoded as JSON.
    pub(super) fn event(app: &App, event: &str, data: &str, channels: &[String], except: Option<&str>) -> Self {
        let mut payload = Map::new();
        payload.insert("event".into(), event.into());
        payload.insert("data".into(), data.into());

        Self::Message {
            app_id: app.settings.id.clone(),
            channels: channels.to_vec(),
            payload,
            socket_id: except.map(str::to_owned),
        }
    }

    /// The client event `message` from the connection `socket`, for the other subscribers of
    /// `channel`.
    pub(super) fn whisper(app: &App, channel: &str, message: Map<String, Value>, socket: &str) -> Self {
        Self::Whisper {
            app_id: app.settings.id.clone(),
            channel: channel.to_owned(),
            payload: message,
            socket_id: socket.to_owned(),
        }
    }

    pub(super) fn terminate(app: &App, user_id: &str) -> Self {
        Self::Terminate {
            app_id: app.settings.id.clone(),
            payload: Terminate {
                user_id: user_id.to_owned(),
            },
        }
    }

    /// The application the message names. `None` for a message this server doesn't know.
    #[cfg(feature = "redis")]
    fn app_id(&self) -> Option<&str> {
        match self {
            Self::Message { app_id, .. }
            | Self::Whisper { app_id, .. }
            | Self::Terminate { app_id, .. }
            | Self::Metrics { app_id, .. }
            | Self::MetricsRetrieved { app_id, .. }
            | Self::MembersRead { app_id, .. } => Some(app_id),
            Self::Restart { .. } | Self::Unsupported => None,
        }
    }

    /// Handles a message from the scaling channel: delivers it to this server's connections to
    /// `app`, answers its question, or counts its answer to a question this server asked.
    #[cfg(feature = "redis")]
    fn receive(self, app: &App) -> Result<(), Dropped> {
        match self {
            Self::Metrics {
                payload: Question::Unsupported,
                ..
            }
            | Self::Unsupported => Err(Dropped::Unsupported),
            // A restart concerns the server, which handles it as it receives it, and the task that delivers...
            // a channel's messages sends its members again at their mark...
            Self::Restart { .. } | Self::MembersRead { .. } => Ok(()),
            Self::Metrics { key, payload, .. } => {
                // This server's own question comes back as every other message does, and its answer is already counted...
                if let Some(relay) = app.relay()
                    && !relay.inquiries.answered(&key, None)
                {
                    let answer = Self::MetricsRetrieved {
                        app_id: app.settings.id.clone(),
                        key,
                        payload: app.answer(&payload),
                    };
                    relay.send(app, answer);
                }
                Ok(())
            }
            Self::MetricsRetrieved { key, payload, .. } => {
                if let Some(relay) = app.relay() {
                    relay.inquiries.answered(&key, Some(payload));
                }
                Ok(())
            }
            message @ (Self::Message { .. } | Self::Whisper { .. } | Self::Terminate { .. }) => {
                message.deliver(app).map_err(|Malformed| Dropped::Invalid)
            }
        }
    }

    /// Does what the message asks on this server's connections to `app`. Questions and answers
    /// concern the other servers only.
    fn deliver(self, app: &App) -> Result<(), Malformed> {
        match self {
            Self::Message {
                channels,
                payload,
                socket_id,
                ..
            } => app.deliver(&channels, payload, socket_id.as_deref()),
            Self::Whisper {
                channel,
                payload,
                socket_id,
                ..
            } => app.deliver_whisper(&channel, &payload, &socket_id),
            Self::Terminate { payload, .. } => {
                app.close_user(&payload.user_id);
                Ok(())
            }
            Self::Metrics { .. }
            | Self::MetricsRetrieved { .. }
            | Self::Restart { .. }
            | Self::MembersRead { .. }
            | Self::Unsupported => Ok(()),
        }
    }
}

/// Why a server ignores a message it received on the scaling channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Dropped {
    /// The message isn't JSON, or lacks what its `type` needs.
    Invalid,
    /// The message names an application this server doesn't serve.
    UnknownApp,
    /// The message has a `type` this server doesn't know, as a later release's may.
    Unsupported,
    /// The server had no room for the message, since it receives them faster than it delivers.
    Overloaded,
    /// The server had delivered its own message already, when it couldn't tell whether Redis had
    /// received it.
    Duplicate,
}

impl Dropped {
    pub(super) const ALL: [Self; 5] = [
        Self::Invalid,
        Self::UnknownApp,
        Self::Unsupported,
        Self::Overloaded,
        Self::Duplicate,
    ];

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::UnknownApp => "unknown_app",
            Self::Unsupported => "unsupported",
            Self::Overloaded => "overloaded",
            Self::Duplicate => "duplicate",
        }
    }
}

/// A question that waits to be published, as the JSON of its message.
#[derive(Debug)]
#[cfg_attr(
    not(feature = "redis"),
    expect(dead_code, reason = "only a Redis connection publishes")
)]
pub(super) struct Asked {
    key: String,
    message: String,
}

/// What a server publishes for the cluster: its messages, in the order it queued them, and the
/// questions it asks.
#[derive(Clone, Debug)]
pub(super) struct Relay {
    messages: mpsc::Sender<Envelope>,
    whispers: mpsc::Sender<Envelope>,
    questions: mpsc::Sender<Asked>,
    inquiries: Arc<Inquiries>,
    /// How long the server waits for the cluster's answers to a question.
    timeout: Duration,
    /// What the server keeps in Redis with its cluster.
    pub(super) state: Arc<State>,
}

/// What waits to be published, for the server's Redis connection to publish.
#[derive(Debug)]
#[cfg_attr(
    not(feature = "redis"),
    expect(dead_code, reason = "only a Redis connection publishes")
)]
pub(super) struct Queued {
    messages: mpsc::Receiver<Envelope>,
    whispers: mpsc::Receiver<Envelope>,
    questions: mpsc::Receiver<Asked>,
    inquiries: Arc<Inquiries>,
    state: Arc<State>,
    /// What waits for the tasks that keep the cluster's state.
    pending: Pending,
}

#[cfg(test)]
impl Queued {
    pub(super) fn into_messages(self) -> mpsc::Receiver<Envelope> {
        self.messages
    }

    pub(super) fn into_pending(self) -> Pending {
        self.pending
    }
}

impl Relay {
    /// A relay whose questions wait for their answers for at most `timeout`.
    pub(super) fn new(timeout: Duration) -> (Self, Queued) {
        let (messages, queued) = mpsc::channel(QUEUE_CAPACITY);
        let (whispers, whispered) = mpsc::channel(WHISPER_CAPACITY);
        let (questions, asked) = mpsc::channel(QUESTION_CAPACITY);
        let inquiries = Arc::new(Inquiries::new());
        let (state, pending) = State::new();
        let relay = Self {
            messages,
            whispers,
            questions,
            inquiries: Arc::clone(&inquiries),
            timeout,
            state: Arc::clone(&state),
        };

        (
            relay,
            Queued {
                messages: queued,
                whispers: whispered,
                questions: asked,
                inquiries,
                state,
                pending,
            },
        )
    }

    /// Asks every server of the cluster `question` about `app`, and merges their answers with
    /// this server's own. The answer holds what arrived in time, which is this server's own alone
    /// while it can't reach the others.
    pub(super) async fn ask(&self, app: &App, question: Question) -> Answer {
        let resolved = match self.inquiries.open(app.answer(&question)) {
            Ok(inquiry) => {
                let message = Envelope::Metrics {
                    app_id: app.settings.id.clone(),
                    key: inquiry.key().to_owned(),
                    payload: question,
                };
                let asked = Asked {
                    key: inquiry.key().to_owned(),
                    message: frame::json(&Stamped {
                        envelope: &message,
                        node: app.node(),
                        sequence: None,
                    }),
                };
                if self.questions.try_send(asked).is_err() {
                    self.inquiries.published(inquiry.key(), None);
                }

                inquiry.resolve(self.timeout).await
            }
            Err(own) => Resolved::unasked(own),
        };

        let complete = resolved.is_complete();
        app.log.scaling(|scaling| scaling.asked(complete));
        if !complete {
            tracing::debug!(
                target: TARGET,
                answered = resolved.answered,
                expected = resolved.expected,
                "Scaling question answered in part"
            );
        }

        resolved.answer
    }

    /// Asks every server of the cluster to close the connections of the user `user_id`, and waits
    /// until Redis has the request, rather than queue it behind the server's events. Returns
    /// whether Redis took it. The request may be repeated, since it closes what's open.
    pub(super) async fn terminate(&self, app: &App, user_id: &str) -> bool {
        let message = frame::json(&Stamped {
            envelope: &Envelope::terminate(app, user_id),
            node: app.node(),
            sequence: None,
        });
        #[cfg(feature = "redis")]
        let published = self.state.publish(&message).await;
        #[cfg(not(feature = "redis"))]
        let published = {
            let _ = message;
            false
        };
        #[cfg(feature = "redis")]
        if published {
            app.log.scaling(|scaling| scaling.published(1));
        }
        if !published {
            app.log.scaling(|scaling| scaling.failed(1));
        }

        published
    }

    /// Queues `envelope` for every server, without waiting, so a caller may hold a channel's lock
    /// to queue the channel's messages in the order it changed the channel. Gives the message
    /// back when the queue is full, for the caller to [deliver](Refused::deliver) once it holds
    /// no lock.
    pub(super) fn queue(&self, app: &App, envelope: Envelope) -> Option<Refused> {
        let refused = self.messages.try_send(envelope).err()?;
        app.log.scaling(|scaling| scaling.failed(1));

        Some(Refused(refused.into_inner()))
    }

    /// Queues the client event `envelope` for every server, apart from the server's other
    /// messages. When client events arrive faster than the server publishes them, only this
    /// server's connections to `app` receive it.
    pub(super) fn whisper(&self, app: &App, envelope: Envelope) {
        if let Err(refused) = self.whispers.try_send(envelope) {
            app.log.scaling(|scaling| scaling.failed(1));
            Refused(refused.into_inner()).deliver(app);
        }
    }

    /// Queues `envelope` for every server. When the queue is full, only this server's connections
    /// to `app` receive it, ahead of the messages that are waiting.
    pub(super) fn send(&self, app: &App, envelope: Envelope) {
        if let Some(refused) = self.queue(app, envelope) {
            refused.deliver(app);
        }
    }
}

/// A message the queue had no room for.
#[derive(Debug)]
#[must_use = "a refused message reaches nobody until it's delivered"]
pub(super) struct Refused(Envelope);

impl Refused {
    /// Delivers the message to this server's connections to `app` only, which takes the locks of
    /// the message's channels.
    pub(super) fn deliver(self, app: &App) {
        let _ = self.0.deliver(app);
    }
}

/// The Redis connection that scaling publishes and subscribes on. Without the `redis` feature
/// there's never one.
#[cfg(not(feature = "redis"))]
pub(super) enum Redis {}

#[cfg(not(feature = "redis"))]
impl Redis {
    pub(super) fn timeout(&self) -> Duration {
        match *self {}
    }

    pub(super) fn start(self, _: &Arc<super::Shared>, _: Queued) -> Running {
        match self {}
    }
}

/// The tasks of a server that scales. Without the `redis` feature there are never any.
#[cfg(not(feature = "redis"))]
pub(super) enum Running {}

#[cfg(not(feature = "redis"))]
impl Running {
    pub(super) fn leave(&self) {
        match *self {}
    }

    pub(super) async fn finish(self, _: &super::Shared, _: tokio::time::Instant) -> Finished {
        match self {}
    }
}

#[cfg(all(test, feature = "redis"))]
pub(super) use self::redis::Heartbeat;
#[cfg(feature = "redis")]
pub(super) use self::redis::{Redis, Running};

#[cfg(feature = "redis")]
mod redis {
    use std::collections::VecDeque;
    use std::hash::{Hash as _, Hasher as _};
    use std::ops::RangeInclusive;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::Duration;

    use ::redis::aio::{PubSubSink, PubSubStream};
    use ::redis::{Client, RedisResult};
    use futures_util::StreamExt as _;
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;
    use tokio::time::{Instant, timeout_at};

    use super::{Asked, Dropped, Envelope, Finished, Malformed, Queued, Stamped};
    use crate::config::redis::{Redis as Connections, Source};
    use crate::config::reverb::Scaling;
    use crate::redis::{Connection, RedisManager};
    use crate::reverb::app::App;
    use crate::reverb::cluster::Inquiries;
    use crate::reverb::state::{State, Store, Timing, restart_key};
    use crate::reverb::{Shared, TARGET, frame, metrics};

    /// How many messages the server publishes in one round trip.
    const BATCH: usize = 128;

    /// How many client events the server publishes along with each batch of its other messages.
    const WHISPER_BATCH: usize = 32;

    /// How long the server waits before it subscribes again, at first and at most.
    const FIRST_DELAY: Duration = Duration::from_millis(100);
    const MAX_DELAY: Duration = Duration::from_secs(5);

    /// How long a subscription has to last for the server to subscribe again without a longer
    /// wait once it's lost. A subscription that Redis keeps closing isn't retried any faster.
    const STABLE: Duration = Duration::from_secs(30);

    /// How many received messages may wait for each of the tasks that deliver them. A server
    /// that falls further behind drops the messages it receives until it has room again.
    const BACKLOG: usize = 4096;

    /// At most how many tasks deliver the messages the server receives.
    const MAX_WORKERS: usize = 8;

    /// How often the server pings Redis on its subscription's connection, and how long Redis may
    /// take to answer before the server subscribes again. A connection that a network has
    /// silently dropped never closes, and without the ping would look like a quiet channel.
    #[derive(Clone, Copy, Debug)]
    pub(in crate::reverb) struct Heartbeat {
        pub(in crate::reverb) interval: Duration,
        pub(in crate::reverb) timeout: Duration,
    }

    impl Default for Heartbeat {
        fn default() -> Self {
            Self {
                interval: Duration::from_secs(5),
                timeout: Duration::from_secs(5),
            }
        }
    }

    /// How long Redis keeps the latest request to restart, for the servers that weren't subscribed
    /// when it was published.
    const RESTART_KEPT: Duration = Duration::from_secs(60 * 60);

    /// Records a request to restart and publishes it, as one step. Returns how many subscribers
    /// received it.
    ///
    /// `KEYS`: the latest request. `ARGV`: the scaling channel, the request's `spread`, how long
    /// to keep the request in milliseconds.
    const RESTART: &str = r#"
local time = redis.call('TIME')
local at = time[1] .. string.format('%03d', math.floor(time[2] / 1000))
local restart = '{"at":' .. at .. ',"spread":' .. string.format('%d', ARGV[2]) .. '}'
redis.call('SET', KEYS[1], restart, 'PX', ARGV[3])
return redis.call('PUBLISH', ARGV[1], '{"type":"restart","payload":' .. restart .. '}')
"#;

    /// How many failed publishes the server remembers, to recognise their messages if they come
    /// back from Redis after all.
    const REMEMBERED_FAILURES: usize = 64;

    /// The server's own messages that Redis sent back, and those the server delivered itself
    /// because a publish failed, which may still come back. Between them, the server's
    /// connections receive each of its messages once.
    struct Echoes {
        /// How every message this server publishes ends, up to its sequence number.
        marker: Vec<u8>,
        /// The highest sequence number the server has given a message. A message that claims a
        /// higher one isn't the server's own, whatever it says.
        assigned: AtomicU64,
        state: Mutex<EchoState>,
    }

    #[derive(Default)]
    struct EchoState {
        /// The highest sequence number that came back from Redis.
        returned: u64,
        /// The sequence numbers the server delivered itself, for the latest failed publishes.
        delivered: VecDeque<RangeInclusive<u64>>,
    }

    impl Echoes {
        fn new(node: u64) -> Self {
            Self {
                marker: format!(r#""node":{node},"sequence":"#).into_bytes(),
                assigned: AtomicU64::new(0),
                state: Mutex::default(),
            }
        }

        /// The sequence number of `message`, when this server published it. The server's messages
        /// end with its number and their sequence number, and nothing a browser sends can end a
        /// message that way, since the quotes inside JSON strings are escaped.
        fn sequence_of(&self, message: &[u8]) -> Option<u64> {
            let end = &message[message.len().saturating_sub(self.marker.len() + 24)..];
            let at = end.windows(self.marker.len()).position(|bytes| bytes == self.marker)?;
            let sequence = end[at + self.marker.len()..].strip_suffix(b"}")?;

            std::str::from_utf8(sequence).ok()?.parse().ok()
        }

        /// Notes that the server's message `sequence` came back from Redis. Returns whether the
        /// server still has to deliver it, which it doesn't when it already did so itself.
        fn returned(&self, sequence: u64) -> bool {
            // Anyone who can publish on the channel can claim to be this server...
            if sequence > self.assigned.load(Ordering::Relaxed) {
                return true;
            }
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.delivered.iter().any(|delivered| delivered.contains(&sequence)) {
                return false;
            }
            state.returned = state.returned.max(sequence);

            true
        }

        /// Notes that the publish of the messages `sequences` failed. Returns the first of them
        /// that the server has to deliver itself: the ones before it came back from Redis
        /// already, and the rest are ignored if they come back later.
        fn failed(&self, sequences: RangeInclusive<u64>) -> u64 {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let first = (*sequences.start()).max(state.returned.saturating_add(1));
            if first <= *sequences.end() {
                if state.delivered.len() == REMEMBERED_FAILURES {
                    state.delivered.pop_front();
                }
                state.delivered.push_back(first..=*sequences.end());
            }

            first
        }
    }

    /// Why a subscription ended.
    enum Lost {
        /// Its connection closed.
        Closed,
        /// Its connection stopped answering.
        Silent,
    }

    /// The Redis connection that scaling publishes and subscribes on.
    pub(in crate::reverb) struct Redis {
        /// The application's connection, which publishes.
        connection: Connection,
        /// Opens the connection that subscribes, which a subscription needs to itself.
        pub(in crate::reverb) client: Client,
        connect_timeout: Duration,
        channel: String,
        timeout: Duration,
        pub(in crate::reverb) heartbeat: Heartbeat,
        /// When the server does what keeps the cluster's state in Redis right.
        pub(in crate::reverb) timing: Timing,
    }

    impl Redis {
        /// Looks up the connection `scaling` names, without opening it.
        pub(in crate::reverb) fn new(
            manager: &RedisManager,
            connections: &Connections,
            scaling: &Scaling,
        ) -> crate::Result<Self> {
            let name = &scaling.connection;
            let connection = manager.connection(name)?;
            // The manager's connection keeps its address to itself, and its own subscriptions hide the outages...
            // the server has to know about, so the subscription's client comes from the same configuration...
            let config = connections
                .connections
                .get(name)
                .ok_or_else(|| crate::error::fail(format!("Redis connection `{name}` isn't defined")))?;
            // Every database of a server shares its channels, so the subscription doesn't select one...
            let client = match &config.source {
                Source::Url(url) => Client::open(url.as_str())?,
                _ => {
                    return Err(crate::error::fail(format!(
                        "Redis connection `{name}` is a cluster, which doesn't support subscriptions"
                    )));
                }
            };

            Ok(Self {
                connection,
                client,
                connect_timeout: *config.connect_timeout,
                channel: scaling.channel.clone(),
                timeout: *scaling.timeout,
                heartbeat: Heartbeat::default(),
                timing: Timing::default(),
            })
        }

        /// How long the server waits for the cluster's answers to a question.
        pub(in crate::reverb) fn timeout(&self) -> Duration {
            self.timeout
        }

        /// Asks every server on the scaling channel to restart, each after a wait of its own of
        /// up to `spread` seconds. The servers that are subscribed hear of it at once, and the
        /// others read it from Redis with their next heartbeat. Returns how many subscribers
        /// received it.
        pub(in crate::reverb) async fn restart(&self, spread: u64) -> crate::Result<usize> {
            self.connection
                .eval::<usize>(RESTART)
                .key(restart_key(&self.channel))
                .arg(&self.channel)
                .arg(spread)
                .arg(u64::try_from(RESTART_KEPT.as_millis()).unwrap_or(u64::MAX))
                .await
        }

        /// Publishes the messages `queued` for the cluster, and delivers the cluster's messages to
        /// `shared`'s connections, until the server stops. Returns the tasks that finish their
        /// work as it does.
        pub(in crate::reverb) fn start(self, shared: &Arc<Shared>, queued: Queued) -> Running {
            connected(shared, false);
            let echoes = Arc::new(Echoes::new(shared.node.id()));
            let store = Arc::new(Store::new(
                self.connection.clone(),
                &self.channel,
                shared.node.id(),
                self.timing,
            ));
            let (changes, keepers) = queued.state.start(shared, Arc::clone(&store), queued.pending);
            let flushed = Arc::new(AtomicUsize::new(0));
            let publisher = tokio::spawn(publish(
                Arc::clone(shared),
                self.connection.clone(),
                Outgoing {
                    messages: queued.messages,
                    whispers: queued.whispers,
                },
                Arc::clone(&echoes),
                Arc::clone(&store),
                Arc::clone(&flushed),
            ));
            tokio::spawn(ask(
                Arc::clone(shared),
                Arc::clone(&queued.state),
                Arc::clone(&store),
                queued.questions,
                queued.inquiries,
            ));
            let workers = Workers::start(shared, BACKLOG);
            tokio::spawn(subscribe(
                Arc::clone(shared),
                self.client,
                self.connect_timeout,
                self.channel,
                self.heartbeat,
                workers,
                echoes,
            ));

            Running {
                publisher,
                workers: changes,
                keepers,
                flushed,
                state: queued.state,
                store,
            }
        }
    }

    /// The tasks of a server that scales which finish their work as the server stops.
    pub(in crate::reverb) struct Running {
        /// Publishes the server's messages.
        publisher: JoinHandle<()>,
        /// Make the server's changes to the cluster's state.
        workers: Vec<JoinHandle<()>>,
        /// Keep the server's place in the cluster, and clean up after the servers that stopped.
        keepers: Vec<JoinHandle<()>>,
        /// How many messages the server published from its queue since it began to stop.
        flushed: Arc<AtomicUsize>,
        state: Arc<State>,
        store: Arc<Store>,
    }

    impl Running {
        /// Has the server, which begins to stop, keep its presence members in Redis until it
        /// [finishes](Self::finish), rather than remove each as its connection closes.
        pub(in crate::reverb) fn leave(&self) {
            self.state.leave();
        }

        /// Finishes what a server that has stopped its tasks still owes its cluster, by
        /// `deadline`: publishes the messages it has queued, makes the changes that wait, and
        /// then takes the server out of the cluster, so the other servers neither wait for its
        /// deadline to pass nor count its connections any longer.
        pub(in crate::reverb) async fn finish(self, shared: &Shared, deadline: Instant) -> Finished {
            let flushing = async {
                let _ = self.publisher.await;
                futures_util::future::join_all(self.workers).await;
            };
            let flushed = timeout_at(deadline, flushing).await.is_ok();
            let mut finished = Finished {
                flushed: self.flushed.load(Ordering::Relaxed),
                deregistered: false,
            };
            shared.log.scaling(|scaling| scaling.flushed(finished.flushed));
            // A change or a heartbeat that reached Redis after the server left would bring it back...
            let kept = futures_util::future::join_all(self.keepers);
            if !flushed || timeout_at(deadline, kept).await.is_err() {
                return finished;
            }
            // A server that never reached Redis has no place there to give up...
            if !self.state.is_registered() {
                return finished;
            }
            if let Ok(Ok(true)) = timeout_at(deadline, self.store.retire(shared)).await {
                finished.deregistered = true;
                shared.log.scaling(metrics::Scaling::deregistered);
            }

            finished
        }
    }

    /// The commands that publish `batch`, each message with its place among `sequences`. They
    /// aren't one transaction, so a message Redis refuses doesn't cost the others. The commands
    /// that also remember an event for cache channels each reply whether Redis did.
    fn pipeline(store: &Store, node: u64, batch: &[Envelope], sequences: RangeInclusive<u64>) -> ::redis::Pipeline {
        let mut pipeline = ::redis::pipe();
        for (envelope, sequence) in batch.iter().zip(sequences) {
            let message = Stamped {
                envelope,
                node,
                sequence: Some(sequence),
            };
            store.publish_in(&mut pipeline, envelope, &frame::json(&message));
        }

        pipeline
    }

    /// What waits to be published: the server's messages, and apart from them its client events.
    struct Outgoing {
        messages: mpsc::Receiver<Envelope>,
        whispers: mpsc::Receiver<Envelope>,
    }

    /// Records whether the server is subscribed to the scaling channel.
    fn connected(shared: &Shared, connected: bool) {
        shared.subscribed.send_replace(Some(connected));
        shared.log.scaling(|scaling| scaling.connected(connected));
    }

    /// Publishes each queued message on `channel`. While the server isn't subscribed, or can't
    /// publish, it wouldn't receive its own messages, so it delivers them to its own connections
    /// only. A publish that fails may have reached Redis, so the server tells `echoes` which
    /// messages it delivered itself, and delivers none that came back already.
    ///
    /// An event for a cache channel is also remembered in `store`, in the same step as it's
    /// published, so the event Redis remembers is the last one the servers received. A Redis
    /// server that's out of memory refuses to remember the event, and still publishes it.
    ///
    /// Once the server stops, the task publishes what's still queued, counts it in `flushed`, and
    /// ends. The server's connections have closed by then, so nothing more is queued.
    async fn publish(
        shared: Arc<Shared>,
        connection: Connection,
        outgoing: Outgoing,
        echoes: Arc<Echoes>,
        store: Arc<Store>,
        flushed: Arc<AtomicUsize>,
    ) {
        let Outgoing {
            messages: mut queued,
            mut whispers,
        } = outgoing;
        let mut shutdown = shared.shutdown.subscribe();
        let mut subscription = shared.subscribed.subscribe();
        let mut batch = Vec::with_capacity(BATCH);
        let mut failing = false;
        // Whether Redis is refusing to remember the events of cache channels...
        let mut forgetting = false;
        let mut stopping = false;
        let node = shared.node.id();
        // The sequence number of the next message the server publishes...
        let mut next = 1_u64;

        loop {
            if stopping {
                while batch.len() < BATCH
                    && let Ok(envelope) = queued.try_recv().or_else(|_| whispers.try_recv())
                {
                    batch.push(envelope);
                }
                if batch.is_empty() {
                    return;
                }
            } else {
                tokio::select! {
                    _ = shutdown.wait_for(|stopped| *stopped) => {
                        stopping = true;
                        continue;
                    }
                    received = queued.recv_many(&mut batch, BATCH) => if received == 0 {
                        return;
                    },
                    whisper = whispers.recv() => match whisper {
                        Some(whisper) => batch.push(whisper),
                        None => return,
                    },
                }
                // Client events go along a few at a time, so a flood of them holds nothing else up...
                for _ in 0..WHISPER_BATCH {
                    match whispers.try_recv() {
                        Ok(whisper) => batch.push(whisper),
                        Err(_) => break,
                    }
                }
            }

            // A new subscription follows a lost connection, which the publishing connection has likely lost
            // too. A `PING` is safe to lose, and replaces a lost connection before the messages go...
            let resubscribed = subscription.has_changed().unwrap_or(false);
            let subscribed = *subscription.borrow_and_update() == Some(true);
            if subscribed && resubscribed {
                let _ = connection.command::<String>("PING").await;
            }
            let sequences = next..=next + batch.len() as u64 - 1;
            if subscribed {
                echoes.assigned.store(*sequences.end(), Ordering::Relaxed);
            }
            let pipeline = pipeline(&store, node, &batch, sequences.clone());
            let published = subscribed
                && {
                    // The commands that remember an event say whether Redis did, which it refuses when it's out...
                    // of memory, while it still publishes...
                    let remembered = pipeline.query_async::<Vec<u8>>(&mut connection.clone()).await;
                    if let Ok(remembered) = &remembered
                        && !remembered.is_empty()
                        && remembered.contains(&0) != forgetting
                    {
                        forgetting = !forgetting;
                        if forgetting {
                            tracing::warn!(
                                target: TARGET,
                                "Reverb can't store the latest event of its cache channels in Redis, so new subscribers may miss it"
                            );
                        } else {
                            tracing::info!(target: TARGET, "Reverb is storing the latest event of its cache channels again");
                        }
                    }

                    remembered.is_ok()
                };
            // A message keeps its sequence number once it may have reached Redis...
            if subscribed {
                next = sequences.end() + 1;
            }
            // A failed publish may have reached Redis, and the messages that came back already are published...
            let returned = match (subscribed, published) {
                (_, true) => batch.len(),
                (true, false) => ((echoes.failed(sequences.clone()) - sequences.start()) as usize).min(batch.len()),
                (false, false) => 0,
            };
            shared.log.scaling(|scaling| scaling.published(returned));
            if stopping {
                flushed.fetch_add(returned, Ordering::Relaxed);
            }
            if returned == batch.len() {
                batch.clear();
                if published && std::mem::take(&mut failing) {
                    tracing::info!(target: TARGET, "Reverb is publishing to the other servers again");
                }
                continue;
            }

            shared.log.scaling(|scaling| scaling.failed(batch.len() - returned));
            if !std::mem::replace(&mut failing, true) {
                tracing::warn!(
                    target: TARGET,
                    "Reverb can't publish to the other servers, so events reach this server's connections only"
                );
            }
            for envelope in batch.drain(..).skip(returned) {
                if let Some(app) = envelope.app_id().and_then(|id| shared.app_by_id(id)) {
                    let _ = envelope.deliver(&app);
                }
            }
        }
    }

    /// Publishes each question, apart from the cluster's messages so a question never waits
    /// behind them, and records how many answers to wait for. While the server isn't subscribed
    /// it couldn't receive the answers, so it doesn't ask.
    ///
    /// Redis says how many subscribers received the question, but some of them never answer: a
    /// server that crashed without closing its connection, a subscription the server itself
    /// replaced, or a tool that listens in. So a server that shares the cluster's state waits for
    /// no more answers than the cluster has servers whose deadline hasn't passed.
    async fn ask(
        shared: Arc<Shared>,
        state: Arc<State>,
        store: Arc<Store>,
        mut questions: mpsc::Receiver<Asked>,
        inquiries: Arc<Inquiries>,
    ) {
        let mut shutdown = shared.shutdown.subscribe();

        loop {
            let asked = tokio::select! {
                _ = shutdown.wait_for(|stopped| *stopped) => return,
                asked = questions.recv() => match asked {
                    Some(asked) => asked,
                    None => return,
                },
            };

            let subscribed = *shared.subscribed.borrow() == Some(true);
            let receivers = if subscribed {
                store.ask(&asked.message, state.is_sharing()).await
            } else {
                None
            };
            if receivers.is_some() {
                shared.log.scaling(|scaling| scaling.published(1));
            }
            inquiries.published(&asked.key, receivers);
        }
    }

    /// A received message for a task to deliver.
    enum Received {
        Whole(Envelope),
        /// An event for several channels, for one of them. The tasks of its channels share the
        /// event, and each copies what it delivers.
        Part {
            event: Arc<Envelope>,
            channel: usize,
        },
    }

    impl Received {
        /// The message, and what its task is chosen by: its channel, or its question's key.
        fn place(&self) -> (&Envelope, Option<&str>) {
            match self {
                Self::Part { event, channel } => match &**event {
                    Envelope::Message { channels, .. } => (event, channels.get(*channel).map(String::as_str)),
                    _ => (event, None),
                },
                Self::Whole(envelope) => {
                    let place = match envelope {
                        Envelope::Message { channels, .. } => channels.first().map(String::as_str),
                        Envelope::Whisper { channel, .. } | Envelope::MembersRead { channel, .. } => {
                            Some(channel.as_str())
                        }
                        Envelope::Metrics { key, .. } | Envelope::MetricsRetrieved { key, .. } => Some(key.as_str()),
                        Envelope::Terminate { .. } | Envelope::Restart { .. } | Envelope::Unsupported => None,
                    };

                    (envelope, place)
                }
            }
        }

        /// Delivers the message to this server's connections to `app`.
        fn deliver(self, app: &App) -> Result<(), Dropped> {
            match self {
                Self::Whole(envelope) => envelope.receive(app),
                Self::Part { event, channel } => match &*event {
                    Envelope::Message {
                        channels,
                        payload,
                        socket_id,
                        ..
                    } => app
                        .deliver(
                            channels.get(channel..=channel).unwrap_or_default(),
                            payload.clone(),
                            socket_id.as_deref(),
                        )
                        .map_err(|Malformed| Dropped::Invalid),
                    _ => Ok(()),
                },
            }
        }
    }

    /// The tasks that deliver the messages the server receives. Each channel's messages go to one
    /// task, which keeps their order, and each task has room for a bounded number of them.
    struct Workers {
        queues: Vec<mpsc::Sender<(Arc<App>, Received)>>,
        /// Whether each task had no room for a message, and hasn't caught up since.
        overloaded: Vec<bool>,
        /// How many client events wait for each task, which may be a quarter of its room at most.
        /// A flood of client events so never has the server drop an application's event, or a
        /// member who joined or left.
        whispers: Vec<Arc<AtomicUsize>>,
        whisper_room: usize,
    }

    impl Workers {
        /// Starts a task for every other CPU, up to [`MAX_WORKERS`], each with room for `backlog`
        /// messages.
        fn start(shared: &Arc<Shared>, backlog: usize) -> Self {
            let cpus = std::thread::available_parallelism().map_or(4, usize::from);
            let queues: Vec<_> = (0..(cpus / 2).clamp(1, MAX_WORKERS))
                .map(|_| mpsc::channel(backlog))
                .collect();
            let whispers: Vec<_> = queues.iter().map(|_| Arc::new(AtomicUsize::new(0))).collect();
            let queues = queues
                .into_iter()
                .zip(&whispers)
                .map(|((queue, received), whispers)| {
                    tokio::spawn(deliver(Arc::clone(shared), received, Arc::clone(whispers)));

                    queue
                })
                .collect::<Vec<_>>();

            Self {
                overloaded: vec![false; queues.len()],
                queues,
                whispers,
                whisper_room: backlog / 4,
            }
        }

        /// Whether the server is dropping messages, since a task has no room for them.
        fn is_overloaded(&self) -> bool {
            self.overloaded.contains(&true)
        }

        /// Hands a message to the task of its channel, or drops it when that task has no room. An
        /// event for several channels goes to the task of each, and is read once for all of them.
        fn route(&mut self, shared: &Shared, app: &Arc<App>, envelope: Envelope) {
            match envelope {
                Envelope::Message {
                    ref channels,
                    ref payload,
                    ..
                } if channels.len() > 1 => {
                    if !matches!(payload.get("event"), Some(serde_json::Value::String(_))) {
                        return dropped(shared, Dropped::Invalid);
                    }
                    let parts = channels.len();
                    let event = Arc::new(envelope);
                    for channel in 0..parts {
                        let part = Received::Part {
                            event: Arc::clone(&event),
                            channel,
                        };
                        self.hand(shared, app, part);
                    }
                }
                envelope => self.hand(shared, app, Received::Whole(envelope)),
            }
        }

        fn hand(&mut self, shared: &Shared, app: &Arc<App>, received: Received) {
            let (envelope, place) = received.place();
            let mut hasher = std::hash::DefaultHasher::new();
            (envelope.app_id(), place).hash(&mut hasher);
            let task = (hasher.finish() % self.queues.len() as u64) as usize;
            let queue = &self.queues[task];
            let whisper = matches!(envelope, Envelope::Whisper { .. });
            if whisper && self.whispers[task].fetch_add(1, Ordering::Relaxed) >= self.whisper_room {
                self.whispers[task].fetch_sub(1, Ordering::Relaxed);
                return shared.log.scaling(|scaling| scaling.dropped(Dropped::Overloaded));
            }

            shared.log.scaling(metrics::Scaling::waiting);
            match queue.try_send((Arc::clone(app), received)) {
                Ok(()) => {
                    // A task that had no room has caught up once it's half empty again, and the server once...
                    // every task has...
                    if self.overloaded[task] && queue.capacity() >= queue.max_capacity() / 2 {
                        self.overloaded[task] = false;
                        if !self.is_overloaded() {
                            tracing::info!(target: TARGET, "Reverb is keeping up with the scaling channel again");
                        }
                    }
                }
                Err(refused) => {
                    if whisper {
                        self.whispers[task].fetch_sub(1, Ordering::Relaxed);
                    }
                    shared.log.scaling(metrics::Scaling::delivered);
                    shared.log.scaling(|scaling| scaling.dropped(Dropped::Overloaded));
                    let (_, received) = refused.into_inner();
                    // Without the member who joined or left, the channel's subscribers would keep a wrong list,...
                    // and without the mark of the list they're waiting for, they'd keep waiting...
                    match received.place() {
                        (Envelope::Message { payload, .. }, Some(channel))
                            if payload
                                .get("event")
                                .and_then(serde_json::Value::as_str)
                                .is_some_and(|event| event.starts_with("pusher_internal:member_")) =>
                        {
                            app.members_missed(channel);
                        }
                        (Envelope::MembersRead { key, .. }, Some(channel)) => {
                            if let Some(relay) = app.relay() {
                                relay.state.forget_reading(key);
                            }
                            app.members_missed(channel);
                        }
                        _ => {}
                    }
                    let overloaded = self.is_overloaded();
                    self.overloaded[task] = true;
                    if !overloaded {
                        tracing::warn!(
                            target: TARGET,
                            "Reverb receives events faster than it delivers them, so it's dropping some"
                        );
                    }
                }
            }
        }
    }

    /// Delivers the messages `received` to this server's connections, in order, until the server
    /// stops.
    async fn deliver(
        shared: Arc<Shared>,
        mut received: mpsc::Receiver<(Arc<App>, Received)>,
        whispers: Arc<AtomicUsize>,
    ) {
        let mut shutdown = shared.shutdown.subscribe();

        loop {
            let (app, message) = tokio::select! {
                _ = shutdown.wait_for(|stopped| *stopped) => return,
                received = received.recv() => match received {
                    Some(received) => received,
                    None => return,
                },
            };
            shared.log.scaling(metrics::Scaling::delivered);
            if matches!(message, Received::Whole(Envelope::Whisper { .. })) {
                whispers.fetch_sub(1, Ordering::Relaxed);
            }
            hand_over(&shared, &app, message).await;
        }
    }

    /// Delivers one received message to this server's connections to `app`.
    ///
    /// At the mark of a member list that this server read for its own subscribers, it sends the
    /// channel's subscribers that list. The channel's messages from before the read have been
    /// delivered by then, and the ones from after it follow, so the subscribers end up with the
    /// members as they are.
    async fn hand_over(shared: &Shared, app: &Arc<App>, message: Received) {
        if let Received::Whole(Envelope::MembersRead { channel, key, .. }) = &message {
            let Some(relay) = app.relay() else {
                return;
            };
            match relay.state.read(key).await {
                Some(members) => app.resend(channel, Some(&members)),
                // The list took too long, or its read failed, so the channel's task reads it again...
                None => app.members_missed(channel),
            }
            return;
        }
        if let Err(reason) = message.deliver(app) {
            dropped(shared, reason);
        }
    }

    /// Receives the messages published on `channel` for `workers` to deliver, and subscribes
    /// again whenever the subscription's connection is lost or stops answering, waiting longer
    /// between attempts up to five seconds. The messages published in the meantime are lost.
    async fn subscribe(
        shared: Arc<Shared>,
        client: Client,
        connect_timeout: Duration,
        channel: String,
        heartbeat: Heartbeat,
        mut workers: Workers,
        echoes: Arc<Echoes>,
    ) {
        let mut shutdown = shared.shutdown.subscribe();
        let listen = async {
            let mut delay = FIRST_DELAY;
            let mut subscribed_before = false;
            // Whether the outage that's going on has logged why the server can't subscribe...
            let mut explained = false;

            loop {
                match open(&client, connect_timeout, &channel).await {
                    Ok((mut pings, mut messages)) => {
                        let subscribed = tokio::time::Instant::now();
                        connected(&shared, true);
                        if std::mem::replace(&mut subscribed_before, true) {
                            shared.log.scaling(metrics::Scaling::reconnected);
                        }
                        tracing::info!(target: TARGET, channel, "Reverb subscribed to the scaling channel");

                        let mut silent = std::pin::pin!(silent(&mut pings, heartbeat));
                        let lost = loop {
                            tokio::select! {
                                message = messages.next() => match message {
                                    Some(message) => {
                                        receive(&shared, &mut workers, &echoes, message.get_payload_bytes());
                                    }
                                    None => break Lost::Closed,
                                },
                                lost = &mut silent => break lost,
                            }
                        };

                        connected(&shared, false);
                        match lost {
                            Lost::Closed => tracing::warn!(
                                target: TARGET,
                                "Reverb lost its subscription to the scaling channel, so it's subscribing again"
                            ),
                            Lost::Silent => {
                                shared.log.scaling(metrics::Scaling::timed_out);
                                tracing::warn!(
                                    target: TARGET,
                                    "Reverb's subscription to the scaling channel stopped answering, so it's subscribing again"
                                );
                            }
                        }
                        explained = false;
                        if subscribed.elapsed() >= STABLE {
                            delay = FIRST_DELAY;
                        }
                    }
                    Err(error) => {
                        if !std::mem::replace(&mut explained, true) {
                            crate::foundation::telemetry::logging(&error, || {
                                tracing::warn!(
                                    target: TARGET,
                                    %error,
                                    "Reverb couldn't subscribe to the scaling channel, so it keeps trying"
                                );
                            });
                        }
                    }
                }

                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(MAX_DELAY);
            }
        };

        tokio::select! {
            () = listen => {}
            _ = shutdown.wait_for(|stopped| *stopped) => {}
        }
    }

    /// Pings Redis on the subscription's connection every `heartbeat.interval`, until the
    /// connection fails or Redis takes longer than `heartbeat.timeout` to answer.
    async fn silent(pings: &mut PubSubSink, heartbeat: Heartbeat) -> Lost {
        loop {
            tokio::time::sleep(heartbeat.interval).await;
            match tokio::time::timeout(heartbeat.timeout, pings.ping::<::redis::Value>()).await {
                Ok(Ok(_)) => {}
                Ok(Err(_)) => return Lost::Closed,
                Err(_) => return Lost::Silent,
            }
        }
    }

    async fn open(client: &Client, timeout: Duration, channel: &str) -> RedisResult<(PubSubSink, PubSubStream)> {
        let opening = async {
            let mut pubsub = client.get_async_pubsub().await?;
            pubsub.subscribe(channel).await?;

            Ok(pubsub.split())
        };

        tokio::time::timeout(timeout, opening)
            .await
            .unwrap_or_else(|_| Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()))
    }

    /// How every answer the servers publish starts.
    const ANSWER: &[u8] = br#"{"type":"metrics_retrieved","#;

    /// Hands a message from the scaling channel to the task that delivers its channel's messages.
    /// The Redis client keeps every message it has read until the server takes it, so the server
    /// takes each one at once and does no more with it here than read it. Anyone who can publish
    /// on the channel can send one, so a message the server can't use is counted and logged
    /// without its contents, and otherwise ignored.
    ///
    /// Every server receives every answer to every question. An answer may list a channel's
    /// users, so the server reads no more of one than its key, unless it's waiting for it.
    ///
    /// A request to close a user's connections is carried out here, where no full queue can drop
    /// it, and so is a request to restart.
    fn receive(shared: &Shared, workers: &mut Workers, echoes: &Echoes, message: &[u8]) {
        #[derive(serde::Deserialize)]
        struct Keyed<'a> {
            #[serde(borrow)]
            key: std::borrow::Cow<'a, str>,
        }

        shared.log.scaling(metrics::Scaling::received);
        if let Some(sequence) = echoes.sequence_of(message)
            && !echoes.returned(sequence)
        {
            return dropped(shared, Dropped::Duplicate);
        }
        // The applications of a server ask through one relay...
        if message.starts_with(ANSWER)
            && let Some(relay) = shared.apps.first().and_then(|app| app.relay())
            && serde_json::from_slice::<Keyed<'_>>(message).is_ok_and(|answer| !relay.inquiries.is_open(&answer.key))
        {
            return;
        }
        match serde_json::from_slice::<Envelope>(message) {
            Err(_) => dropped(shared, Dropped::Invalid),
            Ok(Envelope::Restart { payload }) => shared.restart(payload),
            Ok(envelope) => match envelope.app_id() {
                None => dropped(shared, Dropped::Unsupported),
                Some(id) => match shared.app_by_id(id) {
                    None => dropped(shared, Dropped::UnknownApp),
                    Some(app) if matches!(envelope, Envelope::Terminate { .. }) => {
                        let _ = envelope.receive(&app);
                    }
                    // Every server receives the mark of every list a server reads, and only that server waits for it...
                    Some(app) => {
                        let foreign = matches!(&envelope, Envelope::MembersRead { key, .. }
                            if app.relay().is_none_or(|relay| !relay.state.is_reading(key)));
                        if !foreign {
                            workers.route(shared, &app, envelope);
                        }
                    }
                },
            },
        }
    }

    fn dropped(shared: &Shared, reason: Dropped) {
        shared.log.scaling(|scaling| scaling.dropped(reason));
        tracing::debug!(target: TARGET, reason = reason.as_str(), "Scaling message dropped");
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::config::reverb::App as Settings;
        use crate::reverb::Log;
        use crate::reverb::channel::Node;
        use crate::reverb::connection::Writers;

        fn message(channel: &str) -> Vec<u8> {
            format!(r#"{{"type":"message","app_id":"app","channels":["{channel}"],"payload":{{"event":"Sent","data":"{{}}"}}}}"#)
                .into_bytes()
        }

        #[tokio::test]
        async fn drops_the_messages_it_has_no_room_for_until_it_catches_up() {
            let log = Log::default().measured();
            log.scaling(|scaling| scaling.connected(true));
            let shared = Shared::new(
                vec![Arc::new(App::new(
                    Settings::new("app", "key", "secret"),
                    Arc::new(Node::new()),
                    log.clone(),
                ))],
                Writers::new(1, 0),
                log,
                Arc::new(Node::new()),
            );
            let echoes = Echoes::new(shared.node.id());
            let metrics = || shared.log.metrics.as_ref().unwrap().render();
            // One task that delivers nothing yet, with room for four messages...
            let (queue, mut waiting) = mpsc::channel(4);
            let mut workers = Workers {
                queues: vec![queue],
                overloaded: vec![false],
                whispers: vec![Arc::default()],
                whisper_room: 1,
            };
            let receive = |workers: &mut Workers, message: &[u8]| {
                super::receive(&shared, workers, &echoes, message);
            };

            for _ in 0..6 {
                receive(&mut workers, &message("orders"));
            }
            assert!(workers.is_overloaded());
            assert!(metrics().contains("\nreverb_scaling_backlog 4\n"), "{}", metrics());
            assert!(
                metrics().contains("\nreverb_scaling_dropped_total{reason=\"overloaded\"} 2\n"),
                "{}",
                metrics()
            );

            // The server stays overloaded until half of its room is free again...
            waiting.recv().await.unwrap();
            receive(&mut workers, &message("orders"));
            assert!(workers.is_overloaded());
            for _ in 0..3 {
                waiting.recv().await.unwrap();
            }
            receive(&mut workers, &message("orders"));
            assert!(!workers.is_overloaded());
            assert!(
                metrics().contains("\nreverb_scaling_dropped_total{reason=\"overloaded\"} 2\n"),
                "{}",
                metrics()
            );
        }

        #[test]
        fn delivers_its_own_messages_once_when_a_failed_publish_reached_redis_after_all() {
            let echoes = Echoes::new(42);
            echoes.assigned.store(10, Ordering::Relaxed);
            let published = |sequence: u64| {
                let message = Stamped {
                    envelope: &Envelope::Terminate {
                        app_id: "app".into(),
                        payload: crate::reverb::scaling::Terminate { user_id: "7".into() },
                    },
                    node: 42,
                    sequence: Some(sequence),
                };

                frame::json(&message).into_bytes()
            };
            assert_eq!(echoes.sequence_of(&published(7)), Some(7));
            // Another server's message, a question, and a browser's own words aren't this server's messages...
            for other in [
                r#"{"type":"terminate","app_id":"app","payload":{"user_id":"7"},"node":43,"sequence":7}"#,
                r#"{"type":"metrics","app_id":"app","key":"1.1","payload":{"type":"connections"},"node":42}"#,
                r#"{"type":"whisper","app_id":"app","channel":"a","payload":{"node":42,"sequence":7},"socket_id":"1.2"}"#,
                r#"{"type":"whisper","app_id":"app","channel":"a","socket_id":"1.2","payload":{"node":42,"sequence":7}}"#,
                r#"{"type":"whisper","app_id":"app","channel":"a","payload":{},"socket_id":"\"node\":42,\"sequence\":7}"}"#,
            ] {
                assert_eq!(echoes.sequence_of(other.as_bytes()), None, "{other}");
            }

            // The messages 1 and 2 came back before their publish failed, so the server delivers 3 and 4 itself...
            assert!(echoes.returned(1));
            assert!(echoes.returned(2));
            assert_eq!(echoes.failed(1..=4), 3);
            // and ignores them when they come back after all...
            assert!(!echoes.returned(3));
            assert!(!echoes.returned(4));
            assert!(echoes.returned(5));

            // A message that claims a place the server hasn't reached isn't the server's own, and changes nothing...
            assert!(echoes.returned(u64::MAX));
            assert!(echoes.returned(1000));

            // A publish that came back whole leaves nothing to deliver...
            assert!(echoes.returned(6));
            assert_eq!(echoes.failed(6..=6), 7);
            // and one that never reached Redis is delivered whole...
            assert_eq!(echoes.failed(7..=9), 7);
            assert!(echoes.returned(10));
        }

        #[tokio::test]
        async fn a_flood_of_client_events_takes_no_room_from_the_servers_other_messages() {
            let log = Log::default().measured();
            log.scaling(|scaling| scaling.connected(true));
            let (relay, queued) = crate::reverb::scaling::Relay::new(Duration::ZERO);
            let app = Arc::new(
                App::new(
                    Settings::new("app", "key", "secret"),
                    Arc::new(Node::new()),
                    log.clone(),
                )
                .relayed(Some(relay.clone())),
            );
            let shared = Shared::new(vec![Arc::clone(&app)], Writers::new(1, 0), log, Arc::new(Node::new()));
            let metrics = || shared.log.metrics.as_ref().unwrap().render();
            let whisper = || {
                let mut payload = serde_json::Map::new();
                payload.insert("event".into(), "client-typing".into());
                Envelope::whisper(&app, "private-chat", payload, "1.2")
            };

            // A connection sends client events faster than the server publishes them. The ones it has no room for
            // reach this server's connections only...
            for _ in 0..crate::reverb::scaling::WHISPER_CAPACITY + 100 {
                relay.whisper(&app, whisper());
            }
            assert!(
                metrics().contains("\nreverb_scaling_publish_failures_total 100\n"),
                "{}",
                metrics()
            );
            // while the application's events and the members who join and leave have all of their own room...
            let mut messages = queued.into_messages();
            for _ in 0..crate::reverb::scaling::QUEUE_CAPACITY {
                let event = Envelope::event(&app, "OrderShipped", "{}", &["orders".to_owned()], None);
                assert!(relay.queue(&app, event).is_none());
            }
            assert!(matches!(messages.try_recv(), Ok(Envelope::Message { .. })));

            // The server that receives them keeps a quarter of each task's room for client events at most...
            let echoes = Echoes::new(shared.node.id());
            let (queue, mut waiting) = mpsc::channel(8);
            let mut workers = Workers {
                queues: vec![queue],
                overloaded: vec![false],
                whispers: vec![Arc::default()],
                whisper_room: 2,
            };
            let whispered = br#"{"type":"whisper","app_id":"app","channel":"private-chat","payload":{"event":"client-typing"},"socket_id":"1.2"}"#;
            for _ in 0..50 {
                receive(&shared, &mut workers, &echoes, whispered);
            }
            assert!(!workers.is_overloaded());
            assert!(
                metrics().contains("\nreverb_scaling_dropped_total{reason=\"overloaded\"} 48\n"),
                "{}",
                metrics()
            );
            // so the rest is there for everything else...
            for _ in 0..6 {
                receive(&shared, &mut workers, &echoes, &message("orders"));
            }
            assert!(!workers.is_overloaded());
            let mut kinds = Vec::new();
            while let Ok((_, Received::Whole(envelope))) = waiting.try_recv() {
                kinds.push(matches!(envelope, Envelope::Whisper { .. }));
            }
            assert_eq!(kinds, [true, true, false, false, false, false, false, false]);
        }

        #[tokio::test]
        async fn an_event_for_several_channels_goes_to_each_channels_task_on_its_own() {
            let log = Log::default();
            let shared = Shared::new(
                vec![Arc::new(App::new(
                    Settings::new("app", "key", "secret"),
                    Arc::new(Node::new()),
                    log.clone(),
                ))],
                Writers::new(1, 0),
                log,
                Arc::new(Node::new()),
            );
            let echoes = Echoes::new(shared.node.id());
            let (queue, mut waiting) = mpsc::channel(4);
            let mut workers = Workers {
                queues: vec![queue],
                overloaded: vec![false],
                whispers: vec![Arc::default()],
                whisper_room: 1,
            };

            let event = br#"{"type":"message","app_id":"app","channels":["orders","news"],"payload":{"event":"Sent","data":"{}"},"socket_id":"1.2"}"#;
            receive(&shared, &mut workers, &echoes, event);

            // The tasks share the event as it was read...
            let mut shared_event = None;
            for name in ["orders", "news"] {
                let (_, Received::Part { event, channel }) = waiting.try_recv().unwrap() else {
                    panic!("expected a part of the event");
                };
                let Envelope::Message { channels, .. } = &*event else {
                    panic!("expected an event");
                };
                assert_eq!(channels[channel], name);
                assert!(
                    shared_event
                        .replace(Arc::clone(&event))
                        .is_none_or(|other| Arc::ptr_eq(&other, &event))
                );
            }
            assert!(waiting.try_recv().is_err());

            // An event without a name is no event for any of its channels, and is counted once...
            let log = Log::default().measured();
            log.scaling(|scaling| scaling.connected(true));
            let shared = Shared { log, ..shared };
            let nameless = br#"{"type":"message","app_id":"app","channels":["orders","news"],"payload":{"data":"{}"}}"#;
            receive(&shared, &mut workers, &echoes, nameless);
            assert!(waiting.try_recv().is_err());
            let metrics = shared.log.metrics.as_ref().unwrap().render();
            assert!(
                metrics.contains("\nreverb_scaling_dropped_total{reason=\"invalid\"} 1\n"),
                "{metrics}"
            );
        }

        #[tokio::test]
        async fn closes_a_users_connections_and_skips_other_servers_answers_without_a_task() {
            let (relay, _queued) = crate::reverb::scaling::Relay::new(Duration::ZERO);
            let app = Arc::new(
                App::new(
                    Settings::new("app", "key", "secret"),
                    Arc::new(Node::new()),
                    Log::default(),
                )
                .relayed(Some(relay)),
            );
            let shared = Shared::new(
                vec![Arc::clone(&app)],
                Writers::new(1, 0),
                Log::default(),
                Arc::new(Node::new()),
            );
            let echoes = Echoes::new(shared.node.id());
            // The one task has no room, as when the server has fallen behind...
            let (queue, mut waiting) = mpsc::channel(1);
            queue
                .try_send((Arc::clone(&app), Received::Whole(Envelope::Unsupported)))
                .unwrap();
            waiting.try_recv().unwrap();
            let mut workers = Workers {
                queues: vec![queue],
                overloaded: vec![false],
                whispers: vec![Arc::default()],
                whisper_room: 1,
            };

            let (outbox, _inbox) = crate::reverb::connection::Outbox::new();
            let mut session = app.open(outbox.clone()).unwrap();
            let member = r#"{"user_id":7}"#;
            let signature = crate::crypt::hmac::sign(b"secret", [session.id().as_str(), ":presence-room:", member]);
            session
                .subscribe(crate::reverb::message::Subscription {
                    channel: "presence-room".to_owned(),
                    auth: Some(format!("key:{signature}")),
                    channel_data: Some(member.to_owned()),
                })
                .unwrap();
            let closing = outbox.closing();
            let mut closing = std::pin::pin!(closing);
            assert!(futures_util::FutureExt::now_or_never(closing.as_mut()).is_none());

            // An answer is told from the other messages by how the servers write it...
            let written = frame::json(&Stamped {
                envelope: &Envelope::MetricsRetrieved {
                    app_id: "app".into(),
                    key: "1.1".into(),
                    payload: crate::reverb::cluster::Answer::default(),
                },
                node: 1,
                sequence: Some(1),
            });
            assert!(written.as_bytes().starts_with(ANSWER), "{written}");

            // Another server's answer is neither read past its key nor handed to a task...
            let answer = br#"{"type":"metrics_retrieved","app_id":"app","key":"nobody-here","payload":{"channels":7},"node":1,"sequence":1}"#;
            receive(&shared, &mut workers, &echoes, answer);
            assert!(waiting.try_recv().is_err());

            let terminate = br#"{"type":"terminate","app_id":"app","payload":{"user_id":"7"},"node":1}"#;
            receive(&shared, &mut workers, &echoes, terminate);
            assert!(waiting.try_recv().is_err());
            closing.await;

            // The subscribers of a channel whose member the server has no room to announce receive the channel's
            // members again, which their connections stay open for...
            let (outbox, mut inbox) = crate::reverb::connection::Outbox::new();
            let mut session = app.open(outbox.clone()).unwrap();
            let member = r#"{"user_id":8}"#;
            let signature = crate::crypt::hmac::sign(b"secret", [session.id().as_str(), ":presence-lobby:", member]);
            session
                .subscribe(crate::reverb::message::Subscription {
                    channel: "presence-lobby".to_owned(),
                    auth: Some(format!("key:{signature}")),
                    channel_data: Some(member.to_owned()),
                })
                .unwrap();
            while inbox.try_recv().is_ok() {}
            workers.queues[0]
                .try_send((Arc::clone(&app), Received::Whole(Envelope::Unsupported)))
                .unwrap();
            let joined = br#"{"type":"message","app_id":"app","channels":["presence-lobby"],"payload":{"event":"pusher_internal:member_added","data":"{\"user_id\":9}"}}"#;
            receive(&shared, &mut workers, &echoes, joined);
            receive(&shared, &mut workers, &echoes, joined);
            let members: serde_json::Value = serde_json::from_str(inbox.try_recv().unwrap().as_str()).unwrap();
            assert_eq!(
                (&members["event"], &members["channel"]),
                (
                    &serde_json::json!("pusher_internal:subscription_succeeded"),
                    &serde_json::json!("presence-lobby")
                )
            );
            assert!(members["data"].as_str().unwrap().contains(r#""ids":[8]"#), "{members}");
            assert!(futures_util::FutureExt::now_or_never(outbox.closing()).is_none());

            // A server that shares asks the cluster for the members, once for however many it dropped meanwhile...
            let repairing = || app.relay().unwrap().state.waiting_repair("app", "presence-lobby");
            assert_eq!(repairing(), None);
            while inbox.try_recv().is_ok() {}
            app.relay().unwrap().state.share();
            receive(&shared, &mut workers, &echoes, joined);
            receive(&shared, &mut workers, &echoes, joined);
            assert!(repairing().is_some_and(|repair| repair.refresh && !repair.sync));
            assert!(inbox.try_recv().is_err());

            // Every server hears of every channel's members, and one with no subscriber on a channel has nobody
            // to read its members for...
            let elsewhere = br#"{"type":"message","app_id":"app","channels":["presence-elsewhere"],"payload":{"event":"pusher_internal:member_added","data":"{\"user_id\":9}"}}"#;
            receive(&shared, &mut workers, &echoes, elsewhere);
            assert_eq!(
                app.relay().unwrap().state.waiting_repair("app", "presence-elsewhere"),
                None
            );
        }

        #[tokio::test]
        async fn members_read_again_reach_a_channel_behind_the_messages_that_waited_ahead_of_them() {
            let (relay, _queued) = crate::reverb::scaling::Relay::new(Duration::ZERO);
            let app = Arc::new(
                App::new(
                    Settings::new("app", "key", "secret"),
                    Arc::new(Node::new()),
                    Log::default(),
                )
                .relayed(Some(relay)),
            );
            let shared = Shared::new(
                vec![Arc::clone(&app)],
                Writers::new(1, 0),
                Log::default(),
                Arc::new(Node::new()),
            );
            let echoes = Echoes::new(shared.node.id());
            let state = &app.relay().unwrap().state;
            let (outbox, mut inbox) = crate::reverb::connection::Outbox::new();
            let mut session = app.open(outbox).unwrap();
            let member = r#"{"user_id":9}"#;
            let signature = crate::crypt::hmac::sign(b"secret", [session.id().as_str(), ":presence-room:", member]);
            session
                .subscribe(crate::reverb::message::Subscription {
                    channel: "presence-room".to_owned(),
                    auth: Some(format!("key:{signature}")),
                    channel_data: Some(member.to_owned()),
                })
                .unwrap();
            while inbox.try_recv().is_ok() {}
            state.share();
            // The task that delivers the channel's messages is behind, with room for a few more...
            let (queue, mut waiting) = mpsc::channel(4);
            let mut workers = Workers {
                queues: vec![queue],
                overloaded: vec![false],
                whispers: vec![Arc::default()],
                whisper_room: 1,
            };
            let member_event = |event: &str, user: u64| {
                format!(
                    r#"{{"type":"message","app_id":"app","channels":["presence-room"],"payload":{{"event":"pusher_internal:{event}","data":"{{\"user_id\":{user}}}"}}}}"#
                )
                .into_bytes()
            };
            let mark = |key: &str| {
                format!(r#"{{"type":"members_read","app_id":"app","channel":"presence-room","key":"{key}"}}"#)
                    .into_bytes()
            };
            let events = |inbox: &mut mpsc::Receiver<crate::reverb::frame::Frame>| {
                std::iter::from_fn(|| inbox.try_recv().ok())
                    .map(|frame| {
                        let message: serde_json::Value = serde_json::from_str(frame.as_str()).unwrap();
                        let data = message["data"].as_str().unwrap().to_owned();

                        (message["event"].as_str().unwrap().to_owned(), data)
                    })
                    .collect::<Vec<_>>()
            };

            // A member joined, and waits to be announced. They left again, which the server had no room to hear,
            // so it reads the channel's members again. Redis no longer lists the member, and marks its read among
            // the channel's messages. Another member joins after it...
            receive(&shared, &mut workers, &echoes, &member_event("member_added", 7));
            let (key, read) = state.reading("1", "app", "presence-room");
            let members = r#"{"presence":{"count":1,"ids":[9],"hash":{"9":{}}}}"#;
            read.send(members.to_owned()).unwrap();
            receive(&shared, &mut workers, &echoes, &mark(&key));
            receive(&shared, &mut workers, &echoes, &member_event("member_added", 8));
            // and another server's mark is none of this server's business...
            receive(&shared, &mut workers, &echoes, &mark("2.1"));
            assert_eq!(waiting.len(), 3);
            // Nothing has reached the subscriber yet: the members don't overtake the messages ahead of them...
            assert!(inbox.try_recv().is_err());

            while let Ok((app, message)) = waiting.try_recv() {
                hand_over(&shared, &app, message).await;
            }
            // The subscriber ends up without the member who left, and with the one who joined since...
            assert_eq!(
                events(&mut inbox),
                [
                    ("pusher_internal:member_added".to_owned(), r#"{"user_id":7}"#.to_owned()),
                    ("pusher_internal:subscription_succeeded".to_owned(), members.to_owned()),
                    ("pusher_internal:member_added".to_owned(), r#"{"user_id":8}"#.to_owned()),
                ]
            );
            assert!(!state.is_reading(&key));

            // A mark the task has no room for is one the subscribers would wait for in vain, so the server reads
            // the members again...
            for _ in 0..4 {
                receive(&shared, &mut workers, &echoes, &message("presence-room"));
            }
            let (key, _read) = state.reading("1", "app", "presence-room");
            assert_eq!(state.waiting_repair("app", "presence-room"), None);
            receive(&shared, &mut workers, &echoes, &mark(&key));
            assert!(!state.is_reading(&key));
            assert!(
                state
                    .waiting_repair("app", "presence-room")
                    .is_some_and(|repair| repair.refresh)
            );
            // as it does when the members never arrive at their mark...
            while waiting.try_recv().is_ok() {}
            assert!(state.repaired("app", "presence-room").refresh);
            assert_eq!(state.waiting_repair("app", "presence-room"), None);
            let (key, read) = state.reading("1", "app", "presence-room");
            drop(read);
            receive(&shared, &mut workers, &echoes, &mark(&key));
            let (app, message) = waiting.try_recv().unwrap();
            hand_over(&shared, &app, message).await;
            assert!(
                state
                    .waiting_repair("app", "presence-room")
                    .is_some_and(|repair| repair.refresh)
            );
            assert!(events(&mut inbox).iter().all(|(event, _)| event == "Sent"));
        }
    }
}
