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
//! for, as it would during an outage, instead of keeping them all in memory.
//!
//! A message names its application by ID, and never carries the application's secret.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::mpsc;

use super::app::App;

/// How many messages may wait to be published. A server that can't publish for a while delivers
/// further messages to its own connections only.
const QUEUE_CAPACITY: usize = 8192;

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

    #[cfg(feature = "redis")]
    fn app_id(&self) -> &str {
        match self {
            Self::Message { app_id, .. } | Self::Whisper { app_id, .. } | Self::Terminate { app_id, .. } => app_id,
        }
    }

    /// Does what the message asks on this server's connections to `app`.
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
        }
    }
}

/// Why a server ignores a message it received on the scaling channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Dropped {
    /// The message isn't one this server understands.
    Invalid,
    /// The message names an application this server doesn't serve.
    UnknownApp,
    /// The server had no room for the message, since it receives them faster than it delivers.
    Overloaded,
}

impl Dropped {
    pub(super) const ALL: [Self; 3] = [Self::Invalid, Self::UnknownApp, Self::Overloaded];

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::UnknownApp => "unknown_app",
            Self::Overloaded => "overloaded",
        }
    }
}

/// The queue of messages a server publishes for the cluster, in the order it queued them.
#[derive(Clone)]
pub(super) struct Relay(mpsc::Sender<Envelope>);

impl Relay {
    pub(super) fn new() -> (Self, mpsc::Receiver<Envelope>) {
        let (queue, queued) = mpsc::channel(QUEUE_CAPACITY);

        (Self(queue), queued)
    }

    /// Queues `envelope` for every server, without waiting, so a caller may hold a channel's lock
    /// to queue the channel's messages in the order it changed the channel. Gives the message
    /// back when the queue is full, for the caller to [deliver](Refused::deliver) once it holds
    /// no lock.
    pub(super) fn queue(&self, app: &App, envelope: Envelope) -> Option<Refused> {
        let refused = self.0.try_send(envelope).err()?;
        app.log.scaling(|scaling| scaling.failed(1));

        Some(Refused(refused.into_inner()))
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
    pub(super) fn start(self, _: &std::sync::Arc<super::Shared>, _: mpsc::Receiver<Envelope>) {
        match self {}
    }
}

#[cfg(feature = "redis")]
pub(super) use self::redis::Redis;

#[cfg(feature = "redis")]
mod redis {
    use std::hash::{Hash as _, Hasher as _};
    use std::sync::Arc;
    use std::time::Duration;

    use ::redis::aio::PubSubStream;
    use ::redis::{Client, RedisResult};
    use futures_util::StreamExt as _;
    use tokio::sync::mpsc;

    use super::{Dropped, Envelope};
    use crate::config::redis::{Redis as Connections, Source};
    use crate::config::reverb::Scaling;
    use crate::redis::{Connection, RedisManager};
    use crate::reverb::app::App;
    use crate::reverb::{Shared, TARGET, frame, metrics};

    /// How many messages the server publishes in one round trip.
    const BATCH: usize = 128;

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

    /// The Redis connection that scaling publishes and subscribes on.
    pub(in crate::reverb) struct Redis {
        /// The application's connection, which publishes.
        connection: Connection,
        /// Opens the connection that subscribes, which a subscription needs to itself.
        client: Client,
        connect_timeout: Duration,
        channel: String,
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
            })
        }

        /// Publishes the messages `queued` for the cluster, and delivers the cluster's messages to
        /// `shared`'s connections, until the server stops.
        pub(in crate::reverb) fn start(self, shared: &Arc<Shared>, queued: mpsc::Receiver<Envelope>) {
            connected(shared, false);
            tokio::spawn(publish(
                Arc::clone(shared),
                self.connection,
                self.channel.clone(),
                queued,
            ));
            let workers = Workers::start(shared, BACKLOG);
            tokio::spawn(subscribe(
                Arc::clone(shared),
                self.client,
                self.connect_timeout,
                self.channel,
                workers,
            ));
        }
    }

    /// Records whether the server is subscribed to the scaling channel.
    fn connected(shared: &Shared, connected: bool) {
        shared.subscribed.send_replace(Some(connected));
        shared.log.scaling(|scaling| scaling.connected(connected));
    }

    /// Publishes each queued message on `channel`. While the server isn't subscribed, or can't
    /// publish, it wouldn't receive its own messages, so it delivers them to its own connections
    /// only. A publish that fails may have reached Redis, so those connections may receive its
    /// messages twice.
    async fn publish(
        shared: Arc<Shared>,
        connection: Connection,
        channel: String,
        mut queued: mpsc::Receiver<Envelope>,
    ) {
        let mut shutdown = shared.shutdown.subscribe();
        let mut subscription = shared.subscribed.subscribe();
        let mut batch = Vec::with_capacity(BATCH);
        let mut failing = false;

        loop {
            tokio::select! {
                _ = shutdown.wait_for(|stopped| *stopped) => return,
                received = queued.recv_many(&mut batch, BATCH) => if received == 0 {
                    return;
                },
            }

            // A new subscription follows a lost connection, which the publishing connection has likely lost
            // too. A `PING` is safe to lose, and replaces a lost connection before the messages go...
            let resubscribed = subscription.has_changed().unwrap_or(false);
            let subscribed = *subscription.borrow_and_update() == Some(true);
            if subscribed && resubscribed {
                let _ = connection.command::<String>("PING").await;
            }
            let published = subscribed
                && connection
                    .pipeline::<()>(|pipe| {
                        for envelope in &batch {
                            pipe.cmd("PUBLISH").arg(&channel).arg(frame::json(envelope)).ignore();
                        }
                    })
                    .await
                    .is_ok();
            if published {
                shared.log.scaling(|scaling| scaling.published(batch.len()));
                batch.clear();
                if std::mem::take(&mut failing) {
                    tracing::info!(target: TARGET, "Reverb is publishing to the other servers again");
                }
                continue;
            }

            shared.log.scaling(|scaling| scaling.failed(batch.len()));
            if !std::mem::replace(&mut failing, true) {
                tracing::warn!(
                    target: TARGET,
                    "Reverb can't publish to the other servers, so events reach this server's connections only"
                );
            }
            for envelope in batch.drain(..) {
                if let Some(app) = shared.app_by_id(envelope.app_id()) {
                    let _ = envelope.deliver(&app);
                }
            }
        }
    }

    /// A received message, for the application it names.
    type Received = (Arc<App>, Envelope);

    /// The tasks that deliver the messages the server receives. Each channel's messages go to one
    /// task, which keeps their order, and each task has room for a bounded number of them.
    struct Workers {
        queues: Vec<mpsc::Sender<Received>>,
        /// Whether the server is dropping messages, since a task had no room for one.
        overloaded: bool,
    }

    impl Workers {
        /// Starts a task for every other CPU, up to [`MAX_WORKERS`], each with room for `backlog`
        /// messages.
        fn start(shared: &Arc<Shared>, backlog: usize) -> Self {
            let cpus = std::thread::available_parallelism().map_or(4, usize::from);
            let queues = (0..(cpus / 2).clamp(1, MAX_WORKERS))
                .map(|_| {
                    let (queue, received) = mpsc::channel(backlog);
                    tokio::spawn(deliver(Arc::clone(shared), received));

                    queue
                })
                .collect();

            Self {
                queues,
                overloaded: false,
            }
        }

        /// Hands a message to the task of its channel, or drops it when that task has no room. An
        /// event for several channels goes to the task of each.
        fn route(&mut self, shared: &Shared, app: &Arc<App>, envelope: Envelope) {
            match envelope {
                Envelope::Message {
                    app_id,
                    channels,
                    payload,
                    socket_id,
                } if channels.len() > 1 => {
                    for channel in channels {
                        let message = Envelope::Message {
                            app_id: app_id.clone(),
                            channels: vec![channel],
                            payload: payload.clone(),
                            socket_id: socket_id.clone(),
                        };
                        self.hand(shared, app, message);
                    }
                }
                envelope => self.hand(shared, app, envelope),
            }
        }

        fn hand(&mut self, shared: &Shared, app: &Arc<App>, envelope: Envelope) {
            let channel = match &envelope {
                Envelope::Message { channels, .. } => channels.first().map(String::as_str),
                Envelope::Whisper { channel, .. } => Some(channel.as_str()),
                Envelope::Terminate { .. } => None,
            };
            let mut hasher = std::hash::DefaultHasher::new();
            (envelope.app_id(), channel).hash(&mut hasher);
            let queue = &self.queues[(hasher.finish() % self.queues.len() as u64) as usize];

            shared.log.scaling(metrics::Scaling::waiting);
            match queue.try_send((Arc::clone(app), envelope)) {
                Ok(()) => {
                    // The server has caught up once a task that had no room is half empty again...
                    if self.overloaded && queue.capacity() >= queue.max_capacity() / 2 {
                        self.overloaded = false;
                        tracing::info!(target: TARGET, "Reverb is keeping up with the scaling channel again");
                    }
                }
                Err(_) => {
                    shared.log.scaling(metrics::Scaling::delivered);
                    shared.log.scaling(|scaling| scaling.dropped(Dropped::Overloaded));
                    if !std::mem::replace(&mut self.overloaded, true) {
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
    async fn deliver(shared: Arc<Shared>, mut received: mpsc::Receiver<Received>) {
        let mut shutdown = shared.shutdown.subscribe();

        loop {
            let (app, envelope) = tokio::select! {
                _ = shutdown.wait_for(|stopped| *stopped) => return,
                received = received.recv() => match received {
                    Some(received) => received,
                    None => return,
                },
            };
            shared.log.scaling(metrics::Scaling::delivered);
            if envelope.deliver(&app).is_err() {
                dropped(&shared, Dropped::Invalid);
            }
        }
    }

    /// Receives the messages published on `channel` for `workers` to deliver, and subscribes
    /// again whenever the subscription's connection is lost, waiting longer between attempts up to
    /// five seconds. The messages published in the meantime are lost.
    async fn subscribe(
        shared: Arc<Shared>,
        client: Client,
        connect_timeout: Duration,
        channel: String,
        mut workers: Workers,
    ) {
        let mut shutdown = shared.shutdown.subscribe();
        let listen = async {
            let mut delay = FIRST_DELAY;
            let mut subscribed_before = false;
            // Whether the outage that's going on has logged why the server can't subscribe...
            let mut explained = false;

            loop {
                match open(&client, connect_timeout, &channel).await {
                    Ok(mut messages) => {
                        let subscribed = tokio::time::Instant::now();
                        connected(&shared, true);
                        if std::mem::replace(&mut subscribed_before, true) {
                            shared.log.scaling(metrics::Scaling::reconnected);
                        }
                        tracing::info!(target: TARGET, channel, "Reverb subscribed to the scaling channel");

                        while let Some(message) = messages.next().await {
                            receive(&shared, &mut workers, message.get_payload_bytes());
                        }

                        connected(&shared, false);
                        tracing::warn!(
                            target: TARGET,
                            "Reverb lost its subscription to the scaling channel, so it's subscribing again"
                        );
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

    async fn open(client: &Client, timeout: Duration, channel: &str) -> RedisResult<PubSubStream> {
        let opening = async {
            let mut pubsub = client.get_async_pubsub().await?;
            pubsub.subscribe(channel).await?;

            Ok(pubsub.into_on_message())
        };

        tokio::time::timeout(timeout, opening)
            .await
            .unwrap_or_else(|_| Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()))
    }

    /// Hands a message from the scaling channel to the task that delivers its channel's messages.
    /// The Redis client keeps every message it has read until the server takes it, so the server
    /// takes each one at once and does no more with it here than read it. Anyone who can publish
    /// on the channel can send one, so a message the server can't use is counted and logged
    /// without its contents, and otherwise ignored.
    fn receive(shared: &Shared, workers: &mut Workers, message: &[u8]) {
        shared.log.scaling(metrics::Scaling::received);
        match serde_json::from_slice::<Envelope>(message) {
            Err(_) => dropped(shared, Dropped::Invalid),
            Ok(envelope) => match shared.app_by_id(envelope.app_id()) {
                None => dropped(shared, Dropped::UnknownApp),
                Some(app) => workers.route(shared, &app, envelope),
            },
        }
    }

    fn dropped(shared: &Shared, reason: Dropped) {
        shared.log.scaling(|scaling| scaling.dropped(reason));
        tracing::debug!(target: TARGET, reason = reason.as_str(), "Scaling message dropped");
    }

    #[cfg(test)]
    mod tests {
        use tokio::sync::watch;

        use super::*;
        use crate::config::reverb::App as Settings;
        use crate::reverb::Log;
        use crate::reverb::connection::Writers;

        fn message(channel: &str) -> Vec<u8> {
            format!(r#"{{"type":"message","app_id":"app","channels":["{channel}"],"payload":{{"event":"Sent","data":"{{}}"}}}}"#)
                .into_bytes()
        }

        #[tokio::test]
        async fn drops_the_messages_it_has_no_room_for_until_it_catches_up() {
            let log = Log::default().measured();
            log.scaling(|scaling| scaling.connected(true));
            let shared = Shared {
                apps: vec![Arc::new(App::new(Settings::new("app", "key", "secret"), log.clone()))],
                shutdown: watch::Sender::new(false),
                writers: Arc::new(Writers::new(1, 0)),
                log,
                subscribed: watch::Sender::new(None),
            };
            let metrics = || shared.log.metrics.as_ref().unwrap().render();
            // One task that delivers nothing yet, with room for four messages...
            let (queue, mut waiting) = mpsc::channel(4);
            let mut workers = Workers {
                queues: vec![queue],
                overloaded: false,
            };

            for _ in 0..6 {
                receive(&shared, &mut workers, &message("orders"));
            }
            assert!(workers.overloaded);
            assert!(metrics().contains("\nreverb_scaling_backlog 4\n"), "{}", metrics());
            assert!(
                metrics().contains("\nreverb_scaling_dropped_total{reason=\"overloaded\"} 2\n"),
                "{}",
                metrics()
            );

            // The server stays overloaded until half of its room is free again...
            waiting.recv().await.unwrap();
            receive(&shared, &mut workers, &message("orders"));
            assert!(workers.overloaded);
            for _ in 0..3 {
                waiting.recv().await.unwrap();
            }
            receive(&shared, &mut workers, &message("orders"));
            assert!(!workers.overloaded);
            assert!(
                metrics().contains("\nreverb_scaling_dropped_total{reason=\"overloaded\"} 2\n"),
                "{}",
                metrics()
            );
        }

        #[tokio::test]
        async fn an_event_for_several_channels_goes_to_each_channels_task_on_its_own() {
            let log = Log::default();
            let shared = Shared {
                apps: vec![Arc::new(App::new(Settings::new("app", "key", "secret"), log.clone()))],
                shutdown: watch::Sender::new(false),
                writers: Arc::new(Writers::new(1, 0)),
                log,
                subscribed: watch::Sender::new(None),
            };
            let (queue, mut waiting) = mpsc::channel(4);
            let mut workers = Workers {
                queues: vec![queue],
                overloaded: false,
            };

            let event = br#"{"type":"message","app_id":"app","channels":["orders","news"],"payload":{"event":"Sent","data":"{}"},"socket_id":"1.2"}"#;
            receive(&shared, &mut workers, event);

            for channel in ["orders", "news"] {
                let (_, envelope) = waiting.try_recv().unwrap();
                assert_eq!(
                    frame::json(&envelope),
                    format!(
                        r#"{{"type":"message","app_id":"app","channels":["{channel}"],"payload":{{"event":"Sent","data":"{{}}"}},"socket_id":"1.2"}}"#
                    )
                );
            }
            assert!(waiting.try_recv().is_err());
        }
    }
}
