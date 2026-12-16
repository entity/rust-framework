//! Shares events between the Reverb servers of a cluster, over one Redis channel.
//!
//! With scaling on, a server publishes on the channel what it would otherwise send its own
//! connections: the events applications publish, client events, the members that join and leave
//! presence channels, and requests to close a user's connections. Every server subscribes to the
//! channel, so each one, the publisher included, delivers what it receives there to its own
//! connections. An event so reaches each connection once, and the events a server publishes stay
//! in order, since one task publishes them and one task delivers them.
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
/// `{"type":"message","app_id":"my-app","payload":{"event":"OrderShipped","data":"{}","channel":"orders"}}`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Envelope {
    /// A message for the subscribers of a channel, other than the connection `socket_id`. The
    /// `payload` is the message as browsers receive it, except that an event for several channels
    /// names them in `channels`, in place of its `channel`.
    Message {
        app_id: String,
        payload: Map<String, Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        socket_id: Option<String>,
    },
    /// A request to close a user's connections.
    Terminate { app_id: String, payload: Terminate },
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Terminate {
    user_id: String,
}

/// A message that names no event, or no channel.
#[derive(Debug)]
pub(super) struct Malformed;

impl Envelope {
    /// A message for the subscribers of the channel `payload` names, except the connection with
    /// the socket ID `except`.
    pub(super) fn message(app: &App, payload: Map<String, Value>, except: Option<&str>) -> Self {
        Self::Message {
            app_id: app.settings.id.clone(),
            payload,
            socket_id: except.map(str::to_owned),
        }
    }

    /// An event for the subscribers of `channels`, whose `data` is already encoded as JSON.
    pub(super) fn event(app: &App, event: &str, data: &str, channels: &[String], except: Option<&str>) -> Self {
        let mut payload = Map::new();
        payload.insert("event".into(), event.into());
        payload.insert("data".into(), data.into());
        match channels {
            [channel] => payload.insert("channel".into(), channel.as_str().into()),
            channels => payload.insert("channels".into(), channels.into()),
        };

        Self::message(app, payload, except)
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
            Self::Message { app_id, .. } | Self::Terminate { app_id, .. } => app_id,
        }
    }

    /// Does what the message asks on this server's connections to `app`.
    fn deliver(self, app: &App) -> Result<(), Malformed> {
        match self {
            Self::Message { payload, socket_id, .. } => app.deliver(payload, socket_id.as_deref()),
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
}

impl Dropped {
    pub(super) const ALL: [Self; 2] = [Self::Invalid, Self::UnknownApp];

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::UnknownApp => "unknown_app",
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

    /// Queues `envelope` for every server. When the queue is full, only this server's connections
    /// to `app` receive it, ahead of the messages that are waiting.
    pub(super) fn send(&self, app: &App, envelope: Envelope) {
        if let Err(refused) = self.0.try_send(envelope) {
            app.log.scaling(|scaling| scaling.failed(1));
            let _ = refused.into_inner().deliver(app);
        }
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
    use crate::reverb::{Shared, TARGET, frame, metrics};

    /// How many messages the server publishes in one round trip.
    const BATCH: usize = 128;

    /// How long the server waits before it subscribes again, at first and at most.
    const FIRST_DELAY: Duration = Duration::from_millis(100);
    const MAX_DELAY: Duration = Duration::from_secs(5);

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
            tokio::spawn(subscribe(
                Arc::clone(shared),
                self.client,
                self.connect_timeout,
                self.channel,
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

    /// Delivers the messages published on `channel`, and subscribes again whenever the
    /// subscription's connection is lost, waiting longer between attempts up to five seconds. The
    /// messages published in the meantime are lost.
    async fn subscribe(shared: Arc<Shared>, client: Client, connect_timeout: Duration, channel: String) {
        let mut shutdown = shared.shutdown.subscribe();
        let listen = async {
            let mut delay = FIRST_DELAY;
            let mut subscribed_before = false;
            let mut warned = false;

            loop {
                match open(&client, connect_timeout, &channel).await {
                    Ok(mut messages) => {
                        connected(&shared, true);
                        if std::mem::replace(&mut subscribed_before, true) {
                            shared.log.scaling(metrics::Scaling::reconnected);
                        }
                        tracing::info!(target: TARGET, channel, "Reverb subscribed to the scaling channel");

                        while let Some(message) = messages.next().await {
                            receive(&shared, message.get_payload_bytes());
                        }

                        connected(&shared, false);
                        tracing::warn!(
                            target: TARGET,
                            "Reverb lost its subscription to the scaling channel, so it's subscribing again"
                        );
                        (delay, warned) = (FIRST_DELAY, true);
                    }
                    Err(error) => {
                        if !std::mem::replace(&mut warned, true) {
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

    /// Delivers a message from the scaling channel to this server's connections. Anyone who can
    /// publish on the channel can send one, so a message the server can't use is counted and
    /// logged without its contents, and otherwise ignored.
    fn receive(shared: &Shared, message: &[u8]) {
        shared.log.scaling(metrics::Scaling::received);
        let dropped = match serde_json::from_slice::<Envelope>(message) {
            Err(_) => Dropped::Invalid,
            Ok(envelope) => match shared.app_by_id(envelope.app_id()) {
                None => Dropped::UnknownApp,
                Some(app) => match envelope.deliver(&app) {
                    Ok(()) => return,
                    Err(_) => Dropped::Invalid,
                },
            },
        };

        shared.log.scaling(|scaling| scaling.dropped(dropped));
        tracing::debug!(target: TARGET, reason = dropped.as_str(), "Scaling message dropped");
    }
}
