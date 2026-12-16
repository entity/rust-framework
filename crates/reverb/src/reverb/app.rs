//! One application's open connections and channels.
//!
//! Each channel has its own lock, held only to change its subscribers and queue its messages,
//! so connections on different channels never wait for each other. Holding a channel's lock
//! while queueing its messages keeps each change atomic: a new presence member either appears in
//! a subscriber's member list or reaches it as `member_added`, never both, and the subscribers of
//! a channel receive its messages in the order the server handled them.
//!
//! A server that [scales](super::scaling) queues those messages for every server of its cluster
//! instead. It queues a presence channel's `member_added` and `member_removed` while it holds the
//! channel's lock, so they keep the order in which the members joined and left, but a new
//! subscriber may then receive the `member_added` of a member its list already has.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::{Map, Value, json};

use super::channel::{Channel, Info, Kind, Node, SocketId, Subscriber, vacant_info};
use super::cluster::{Answer, Question};
use super::connection::Outbox;
use super::frame::{self, Frame, PusherError};
use super::message::{ClientEvent, Subscription};
use super::scaling::{Envelope, Malformed, Relay};
use super::shards::Shards;
use super::{Activity, Log, Reason};
use crate::config::reverb::{App as Settings, ClientEvents};
use crate::crypt::hmac;

/// The longest channel name a connection may subscribe to.
const MAX_CHANNEL_NAME: usize = 164;

/// A channel that connections share, behind its own lock.
type SharedChannel = Arc<Mutex<Channel>>;

fn lock(channel: &Mutex<Channel>) -> MutexGuard<'_, Channel> {
    channel.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An application's connections and channels.
pub(super) struct App {
    pub(super) settings: Settings,
    /// The channels with subscribers, by name. A channel's lock is only ever taken after its
    /// shard's, or with no shard locked.
    channels: Shards<String, SharedChannel>,
    /// How many connections are open.
    connections: AtomicUsize,
    /// How many connections are subscribed to at least one channel.
    subscribed: AtomicUsize,
    /// Where the application's messages go for every server of a cluster to deliver, rather than
    /// straight to this server's connections. `None` unless the server scales.
    relay: Option<Relay>,
    /// The server's socket IDs, which its applications share.
    node: Arc<Node>,
    pub(super) log: Log,
}

impl App {
    pub(super) fn new(settings: Settings, node: Arc<Node>, log: Log) -> Self {
        Self {
            settings,
            node,
            channels: Shards::new(),
            connections: AtomicUsize::new(0),
            subscribed: AtomicUsize::new(0),
            relay: None,
            log,
        }
    }

    /// Sends the application's messages through `relay`, if there is one.
    pub(super) fn relayed(mut self, relay: Option<Relay>) -> Self {
        self.relay = relay;

        self
    }

    /// Admits a new connection, whose messages go to `outbox`, and queues its
    /// `pusher:connection_established` message.
    pub(super) fn open(self: &Arc<Self>, outbox: Outbox) -> Result<Session, PusherError> {
        let admitted = match self.settings.max_connections {
            Some(max) => self
                .connections
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |open| {
                    (open < max).then_some(open + 1)
                })
                .is_ok(),
            None => {
                self.connections.fetch_add(1, Ordering::Relaxed);
                true
            }
        };
        if !admitted {
            return Err(PusherError::OverConnectionQuota);
        }

        let id = self.node.socket_id();
        outbox.send(frame::connection_established(
            id.as_str(),
            self.settings.activity_timeout.as_secs(),
        ));
        self.log.record(Activity::Opened { socket: &id });

        Ok(Session {
            app: Arc::clone(self),
            id,
            outbox,
            channels: HashMap::new(),
            closing: None,
        })
    }

    /// Runs `f` on the channel named `name`, which it creates if it doesn't exist, and returns
    /// the channel.
    fn enter(&self, name: &str, f: impl FnOnce(&mut Channel)) -> SharedChannel {
        let mut shard = self.channels.lock(name);
        let mut created = None;
        let channel = match shard.get(name) {
            Some(channel) => Arc::clone(channel),
            None => {
                let channel = Channel::new(name);
                created = Some(channel.kind);
                let channel = Arc::new(Mutex::new(channel));
                shard.insert(name.to_owned(), Arc::clone(&channel));
                channel
            }
        };
        // Lock the channel before the shard lets go of it, so it can't be forgotten first...
        let mut locked = lock(&channel);
        drop(shard);
        f(&mut locked);
        drop(locked);
        if let Some(kind) = created {
            self.log.record(Activity::Created { channel: name, kind });
        }

        channel
    }

    /// Runs `f` on the channel named `name`, if it has subscribers.
    fn with<R>(&self, name: &str, f: impl FnOnce(&mut Channel) -> R) -> Option<R> {
        let channel = Arc::clone(self.channels.lock(name).get(name)?);
        let mut channel = lock(&channel);

        (!channel.is_empty()).then(|| f(&mut channel))
    }

    /// Removes `socket` from `channel`, telling the channel's other members when a presence
    /// member's last connection leaves, and forgets the channel once it's empty.
    fn leave(&self, socket: &SocketId, name: &str, channel: &SharedChannel) {
        let mut locked = lock(channel);
        let left = locked.unsubscribe(socket).flatten();
        let mut refused = None;
        if let Some(user_id) = &left {
            match &self.relay {
                // Queued before the lock lets the member join again, so the two stay in order...
                Some(relay) => {
                    let data = frame::json(&json!({ "user_id": user_id }));
                    let member =
                        Envelope::event(self, "pusher_internal:member_removed", &data, &[name.to_owned()], None);
                    refused = relay.queue(self, member);
                }
                None => {
                    locked.broadcast(&frame::member_removed(name, user_id), None);
                }
            }
        }
        let emptied = locked.is_empty().then_some(locked.kind);
        drop(locked);
        if let Some(refused) = refused {
            refused.deliver(self);
        }
        let Some(kind) = emptied else {
            return;
        };

        // Lock the shard first, as everything else does, then check the channel is still empty...
        // and wasn't already forgotten and replaced...
        let mut shard = self.channels.lock(name);
        if shard.get(name).is_some_and(|current| Arc::ptr_eq(current, channel)) && lock(channel).is_empty() {
            shard.remove(name);
            drop(shard);
            self.log.record(Activity::Removed { channel: name, kind });
        }
    }

    /// Checks a private or presence subscription's signature, which the application's channel
    /// authorization endpoint made with the secret.
    fn authorize(
        &self,
        socket: &SocketId,
        channel: &str,
        auth: Option<&str>,
        channel_data: Option<&str>,
    ) -> Result<(), PusherError> {
        let signature = auth.map_or("", |auth| auth.split_once(':').map_or(auth, |(_, signature)| signature));
        let mut message = vec![socket.as_str(), ":", channel];
        if let Some(data) = channel_data {
            message.extend([":", data]);
        }

        hmac::verify(self.settings.secret.as_bytes(), message, signature)
            .then_some(())
            .ok_or(PusherError::Unauthorized)
    }

    /// Sends an event the application published to the subscribers of each channel, except the
    /// connection with the socket ID `except`.
    pub(super) fn publish(&self, event: &str, data: &str, channels: &[String], except: Option<&str>) {
        if let Some(relay) = &self.relay {
            return relay.send(self, Envelope::event(self, event, data, channels, except));
        }

        // Cache channels replay the application's events, not the server's own...
        let remembered = !event.starts_with("pusher_internal:");
        for name in channels {
            let frame = frame::event(event, data, name);
            let Some(recipients) = self.with(name, |channel| {
                if remembered {
                    channel.remember(&frame);
                }
                channel.broadcast(&frame, except)
            }) else {
                continue;
            };

            self.log.record(Activity::Published {
                event,
                channel: name,
                recipients,
            });
        }
    }

    /// Sends an event that a server of the cluster published to the subscribers of each of
    /// `channels` on this server, except the connection with the socket ID `except`.
    pub(super) fn deliver(
        &self,
        channels: &[String],
        mut event: Map<String, Value>,
        except: Option<&str>,
    ) -> Result<(), Malformed> {
        let Some(Value::String(name)) = event.get("event").cloned() else {
            return Err(Malformed);
        };
        // Cache channels replay the application's events, not the server's own, which aren't logged either...
        let remembered = !name.starts_with("pusher_internal:");

        for channel in channels {
            event.insert("channel".into(), channel.as_str().into());
            let frame = frame::client_event(&event);
            let Some(recipients) = self.with(channel, |subscribed| {
                if remembered {
                    subscribed.remember(&frame);
                }
                subscribed.broadcast(&frame, except)
            }) else {
                continue;
            };

            if remembered {
                self.log.record(Activity::Published {
                    event: &name,
                    channel,
                    recipients,
                });
            }
        }

        Ok(())
    }

    /// Sends a client event that a connection of the cluster sent to the other subscribers of
    /// `channel` on this server. Only `channel` receives the message, whatever the message says.
    pub(super) fn deliver_whisper(
        &self,
        channel: &str,
        message: &Map<String, Value>,
        socket: &str,
    ) -> Result<(), Malformed> {
        let Some(Value::String(event)) = message.get("event") else {
            return Err(Malformed);
        };
        let frame = frame::client_event(message);
        if let Some(recipients) = self.with(channel, |subscribed| {
            subscribed.remember(&frame);
            subscribed.broadcast(&frame, Some(socket))
        }) {
            self.log.record(Activity::Whispered {
                socket: &SocketId::from(socket),
                event,
                channel,
                recipients,
            });
        }

        Ok(())
    }

    /// The details of each named channel.
    pub(super) fn info(&self, channels: &[String], info: &Info) -> Map<String, Value> {
        channels
            .iter()
            .map(|name| (name.clone(), self.channel_info(name, info)))
            .collect()
    }

    pub(super) fn channel_info(&self, name: &str, info: &Info) -> Value {
        let details = self
            .with(name, |channel| channel.info(info))
            .unwrap_or_else(|| vacant_info(info));
        Value::Object(details)
    }

    /// The details of each channel with subscribers whose name starts with `prefix`.
    pub(super) fn channels(&self, prefix: &str, info: &Info) -> Map<String, Value> {
        let mut channels = Map::new();
        self.channels.for_each(|name, channel| {
            let channel = lock(channel);
            if name.starts_with(prefix) && !channel.is_empty() {
                channels.insert(name.clone(), Value::Object(channel.info(info)));
            }
        });
        channels.sort_keys();

        channels
    }

    /// The user IDs subscribed to a presence channel.
    pub(super) fn users(&self, channel: &str) -> Result<Vec<Value>, UsersError> {
        self.with(channel, |channel| match channel.kind {
            Kind::Presence => Ok(channel.user_ids()),
            Kind::Public | Kind::Private => Err(UsersError::NotPresence),
        })
        .unwrap_or(Err(UsersError::NotFound))
    }

    /// How many connections are subscribed to at least one channel.
    pub(super) fn subscribed_connections(&self) -> usize {
        self.subscribed.load(Ordering::Relaxed)
    }

    #[cfg(feature = "redis")]
    pub(super) fn relay(&self) -> Option<&Relay> {
        self.relay.as_ref()
    }

    /// The number of the server the application's connections are on.
    pub(super) fn node(&self) -> u64 {
        self.node.id()
    }

    /// What this server knows of what `question` asks, for the cluster to merge.
    pub(super) fn answer(&self, question: &Question) -> Answer {
        let mut answer = Answer::default();
        match question {
            Question::Connections => answer.connections = self.subscribed_connections(),
            Question::Channels { filter, info } => self.channels.for_each(|name, channel| {
                let channel = lock(channel);
                if name.starts_with(filter.as_str()) && !channel.is_empty() {
                    answer.channels.insert(name.clone(), channel.details(info));
                }
            }),
            Question::Channel { names, info } => {
                for name in names {
                    if let Some(details) = self.with(name, |channel| channel.details(info)) {
                        answer.channels.insert(name.clone(), details);
                    }
                }
            }
            Question::Unsupported => {}
        }

        answer
    }

    /// What the servers of the cluster know together of what `question` asks. `None` unless the
    /// server scales, since it then knows everything itself.
    pub(super) async fn ask(&self, question: Question) -> Option<Answer> {
        Some(self.relay.as_ref()?.ask(self, question).await)
    }

    /// Closes every connection subscribed as the user `user_id`, on every server of a cluster.
    pub(super) fn terminate_user(&self, user_id: &str) {
        match &self.relay {
            Some(relay) => relay.send(self, Envelope::terminate(self, user_id)),
            None => self.close_user(user_id),
        }
    }

    /// Closes every connection on this server that's subscribed as the user `user_id`.
    pub(super) fn close_user(&self, user_id: &str) {
        self.channels.for_each(|_, channel| lock(channel).close_user(user_id));
    }
}

/// Why the users of a channel can't be listed.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum UsersError {
    NotFound,
    NotPresence,
}

/// An open connection's place in its application: its socket ID and its subscriptions. Dropping
/// the session unsubscribes the connection from its channels.
pub(super) struct Session {
    app: Arc<App>,
    id: SocketId,
    outbox: Outbox,
    channels: HashMap<String, Membership>,
    /// Why the connection closes, which is the browser's doing unless the server says otherwise.
    closing: Option<Reason>,
}

/// What tells a presence channel's other members that a member joined.
enum Member {
    /// A message for this server's connections.
    Local(Frame),
    /// A message for every server of a cluster to deliver.
    Relayed(Envelope),
}

/// A connection's subscription to a channel, which keeps the channel open.
struct Membership {
    channel: SharedChannel,
    /// The user ID the subscription's `channel_data` names.
    user_id: Option<Value>,
}

impl Session {
    pub(super) fn id(&self) -> &SocketId {
        &self.id
    }

    pub(super) fn app(&self) -> &App {
        &self.app
    }

    /// Sets why the connection closes, which the server reports once it has. The first reason
    /// given is the one reported.
    pub(super) fn close(&mut self, reason: Reason) {
        self.closing.get_or_insert(reason);
    }

    /// Queues `frame` for this connection, behind the messages already waiting for it.
    pub(super) fn send(&self, frame: Frame) {
        self.outbox.send(frame);
    }

    pub(super) fn subscribe(&mut self, subscription: Subscription) -> Result<(), PusherError> {
        let Subscription {
            channel: name,
            auth,
            channel_data,
        } = subscription;
        if name.chars().count() > MAX_CHANNEL_NAME {
            self.send(frame::subscription_error(
                &name,
                "InvalidChannelName",
                "Channel name is too long",
            ));
            return Ok(());
        }
        let kind = Channel::kind_of(&name);
        if kind != Kind::Public {
            self.app
                .authorize(&self.id, &name, auth.as_deref(), channel_data.as_deref())?;
        }
        if !self.channels.contains_key(&name) && self.channels.len() >= self.app.settings.max_channels_per_connection {
            self.send(frame::subscription_error(
                &name,
                "LimitReached",
                "Connection is over channel quota",
            ));
            return Ok(());
        }

        // Public channels carry no authorization signature, so discard any untrusted `channel_data`
        // instead of decoding and retaining it in memory per subscription...
        let data = if kind == Kind::Public {
            Map::new()
        } else {
            match channel_data.as_deref().map(serde_json::from_str) {
                None => Map::new(),
                Some(Ok(Value::Object(member))) => member,
                Some(_) => return Err(PusherError::InvalidMessage),
            }
        };

        // Encode what the other members receive before taking the channel's lock...
        let member = (kind == Kind::Presence).then(|| match &self.app.relay {
            Some(_) => Member::Relayed(Envelope::event(
                &self.app,
                "pusher_internal:member_added",
                &frame::json(&data),
                std::slice::from_ref(&name),
                Some(self.id.as_str()),
            )),
            None => Member::Local(frame::member_added(&name, &data)),
        });
        let subscriber = Subscriber::new(self.outbox.clone(), data);
        let user_id = subscriber.user_id().cloned();
        let mut refused = None;
        let channel = self.app.enter(&name, |channel| {
            let joins = channel.subscribe(self.id.clone(), subscriber);
            self.outbox
                .send(frame::subscription_succeeded(&name, &channel.subscription_data()));
            if let Some(replay) = channel.replay(&name) {
                self.outbox.send(replay);
            }
            match member {
                Some(Member::Local(member)) if joins => {
                    channel.broadcast(&member, Some(self.id.as_str()));
                }
                // Queued before the lock lets the member leave again, so the two stay in order...
                Some(Member::Relayed(member)) if joins => {
                    refused = self.app.relay.as_ref().and_then(|relay| relay.queue(&self.app, member));
                }
                _ => {}
            }
        });
        if let Some(refused) = refused {
            refused.deliver(&self.app);
        }

        if self.channels.is_empty() {
            self.app.subscribed.fetch_add(1, Ordering::Relaxed);
        }
        self.app.log.record(Activity::Subscribed {
            socket: &self.id,
            channel: &name,
        });
        self.channels.insert(name, Membership { channel, user_id });

        Ok(())
    }

    pub(super) fn unsubscribe(&mut self, name: &str) {
        let Some(membership) = self.channels.remove(name) else {
            return;
        };
        self.app.leave(&self.id, name, &membership.channel);
        if self.channels.is_empty() {
            self.app.subscribed.fetch_sub(1, Ordering::Relaxed);
        }

        self.app.log.record(Activity::Unsubscribed {
            socket: &self.id,
            channel: name,
        });
    }

    /// Relays a client event, such as a whisper, to the channel's other subscribers.
    pub(super) fn whisper(&self, event: ClientEvent) -> Result<(), PusherError> {
        let ClientEvent {
            event,
            channel: name,
            mut message,
        } = event;
        let membership = self.channels.get(&name);
        let message = match self.app.settings.client_events {
            ClientEvents::None => return Err(PusherError::ClientEventsDisabled),
            ClientEvents::All => message,
            ClientEvents::Members => {
                let membership = membership.ok_or(PusherError::NotAMember)?;
                // Rebuild the event so a member can't claim another member's user ID...
                let mut rebuilt = Map::new();
                rebuilt.insert("event".into(), event.clone().into());
                rebuilt.insert("channel".into(), name.clone().into());
                rebuilt.insert("data".into(), message.remove("data").unwrap_or(Value::Null));
                if let Some(id) = &membership.user_id {
                    rebuilt.insert("user_id".into(), id.clone());
                }

                rebuilt
            }
        };

        if let Some(relay) = &self.app.relay {
            relay.send(
                &self.app,
                Envelope::whisper(&self.app, &name, message, self.id.as_str()),
            );
            return Ok(());
        }

        let frame = frame::client_event(&message);
        let relay = |channel: &mut Channel| {
            channel.remember(&frame);
            channel.broadcast(&frame, Some(self.id.as_str()))
        };
        let recipients = match membership {
            Some(membership) => relay(&mut lock(&membership.channel)),
            None => match self.app.with(&name, relay) {
                Some(recipients) => recipients,
                None => return Ok(()),
            },
        };

        self.app.log.record(Activity::Whispered {
            socket: &self.id,
            event: &event,
            channel: &name,
            recipients,
        });

        Ok(())
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if !self.channels.is_empty() {
            self.app.subscribed.fetch_sub(1, Ordering::Relaxed);
        }
        for (name, membership) in self.channels.drain() {
            self.app.leave(&self.id, &name, &membership.channel);
        }
        self.app.connections.fetch_sub(1, Ordering::Relaxed);

        self.app.log.record(Activity::Closed {
            socket: &self.id,
            reason: self.closing.unwrap_or(Reason::Client),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subscription(channel: &str) -> Subscription {
        Subscription {
            channel: channel.to_owned(),
            auth: None,
            channel_data: None,
        }
    }

    #[test]
    fn public_subscriptions_discard_untrusted_channel_data() {
        let app = Arc::new(App::new(
            Settings::new("app", "key", "secret"),
            Arc::new(Node::new()),
            Log::default(),
        ));
        let (outbox, _inbox) = Outbox::new();
        let mut session = app.open(outbox).unwrap();

        session
            .subscribe(Subscription {
                channel: "orders".to_owned(),
                auth: None,
                channel_data: Some(r#"{"user_id":1,"extra":{"nested":"big"}}"#.to_owned()),
            })
            .unwrap();

        let membership = &session.channels["orders"];
        assert!(membership.user_id.is_none());
        app.with("orders", |channel| {
            assert!(channel.user_ids().is_empty());
        });
    }

    #[test]
    fn unauthorized_presence_subscription_rejects_before_parsing_channel_data() {
        let app = Arc::new(App::new(
            Settings::new("app", "key", "secret"),
            Arc::new(Node::new()),
            Log::default(),
        ));
        let (outbox, _inbox) = Outbox::new();
        let mut session = app.open(outbox).unwrap();

        let err = session
            .subscribe(Subscription {
                channel: "presence-chat".to_owned(),
                auth: Some("key:bad".to_owned()),
                channel_data: Some("not-json".to_owned()),
            })
            .unwrap_err();
        assert_eq!(err, PusherError::Unauthorized);

        let valid_auth = format!(
            "key:{}",
            hmac::sign(b"secret", [session.id().as_str(), ":presence-chat:not-json"])
        );
        let err = session
            .subscribe(Subscription {
                channel: "presence-chat".to_owned(),
                auth: Some(valid_auth),
                channel_data: Some("not-json".to_owned()),
            })
            .unwrap_err();
        assert_eq!(err, PusherError::InvalidMessage);
    }

    #[test]
    fn a_member_who_rejoins_while_leaving_is_added_after_they_are_removed() {
        let (relay, queued) = Relay::new(std::time::Duration::ZERO);
        let mut queued = queued.into_messages();
        let app = Arc::new(
            App::new(
                Settings::new("app", "key", "secret"),
                Arc::new(Node::new()),
                Log::default(),
            )
            .relayed(Some(relay)),
        );
        let member = r#"{"user_id":1}"#;
        let tab = || {
            let session = app.open(Outbox::new().0).unwrap();
            let signature = hmac::sign(b"secret", [session.id().as_str(), ":presence-chat:", member]);
            let subscription = Subscription {
                channel: "presence-chat".to_owned(),
                auth: Some(format!("key:{signature}")),
                channel_data: Some(member.to_owned()),
            };

            (session, subscription)
        };
        let mut membership = || {
            std::iter::from_fn(|| queued.try_recv().ok())
                .map(|envelope| match envelope {
                    Envelope::Message { payload, .. } => payload["event"].as_str().unwrap().to_owned(),
                    other => panic!("unexpected {other:?}"),
                })
                .collect::<Vec<_>>()
        };

        for _ in 0..2_000 {
            let (mut leaving, subscription) = tab();
            leaving.subscribe(subscription).unwrap();
            assert_eq!(membership(), ["pusher_internal:member_added"]);

            // One of the user's tabs leaves while another joins...
            let (mut joining, subscription) = tab();
            let together = std::sync::Barrier::new(2);
            std::thread::scope(|threads| {
                threads.spawn(|| {
                    together.wait();
                    leaving.unsubscribe("presence-chat");
                });
                threads.spawn(|| {
                    together.wait();
                    joining.subscribe(subscription).unwrap();
                });
            });

            // The user either never left, or left and came back, in that order...
            let changed = membership();
            assert!(
                changed.is_empty() || changed == ["pusher_internal:member_removed", "pusher_internal:member_added"],
                "{changed:?}"
            );
            drop(joining);
            assert_eq!(membership(), ["pusher_internal:member_removed"]);
        }
    }

    #[test]
    fn a_late_leave_from_an_emptied_channel_keeps_its_replacement() {
        let app = Arc::new(App::new(
            Settings::new("app", "key", "secret"),
            Arc::new(Node::new()),
            Log::default(),
        ));
        let (outbox, _first_inbox) = Outbox::new();
        let mut first = app.open(outbox).unwrap();
        first.subscribe(subscription("orders")).unwrap();
        let emptied = Arc::clone(&first.channels["orders"].channel);
        first.unsubscribe("orders");

        let (outbox, mut inbox) = Outbox::new();
        let mut second = app.open(outbox).unwrap();
        second.subscribe(subscription("orders")).unwrap();
        // The first connection's leave finishes only now, after the channel came back...
        app.leave(first.id(), "orders", &emptied);

        app.publish("OrderShipped", "{}", &["orders".to_owned()], None);
        let received: Vec<Frame> = std::iter::from_fn(|| inbox.try_recv().ok()).collect();
        assert_eq!(received.len(), 3, "{received:?}");
        assert!(received[2].as_str().contains("OrderShipped"));
    }
}
