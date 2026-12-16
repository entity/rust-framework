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
//!
//! While the server [shares](super::state) its presence members and cached events with its
//! cluster, Redis decides who joins and leaves a presence channel, and a new subscriber of a
//! presence or cache channel waits for what Redis knows of it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::{Map, Value, json};

use super::channel::{Channel, Info, Kind, Node, SocketId, Subscriber, user_key, vacant_info};
use super::cluster::{Answer, Question};
use super::connection::Outbox;
use super::frame::{self, Frame, PusherError};
use super::message::{ClientEvent, Subscription};
use super::scaling::{Envelope, Malformed, Refused, Relay};
use super::shards::Shards;
use super::state::{Departed, Lookup, Op, State, Welcome};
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
    /// The connections that are subscribed with a user ID, by that user, each with how many of
    /// its subscriptions name the user. Closing a user's connections looks them up here, rather
    /// than in every channel.
    users: Shards<String, HashMap<SocketId, (Outbox, usize)>>,
    /// How many connections are open.
    connections: AtomicUsize,
    /// How many connections are subscribed to at least one channel.
    subscribed: AtomicUsize,
    /// How many connections the other servers of the cluster had open when they last said.
    elsewhere: AtomicUsize,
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
            node,
            channels: Shards::new(),
            users: Shards::new(),
            connections: AtomicUsize::new(0),
            subscribed: AtomicUsize::new(0),
            elsewhere: AtomicUsize::new(0),
            relay: None,
            log: log.of(&settings.id),
            settings,
        }
    }

    /// Sends the application's messages through `relay`, if there is one.
    pub(super) fn relayed(mut self, relay: Option<Relay>) -> Self {
        self.relay = relay;

        self
    }

    /// The cluster's state, while the server shares it.
    fn sharing(&self) -> Option<&State> {
        self.relay
            .as_ref()
            .map(|relay| &*relay.state)
            .filter(|state| state.is_sharing())
    }

    /// Whether the application holds as many connections as it may, counting those the other
    /// servers of a cluster last reported.
    pub(super) fn is_full(&self) -> bool {
        self.settings.max_connections.is_some_and(|max| {
            let elsewhere = self.elsewhere.load(Ordering::Relaxed);

            self.connections.load(Ordering::Relaxed).saturating_add(elsewhere) >= max
        })
    }

    /// Admits a new connection, whose messages go to `outbox`, and queues its
    /// `pusher:connection_established` message. The application's connections on the other
    /// servers of a cluster count towards its limit, as many as those servers last reported.
    pub(super) fn open(self: &Arc<Self>, outbox: Outbox) -> Result<Session, PusherError> {
        let admitted = match self.settings.max_connections {
            Some(max) => {
                let elsewhere = self.elsewhere.load(Ordering::Relaxed);
                self.connections
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |open| {
                        (open.saturating_add(elsewhere) < max).then_some(open + 1)
                    })
                    .is_ok()
            }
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
        let member = locked.has_member(socket);
        let registered = locked.is_registered(socket);
        let left = locked.unsubscribe(socket).flatten();
        // While the server shares its members, Redis says whether the member has left the cluster...
        let shared = member
            && self.sharing().is_some_and(|state| {
                // A server that's stopping removes its members as it leaves the cluster, once their browsers...
                // have had time to connect to another server. A leave the queue has no room for is found...
                // when the server sends its channels again...
                // The cluster may never have heard of a connection this server announced itself, so it's...
                // told who left with it, and says so if nobody else is that member...
                let departed = left.as_ref().filter(|_| !registered).map(|user| Departed {
                    user: user_key(user),
                    id: frame::json(user),
                });
                // A server that's stopping keeps the connections the cluster knows where they are until it...
                // leaves, so only the cluster can say whether this one has to be announced now...
                let held = state.is_leaving();
                if !held || departed.is_some() {
                    let _ = state.queue(Op::Leave {
                        app: self.settings.id.clone(),
                        channel: name.to_owned(),
                        socket: socket.clone(),
                        departed,
                        held,
                    });
                }

                true
            });
        let mut refused = None;
        if let Some(user_id) = left.as_ref().filter(|_| !shared) {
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

    /// Answers the subscription of `socket`, which just joined `channel`, with what this server
    /// knows of the channel, and tells the other members when it joins as a new one, with the
    /// `member` message. Returns that message when the cluster's queue had no room for it.
    fn welcome(
        &self,
        channel: &mut Channel,
        name: &str,
        socket: &SocketId,
        outbox: &Outbox,
        member: Option<Joining>,
    ) -> Option<Refused> {
        let data = channel.subscription_data(self.settings.max_listed_members);
        outbox.send(frame::subscription_succeeded(name, &data));
        if let Some(replay) = channel.replay(name) {
            outbox.send(replay);
        }

        match member? {
            // Queued before the lock lets the member leave again, so the two stay in order...
            Joining::Relayed(member) => self.relay.as_ref()?.queue(self, member),
            Joining::Local(member) => {
                channel.broadcast(&member, Some(socket.as_str()));

                None
            }
        }
    }

    /// What tells a presence channel's other members that the member with the `channel_data`
    /// `data` joined through `socket`.
    fn joining(&self, name: &str, socket: &SocketId, data: &str) -> Joining {
        match &self.relay {
            Some(_) => Joining::Relayed(Envelope::event(
                self,
                "pusher_internal:member_added",
                data,
                &[name.to_owned()],
                Some(socket.as_str()),
            )),
            None => Joining::Local(frame::event("pusher_internal:member_added", data, name)),
        }
    }

    /// Answers the subscription of `socket` that waits under `ticket`: with what the cluster
    /// knows of the channel, or with what this server knows when the cluster couldn't say. The
    /// channel's messages since the subscription follow the answer.
    pub(super) fn settle(&self, name: &str, socket: &SocketId, ticket: u64, welcome: Option<Welcome>) {
        let Some(channel) = self.channels.lock(name).get(name).cloned() else {
            return;
        };
        let mut locked = lock(&channel);
        let registered = welcome.as_ref().is_some_and(|welcome| welcome.roster.is_some());
        let Some((outbox, mut waiting)) = locked.release(socket, ticket, registered) else {
            return;
        };
        let mut refused = None;
        match welcome {
            Some(welcome) => {
                outbox.send(frame::subscription_succeeded(
                    name,
                    welcome.roster.as_deref().unwrap_or("{}"),
                ));
                if Channel::is_cache(name) {
                    let replay = welcome.cached.map_or_else(|| frame::cache_miss(name), Frame::from);
                    // The cached event may have arrived since as well, behind the events it replaced...
                    if let Some(at) = waiting.frames.iter().position(|frame| *frame == replay) {
                        waiting.frames.drain(..=at);
                    }
                    outbox.send(replay);
                }
            }
            None => {
                let member = waiting
                    .joins
                    .then(|| locked.data_of(socket))
                    .flatten()
                    .map(|data| self.joining(name, socket, &data));
                refused = self.welcome(&mut locked, name, socket, &outbox, member);
            }
        }
        for frame in waiting.frames {
            outbox.send(frame);
        }
        drop(locked);
        if let Some(refused) = refused {
            refused.deliver(self);
        }
    }

    /// The connections subscribed to the presence channel `name` as members.
    #[cfg(feature = "redis")]
    pub(super) fn members_of(&self, name: &str) -> Vec<(SocketId, super::state::Member)> {
        self.with(name, |channel| channel.connections()).unwrap_or_default()
    }

    /// The presence channels with subscribers.
    #[cfg(feature = "redis")]
    pub(super) fn presence_channels(&self) -> Vec<String> {
        let mut channels = Vec::new();
        self.channels.for_each(|name, channel| {
            if lock(channel).kind == Kind::Presence {
                channels.push(name.clone());
            }
        });

        channels
    }

    /// How many connections are open on this server.
    pub(super) fn open_connections(&self) -> usize {
        self.connections.load(Ordering::Relaxed)
    }

    /// Records how many connections the other servers of the cluster have open.
    #[cfg(feature = "redis")]
    pub(super) fn set_elsewhere(&self, connections: usize) {
        self.elsewhere.store(connections, Ordering::Relaxed);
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
            subscribed.remember_client_event(&frame);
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
        let relay = self.relay.as_ref()?;
        #[cfg(feature = "redis")]
        let cached = question.wants_cache();
        #[cfg_attr(not(feature = "redis"), expect(unused_mut, reason = "only Redis adds to the answer"))]
        let mut answer = relay.ask(self, question).await;
        // Every server reads a cache channel's latest event from the same place...
        #[cfg(feature = "redis")]
        if cached {
            relay.state.cached(&self.settings.id, &mut answer).await;
        }

        Some(answer)
    }

    /// Closes every connection subscribed as the user `user_id`, on every server of a cluster.
    /// Returns whether every server was asked to. This server's connections close either way,
    /// and once more when the request comes back from the cluster, which finds none left.
    pub(super) async fn terminate_user(&self, user_id: &str) -> bool {
        self.close_user(user_id);
        match &self.relay {
            Some(relay) => relay.terminate(self, user_id).await,
            None => true,
        }
    }

    /// Has the subscribers of the presence channel `channel` receive its member list again,
    /// since they missed a member who joined or left. While the server shares, the list comes
    /// from the cluster, once the channel's task gets to it.
    #[cfg(feature = "redis")]
    pub(super) fn members_missed(&self, channel: &str) {
        // Every server hears of every channel's members, and most have no subscriber on most channels...
        if !self.holds_presence(channel) {
            return;
        }
        match self.sharing() {
            Some(state) => state.repair(&self.settings.id, channel, super::state::Repair::REFRESH),
            None => self.resend(channel, None),
        }
    }

    /// Whether `channel` is a presence channel with a subscriber on this server.
    #[cfg(feature = "redis")]
    pub(super) fn holds_presence(&self, channel: &str) -> bool {
        self.with(channel, |subscribed| subscribed.kind == Kind::Presence)
            .unwrap_or(false)
    }

    /// Sends the subscribers of the presence channel `channel` the member list `roster` again,
    /// or the one this server keeps without one, and reports that it did.
    #[cfg(feature = "redis")]
    pub(super) fn resend(&self, channel: &str, roster: Option<&str>) {
        let listed = self.settings.max_listed_members;
        let subscribers = self
            .with(channel, |subscribed| subscribed.refresh(channel, roster, listed))
            .unwrap_or(0);
        self.log.scaling(|scaling| scaling.refreshed());
        tracing::debug!(
            target: super::TARGET,
            app = self.settings.id,
            channel,
            subscribers,
            "Channel members sent again"
        );
    }

    /// The cache channels with subscribers.
    #[cfg(feature = "redis")]
    pub(super) fn cache_channels(&self) -> Vec<String> {
        let mut channels = Vec::new();
        self.channels.for_each(|name, channel| {
            if Channel::is_cache(name) && !lock(channel).is_empty() {
                channels.push(name.clone());
            }
        });

        channels
    }

    /// Closes every connection on this server that's subscribed as the user `user_id`.
    pub(super) fn close_user(&self, user_id: &str) {
        if let Some(connections) = self.users.lock(user_id).get(user_id) {
            for (outbox, _) in connections.values() {
                outbox.close();
            }
        }
    }

    /// Notes that the connection `socket` has a subscription as the user `user`.
    fn follow(&self, user: &Value, socket: &SocketId, outbox: &Outbox) {
        let user = user_key(user);
        let mut users = self.users.lock(&user);
        let connection = users
            .entry(user)
            .or_default()
            .entry(socket.clone())
            .or_insert_with(|| (outbox.clone(), 0));
        connection.1 += 1;
    }

    /// Notes that the connection `socket` lost a subscription as the user `user`.
    fn unfollow(&self, user: &Value, socket: &SocketId) {
        let user = user_key(user);
        let mut users = self.users.lock(&user);
        let Some(connections) = users.get_mut(&user) else {
            return;
        };
        if let Some(connection) = connections.get_mut(socket) {
            connection.1 -= 1;
            if connection.1 == 0 {
                connections.remove(socket);
            }
        }
        if connections.is_empty() {
            users.remove(&user);
        }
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
enum Joining {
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

        let subscriber = Subscriber::new(self.outbox.clone(), data);
        let user_id = subscriber.user_id().cloned();
        let shared = (kind == Kind::Presence || Channel::is_cache(&name))
            .then(|| self.app.sharing())
            .flatten();
        let channel = match shared {
            // The cluster knows the channel's members and its latest event, so the answer waits for it...
            Some(state) => {
                let ticket = state.ticket();
                let (app, socket) = (self.app.settings.id.clone(), self.id.clone());
                let member = subscriber.member();
                let channel = self
                    .app
                    .enter(&name, |channel| channel.hold(&self.id, subscriber, ticket));
                // A cache channel's event is read apart from the changes to presence channels...
                let queued = if kind == Kind::Presence {
                    state.queue(Op::Join {
                        app,
                        channel: name.clone(),
                        socket,
                        ticket,
                        member,
                    })
                } else {
                    state.look_up(Lookup {
                        app,
                        channel: name.clone(),
                        socket,
                        ticket,
                    })
                };
                if !queued {
                    self.app.settle(&name, &self.id, ticket, None);
                }

                channel
            }
            None => {
                // Encode what the other members receive before taking the channel's lock...
                let member =
                    (kind == Kind::Presence).then(|| self.app.joining(&name, &self.id, &frame::json(&subscriber.data)));
                let mut refused = None;
                let channel = self.app.enter(&name, |channel| {
                    let joins = channel.subscribe(self.id.clone(), subscriber);
                    refused = self
                        .app
                        .welcome(channel, &name, &self.id, &self.outbox, member.filter(|_| joins));
                });
                if let Some(refused) = refused {
                    refused.deliver(&self.app);
                }

                channel
            }
        };

        if self.channels.is_empty() {
            self.app.subscribed.fetch_add(1, Ordering::Relaxed);
        }
        self.app.log.record(Activity::Subscribed {
            socket: &self.id,
            channel: &name,
        });
        if let Some(user) = &user_id {
            self.app.follow(user, &self.id, &self.outbox);
        }
        if let Some(Membership {
            user_id: Some(user), ..
        }) = self.channels.insert(name, Membership { channel, user_id })
        {
            self.app.unfollow(&user, &self.id);
        }

        Ok(())
    }

    pub(super) fn unsubscribe(&mut self, name: &str) {
        let Some(membership) = self.channels.remove(name) else {
            return;
        };
        self.app.leave(&self.id, name, &membership.channel);
        if let Some(user) = &membership.user_id {
            self.app.unfollow(user, &self.id);
        }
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
        let members_only = match self.app.settings.client_events {
            ClientEvents::None => return Err(PusherError::ClientEventsDisabled),
            ClientEvents::All => false,
            ClientEvents::Members => true,
        };
        // Anyone may subscribe to a public channel, so nobody may send its subscribers events, as on Pusher,...
        // unless the application accepts that...
        if Channel::kind_of(&name) == Kind::Public && !self.app.settings.public_client_events {
            return Err(PusherError::PublicClientEvent);
        }
        if members_only {
            let membership = membership.ok_or(PusherError::NotAMember)?;
            // Rebuild the event so a member can't claim another member's user ID...
            let mut rebuilt = Map::new();
            rebuilt.insert("event".into(), event.clone().into());
            rebuilt.insert("channel".into(), name.clone().into());
            rebuilt.insert("data".into(), message.remove("data").unwrap_or(Value::Null));
            if let Some(id) = &membership.user_id {
                rebuilt.insert("user_id".into(), id.clone());
            }
            message = rebuilt;
        }

        if let Some(relay) = &self.app.relay {
            relay.whisper(
                &self.app,
                Envelope::whisper(&self.app, &name, message, self.id.as_str()),
            );
            return Ok(());
        }

        let frame = frame::client_event(&message);
        let relay = |channel: &mut Channel| {
            channel.remember_client_event(&frame);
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
            if let Some(user) = &membership.user_id {
                self.app.unfollow(user, &self.id);
            }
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

    #[tokio::test]
    async fn closes_a_users_connections_without_looking_through_the_channels() {
        let app = Arc::new(App::new(
            Settings::new("app", "key", "secret"),
            Arc::new(Node::new()),
            Log::default(),
        ));
        let open = |channels: &[&str], user: u64| {
            let (outbox, inbox) = Outbox::new();
            let mut session = app.open(outbox.clone()).unwrap();
            let member = format!(r#"{{"user_id":{user}}}"#);
            for channel in channels {
                let signature = hmac::sign(b"secret", [session.id().as_str(), ":", channel, ":", &member]);
                session
                    .subscribe(Subscription {
                        channel: (*channel).to_owned(),
                        auth: Some(format!("key:{signature}")),
                        channel_data: Some(member.clone()),
                    })
                    .unwrap();
            }

            (session, outbox, inbox)
        };
        let asked = |outbox: &Outbox| futures_util::FutureExt::now_or_never(outbox.closing()).is_some();
        let (mut tab, tab_outbox, _tab_inbox) = open(&["presence-room", "private-user.7"], 7);
        let (phone, phone_outbox, _phone_inbox) = open(&["presence-room"], 7);
        let (other, other_outbox, _other_inbox) = open(&["presence-room"], 8);
        // Channels the user isn't on, which closing the user's connections never looks at...
        let bystanders: Vec<_> = (0..200)
            .map(|room| {
                let mut session = app.open(Outbox::new().0).unwrap();
                session.subscribe(subscription(&format!("room-{room}"))).unwrap();
                session
            })
            .collect();
        assert_eq!(app.users.lock("7").get("7").map(HashMap::len), Some(2));

        app.close_user("7");
        assert!(asked(&tab_outbox) && asked(&phone_outbox));
        assert!(!asked(&other_outbox));

        // A connection is the user's for as long as one of its subscriptions names them...
        tab.unsubscribe("presence-room");
        app.close_user("7");
        assert!(asked(&tab_outbox) && asked(&phone_outbox));
        tab.unsubscribe("private-user.7");
        drop(phone);
        assert!(app.users.lock("7").get("7").is_none());
        app.close_user("7");
        assert!(!asked(&tab_outbox) && !asked(&phone_outbox));

        drop((tab, other, bystanders));
        let mut users = 0;
        app.users.for_each(|_, _| users += 1);
        assert_eq!(users, 0);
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

    /// An application that shares its state, a connection to it, and the changes it queues for Redis: the
    /// members who join and leave, and the channels to repair.
    fn sharing() -> (
        Arc<App>,
        Session,
        tokio::sync::mpsc::Receiver<Frame>,
        impl FnMut() -> Vec<Op>,
    ) {
        let (app, session, inbox, queued, _) = sharing_with_lookups();

        (app, session, inbox, queued)
    }

    /// As [`sharing`], with the subscribers that wait for a cache channel's event.
    fn sharing_with_lookups() -> (
        Arc<App>,
        Session,
        tokio::sync::mpsc::Receiver<Frame>,
        impl FnMut() -> Vec<Op>,
        tokio::sync::mpsc::Receiver<Lookup>,
    ) {
        let (relay, queued) = Relay::new(std::time::Duration::ZERO);
        relay.state.share();
        let pending = queued.into_pending();
        let (mut queues, lookups) = (
            pending.ops.into_iter().chain(pending.repairs).collect::<Vec<_>>(),
            pending.lookups,
        );
        let app = Arc::new(
            App::new(
                Settings::new("app", "key", "secret"),
                Arc::new(Node::new()),
                Log::default(),
            )
            .relayed(Some(relay)),
        );
        let (outbox, mut inbox) = Outbox::new();
        let session = app.open(outbox).unwrap();
        inbox.try_recv().unwrap();
        let queued = move || {
            queues
                .iter_mut()
                .flat_map(|queue| std::iter::from_fn(|| queue.try_recv().ok()))
                .collect()
        };

        (app, session, inbox, queued, lookups)
    }

    fn published(name: &str) -> Map<String, Value> {
        let mut event = Map::new();
        event.insert("event".into(), name.into());
        event.insert("data".into(), "{}".into());

        event
    }

    #[test]
    fn a_subscriber_that_waits_for_the_cluster_receives_the_channels_events_after_its_answer() {
        let (app, mut session, mut inbox, mut queued, mut lookups) = sharing_with_lookups();
        let channels = ["cache-prices".to_owned()];
        session.subscribe(subscription("cache-prices")).unwrap();
        // A cache channel's event is read apart from the changes to presence channels, which wait for nothing...
        assert!(queued().is_empty());
        let Ok(Lookup { ticket, .. }) = lookups.try_recv() else {
            panic!("expected the subscription to wait");
        };

        for name in ["Old", "Priced", "Next"] {
            app.deliver(&channels, published(name), None).unwrap();
        }
        assert!(inbox.try_recv().is_err());
        // An answer for an earlier subscription of the connection isn't this one's...
        app.settle("cache-prices", session.id(), ticket + 1, None);
        assert!(inbox.try_recv().is_err());

        // The cluster's latest event arrived while the subscriber waited, after the event it replaced...
        let mut priced = published("Priced");
        priced.insert("channel".into(), "cache-prices".into());
        let welcome = Welcome {
            roster: None,
            cached: Some(frame::json(&priced)),
        };
        app.settle("cache-prices", session.id(), ticket, Some(welcome));
        app.deliver(&channels, published("Last"), None).unwrap();

        let received: Vec<Value> = std::iter::from_fn(|| inbox.try_recv().ok())
            .map(|frame| serde_json::from_str::<Value>(frame.as_str()).unwrap()["event"].clone())
            .collect();
        assert_eq!(
            received,
            ["pusher_internal:subscription_succeeded", "Priced", "Next", "Last"]
        );
    }

    #[test]
    fn a_cache_subscriber_the_server_has_no_room_to_ask_for_is_let_in_at_once() {
        let (app, mut session, mut inbox, mut queued, mut lookups) = sharing_with_lookups();
        let state = &app.relay.as_ref().unwrap().state;
        // Anyone may subscribe to a public cache channel, and more of them wait than the server asks Redis for...
        for ticket in 0..crate::reverb::state::LOOKUP_CAPACITY {
            assert!(state.look_up(Lookup {
                app: "app".to_owned(),
                channel: "cache-prices".to_owned(),
                socket: SocketId::from("1.1"),
                ticket: ticket as u64,
            }));
        }

        session.subscribe(subscription("cache-prices")).unwrap();

        let received: Vec<Value> = std::iter::from_fn(|| inbox.try_recv().ok())
            .map(|frame| serde_json::from_str::<Value>(frame.as_str()).unwrap()["event"].clone())
            .collect();
        assert_eq!(
            received,
            ["pusher_internal:subscription_succeeded", "pusher:cache_miss"]
        );
        // None of it takes the room of the members who join and leave presence channels, or asks for a repair...
        assert!(queued().is_empty());
        assert_eq!(lookups.len(), crate::reverb::state::LOOKUP_CAPACITY);
        assert!(lookups.try_recv().is_ok());
    }

    #[test]
    fn a_subscriber_the_cluster_cant_answer_is_let_in_with_what_the_server_knows() {
        let (app, mut session, mut inbox, mut queued) = sharing();
        let member = r#"{"user_id":7}"#;
        let signature = hmac::sign(b"secret", [session.id().as_str(), ":presence-cache-room:", member]);
        session
            .subscribe(Subscription {
                channel: "presence-cache-room".to_owned(),
                auth: Some(format!("key:{signature}")),
                channel_data: Some(member.to_owned()),
            })
            .unwrap();
        let [
            Op::Join {
                ticket,
                member: Some(_),
                ..
            },
        ] = queued()[..]
        else {
            panic!("expected the subscription to wait");
        };
        app.deliver(&["presence-cache-room".to_owned()], published("Priced"), None)
            .unwrap();

        app.settle("presence-cache-room", session.id(), ticket, None);

        let received: Vec<Value> = std::iter::from_fn(|| inbox.try_recv().ok())
            .map(|frame| serde_json::from_str(frame.as_str()).unwrap())
            .collect();
        assert_eq!(received.len(), 3, "{received:?}");
        assert_eq!(
            serde_json::from_str::<Value>(received[0]["data"].as_str().unwrap()).unwrap(),
            json!({ "presence": { "count": 1, "ids": [7], "hash": { "7": {} } } })
        );
        // The server remembered the event itself, and the subscriber receives it once more as it arrived...
        assert_eq!(
            (&received[1]["event"], &received[2]["event"]),
            (&json!("Priced"), &json!("Priced"))
        );

        // The cluster hears that the member's connection left, since it may have heard that it joined...
        session.unsubscribe("presence-cache-room");
        assert!(matches!(queued()[..], [Op::Leave { .. }]));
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
